use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use data_encoding::HEXUPPER;
use futures_util::{stream::FuturesOrdered, FutureExt, StreamExt};
use iroh::{endpoint::Connection, Endpoint};
use rayon::prelude::*;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::core::{
    buf_pool::{BufferPool, PooledBuf},
    db::{Db, ItemRow},
    error::{TossError, TossResult},
    net_diag::{AdaptiveLinkHints, PathMonitor},
    net_tune::{self, ConnectionMode},
    protocol::{
        self, chunk_count_for_size, compute_chunk_tree_eof, read_ack, read_packed_file_frame,
        read_parallel_chunk_frame_into, write_packed_batch_request, write_request, Handshake,
        PackedSmallBatch, ResumeBitmap, TossTicket, WireRequest, WireStatus, CHUNK_SIZE,
        PACKED_BATCH_MAX_BYTES, PACKED_BATCH_MAX_FILES, TINY_FILE_THRESHOLD,
    },
    security::{
        self,
        crypto::{SessionCrypto, AEAD_TAG_LEN},
        is_meta_reparse_or_symlink, precreate_unique_parent_dirs, sanitize_rel, to_fs_path,
        write_motw,
    },
    session, sleep_prevent, FileMeta, FileReadyEvent, ProgressEvent, TossEngine, IT_COMPLETED,
    IT_DOWNLOADING, IT_FAILED, IT_PENDING, STATE_ACTIVE, STATE_PAUSED, STATE_RECONNECTING,
    ST_CANCELED, ST_COMPLETED, ST_PAUSED, STOP_CANCEL, STOP_PAUSE, STOP_SHUTDOWN,
};

const WRITE_BUF_BYTES: usize = 4 * 1024 * 1024;
const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(3);
const CHECKPOINT_BYTES: u64 = 64 * 1024 * 1024;
const LARGE_FILE_THRESHOLD: u64 = 32 * 1024 * 1024;
const FOUR_STREAM_THRESHOLD: u64 = 64 * 1024 * 1024;
const MAX_REORDER_CHUNKS: u64 = 64;
const VERIFY_PIPELINE_DEPTH: usize = 6;

fn choose_stream_plan(
    file_size: u64,
    remaining_chunks: u64,
    hints: &AdaptiveLinkHints,
) -> (usize, u64) {
    let mode = hints.mode();
    let bw = hints.bw_est_bps.load(Ordering::Acquire);
    let rtt = hints.rtt_ms.load(Ordering::Acquire);
    let loss = hints.loss_pct();

    // Relay, lossy, or moderate-bandwidth WAN paths perform best on one continuous QUIC stream
    // with zero per-segment stream teardown / RTT stalls (including on resumed transfers).
    if mode == ConnectionMode::Relay
        || loss > 1.0
        || (bw > 0 && bw < 15_000_000)
        || (rtt >= 120 && (bw == 0 || bw < 25_000_000))
    {
        return (1, remaining_chunks.max(1));
    }

    if mode == ConnectionMode::Local || (bw >= 80_000_000 && loss < 0.5) {
        let streams = if file_size >= FOUR_STREAM_THRESHOLD && remaining_chunks >= 4 {
            4
        } else if remaining_chunks >= 2 {
            2
        } else {
            1
        };
        let seg = if file_size >= FOUR_STREAM_THRESHOLD {
            32
        } else {
            64
        };
        return (streams, seg);
    }

    // Clean medium WAN (15-80 Mbps, low loss): 2 pipelined streams with large 64 MiB segments.
    let streams = if remaining_chunks >= 2 { 2 } else { 1 };
    (streams, 64)
}

/// Dynamic I/O concurrency: `2 * CPU cores` clamped to `8..=16`.
pub fn io_worker_concurrency() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .saturating_mul(2)
        .clamp(8, 16)
}

#[allow(unused_imports)]
pub use security::is_high_risk_executable;

pub struct FileEntry {
    pub abs: PathBuf,
    pub name: String,
    pub rel: String,
    pub size: u64,
    pub mtime_ms: i64,
    pub mtime_ns: i128,
}

/// Lock-free staging telemetry counters updated by parallel directory workers.
pub struct StagingCounters {
    pub files_scanned: AtomicU64,
    pub bytes_scanned: AtomicU64,
    pub total_files: AtomicU64,
    pub total_bytes: AtomicU64,
    pub done: AtomicBool,
}

impl Default for StagingCounters {
    fn default() -> Self {
        Self::new()
    }
}

impl StagingCounters {
    pub fn new() -> Self {
        Self {
            files_scanned: AtomicU64::new(0),
            bytes_scanned: AtomicU64::new(0),
            total_files: AtomicU64::new(0),
            total_bytes: AtomicU64::new(0),
            done: AtomicBool::new(false),
        }
    }
}

fn mtimes(meta: &std::fs::Metadata) -> (i64, i128) {
    meta.modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|value| (value.as_millis() as i64, value.as_nanos() as i128))
        .unwrap_or((0, 0))
}

#[allow(dead_code)]
pub fn collect_files(inputs: &[String]) -> TossResult<Vec<FileEntry>> {
    collect_files_with_counters(inputs, None)
}

pub fn collect_files_with_counters(
    inputs: &[String],
    counters: Option<&StagingCounters>,
) -> TossResult<Vec<FileEntry>> {
    let mut out = Vec::new();
    let mut seen_files: HashSet<String> = HashSet::new();
    let mut seen_roots: HashSet<String> = HashSet::new();

    for raw in inputs {
        let path = PathBuf::from(raw);
        let fs_path = to_fs_path(&path);
        let sym_meta = match std::fs::symlink_metadata(&fs_path) {
            Ok(meta) => meta,
            Err(_) => return Err(TossError::FileNotFound),
        };
        if is_meta_reparse_or_symlink(&sym_meta) {
            tracing::warn!("skipping symlink or reparse point input {path:?}");
            continue;
        }
        if sym_meta.is_dir() {
            let raw_base = path
                .file_name()
                .map(|name| name.to_string_lossy().to_string())
                .filter(|name| !name.is_empty())
                .unwrap_or_else(|| "folder".to_string());
            let base = unique_rel(raw_base, &mut seen_roots);
            sanitize_rel(&base)?;
            let mut walked = walk_dir_parallel(&path, &base, counters);
            out.append(&mut walked);
        } else if sym_meta.is_file() {
            let name = path
                .file_name()
                .map(|name| name.to_string_lossy().to_string())
                .ok_or(TossError::UnsafePath)?;
            let rel = unique_rel(out_name(raw), &mut seen_files);
            sanitize_rel(&rel)?;
            let size = sym_meta.len();
            let (mtime_ms, mtime_ns) = mtimes(&sym_meta);
            if let Some(c) = counters {
                c.files_scanned.fetch_add(1, Ordering::Relaxed);
                c.bytes_scanned.fetch_add(size, Ordering::Relaxed);
            }
            out.push(FileEntry {
                abs: path,
                name,
                rel,
                size,
                mtime_ms,
                mtime_ns,
            });
        }
    }

    if out.is_empty() {
        return Err(TossError::NoFiles);
    }
    Ok(out)
}

fn out_name(raw: &str) -> String {
    Path::new(raw)
        .file_name()
        .map(|name| name.to_string_lossy().to_string())
        .unwrap_or_else(|| "file".to_string())
}

fn unique_rel(base: String, seen: &mut HashSet<String>) -> String {
    if seen.insert(base.clone()) {
        return base;
    }
    let path = Path::new(&base);
    let stem = path
        .file_stem()
        .map(|value| value.to_string_lossy().to_string())
        .unwrap_or_else(|| base.clone());
    let extension = path
        .extension()
        .map(|value| format!(".{}", value.to_string_lossy()))
        .unwrap_or_default();
    for index in 2..10_000 {
        let candidate = format!("{stem} ({index}){extension}");
        if seen.insert(candidate.clone()) {
            return candidate;
        }
    }
    format!("{base}-{}", seen.len())
}

fn walk_dir_parallel(
    dir: &Path,
    prefix: &str,
    counters: Option<&StagingCounters>,
) -> Vec<FileEntry> {
    let fs_dir = to_fs_path(dir);
    let entries = match std::fs::read_dir(&fs_dir) {
        Ok(entries) => entries,
        Err(err) => {
            tracing::warn!("skip unreadable folder {dir:?}: {err}");
            return Vec::new();
        }
    };

    let mut local_files = Vec::new();
    let mut subdirs: Vec<(PathBuf, String)> = Vec::new();
    let mut batch_bytes = 0u64;

    for entry in entries.flatten() {
        let path = entry.path();
        let meta = match entry.metadata() {
            Ok(meta) => meta,
            Err(err) => {
                tracing::warn!("skip unreadable entry {path:?}: {err}");
                continue;
            }
        };
        if is_meta_reparse_or_symlink(&meta) {
            tracing::debug!("skipping symlink/reparse {path:?}");
            continue;
        }
        let name = entry.file_name().to_string_lossy().to_string();
        if name.is_empty() {
            continue;
        }
        let rel = format!("{prefix}/{name}");
        if sanitize_rel(&rel).is_err() {
            tracing::warn!("skipping unsafe path segment {rel:?}");
            continue;
        }
        if meta.is_dir() {
            subdirs.push((path, rel));
        } else if meta.is_file() {
            let size = meta.len();
            let (mtime_ms, mtime_ns) = mtimes(&meta);
            batch_bytes = batch_bytes.saturating_add(size);
            local_files.push(FileEntry {
                abs: path,
                name,
                rel,
                size,
                mtime_ms,
                mtime_ns,
            });
        }
    }

    if let Some(c) = counters {
        if !local_files.is_empty() {
            c.files_scanned
                .fetch_add(local_files.len() as u64, Ordering::Relaxed);
            c.bytes_scanned.fetch_add(batch_bytes, Ordering::Relaxed);
        }
    }

    if subdirs.is_empty() {
        return local_files;
    }

    let mut child_files: Vec<FileEntry> = subdirs
        .into_par_iter()
        .flat_map(|(sub_path, sub_rel)| walk_dir_parallel(&sub_path, &sub_rel, counters))
        .collect();
    local_files.append(&mut child_files);
    local_files
}

/// Smart Queue Ordering: smallest files first, deterministic relative path tie-breaker.
pub fn sort_file_metas(items: &mut [FileMeta]) {
    items.sort_by(|a, b| {
        a.size
            .cmp(&b.size)
            .then_with(|| a.relative_path.cmp(&b.relative_path))
    });
}

pub fn sanitize_progress(
    bytes_done: u64,
    peak_bytes: u64,
    total_bytes: u64,
    file_done: u64,
    file_size: u64,
    raw_speed: f64,
) -> (u64, f64, f64) {
    let clamped_bytes = bytes_done.max(peak_bytes).min(total_bytes);
    let file_percent = if file_size == 0 {
        100.0
    } else {
        let pct = file_done as f64 / file_size as f64 * 100.0;
        if pct.is_finite() {
            pct.clamp(0.0, 100.0)
        } else {
            0.0
        }
    };
    let speed_bps = if raw_speed.is_finite() && raw_speed > 0.0 {
        raw_speed
    } else {
        0.0
    };
    (clamped_bytes, file_percent, speed_bps)
}

pub struct PendingDbProgress {
    dirty: AtomicBool,
    completed: AtomicU64,
    bytes: AtomicU64,
}

impl PendingDbProgress {
    pub fn new(completed: usize, bytes: u64) -> Self {
        Self {
            dirty: AtomicBool::new(false),
            completed: AtomicU64::new(completed as u64),
            bytes: AtomicU64::new(bytes),
        }
    }

    pub fn mark(&self, completed: usize, bytes: u64) {
        self.completed.store(completed as u64, Ordering::Release);
        self.bytes.store(bytes, Ordering::Release);
        self.dirty.store(true, Ordering::Release);
    }

    pub fn flush_if_dirty(&self, db: &Db, transfer_id: &str) {
        if self.dirty.swap(false, Ordering::AcqRel) {
            let comp = self.completed.load(Ordering::Acquire) as usize;
            let bytes = self.bytes.load(Ordering::Acquire);
            if let Err(err) = db.update_progress(transfer_id, comp, bytes) {
                tracing::warn!("progress db update failed: {err}");
            }
        }
    }
}

pub struct ProgressReporter {
    engine: Arc<TossEngine>,
    link_hints: Arc<AdaptiveLinkHints>,
    pending_db: Arc<PendingDbProgress>,
    transfer_id: String,
    total_files: usize,
    total_bytes: u64,
    completed_files: usize,
    current_file: String,
    file_index: usize,
    file_size: u64,
    last_emit: Instant,
    last_bytes: u64,
    last_time: Instant,
    speed: f64,
    peak_bytes: u64,
    zero_trace: bool,
}

impl ProgressReporter {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        engine: Arc<TossEngine>,
        link_hints: Arc<AdaptiveLinkHints>,
        pending_db: Arc<PendingDbProgress>,
        transfer_id: String,
        total_files: usize,
        total_bytes: u64,
        completed_files: usize,
        bytes_start: u64,
        zero_trace: bool,
    ) -> Self {
        let now = Instant::now();
        Self {
            engine,
            link_hints,
            pending_db,
            transfer_id,
            total_files,
            total_bytes,
            completed_files,
            current_file: String::new(),
            file_index: 0,
            file_size: 0,
            last_emit: now - Duration::from_millis(500),
            last_bytes: bytes_start,
            last_time: now,
            speed: 0.0,
            peak_bytes: bytes_start,
            zero_trace,
        }
    }

    pub fn set_connection(&mut self, conn: Option<Connection>) {
        if let Some(ref c) = conn {
            self.link_hints.set_mode(net_tune::classify_connection_mode(c));
        } else {
            self.link_hints.set_mode(ConnectionMode::Reconnecting);
            self.link_hints.set_speed_bps(0.0);
        }
    }

    pub fn set_completed(&mut self, completed: usize) {
        self.completed_files = completed;
    }

    pub fn reset_baseline(&mut self, completed: usize, bytes_start: u64) {
        self.completed_files = completed;
        self.peak_bytes = self.peak_bytes.max(bytes_start).min(self.total_bytes);
        self.last_bytes = self.peak_bytes;
    }

    pub fn set_file(&mut self, name: String, zero_based_index: usize, size: u64) {
        self.current_file = name;
        self.file_index = (zero_based_index + 1).min(self.total_files.max(1));
        self.file_size = size;
    }

    pub fn tick(&mut self, bytes_done: u64, file_done: u64, force: bool, state: &str) {
        let now = Instant::now();
        if !force && now.duration_since(self.last_emit) < Duration::from_millis(120) {
            return;
        }
        let elapsed = now.duration_since(self.last_time).as_secs_f64().max(0.001);
        let next_bytes = bytes_done.max(self.peak_bytes).min(self.total_bytes);

        let (clamped_bytes, file_percent, speed_bps) = if state != STATE_ACTIVE {
            let sanitized = sanitize_progress(
                next_bytes,
                self.peak_bytes,
                self.total_bytes,
                file_done,
                self.file_size,
                0.0,
            );
            self.last_time = now;
            self.last_bytes = sanitized.0;
            sanitized
        } else if elapsed >= 0.12 || (self.speed <= 0.0 && next_bytes > self.last_bytes) {
            let instant = next_bytes.saturating_sub(self.last_bytes) as f64 / elapsed;
            let raw_speed = if self.speed <= 0.0 {
                instant
            } else {
                self.speed * 0.65 + instant * 0.35
            };
            let sanitized = sanitize_progress(
                next_bytes,
                self.peak_bytes,
                self.total_bytes,
                file_done,
                self.file_size,
                raw_speed,
            );
            self.last_time = now;
            self.last_bytes = sanitized.0;
            sanitized
        } else {
            sanitize_progress(
                next_bytes,
                self.peak_bytes,
                self.total_bytes,
                file_done,
                self.file_size,
                self.speed,
            )
        };
        self.peak_bytes = clamped_bytes;
        self.speed = speed_bps;
        self.last_emit = now;

        let mode = if state == STATE_RECONNECTING {
            ConnectionMode::Reconnecting
        } else {
            self.link_hints.mode()
        };
        self.link_hints.set_speed_bps(speed_bps);
        let emitted_index = if self.total_files <= 1 {
            1
        } else {
            self.completed_files.max(1).min(self.total_files)
        };

        self.engine.emit_progress(ProgressEvent {
            transfer_id: self.transfer_id.clone(),
            current_file: self.current_file.clone(),
            file_index: emitted_index,
            total_files: self.total_files,
            file_percent,
            bytes_done: clamped_bytes,
            total_bytes: self.total_bytes,
            speed_bps,
            is_relay: mode.is_relay(),
            connection_mode: mode.as_str().to_string(),
            state: state.to_string(),
            rtt_ms: None,
        });

        if !self.zero_trace {
            self.pending_db.mark(self.completed_files, clamped_bytes);
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn run_receive(
    engine: Arc<TossEngine>,
    transfer_id: String,
    ticket: TossTicket,
    crypto: Option<Arc<SessionCrypto>>,
    target_dir: PathBuf,
    items: Vec<ItemRow>,
    lan_only: bool,
    custom_relay_url: Option<String>,
    zero_trace: bool,
    mut initial_conn: Option<(Endpoint, Connection)>,
    token: CancellationToken,
    stop_reason: Arc<AtomicU8>,
) {
    let _awake = sleep_prevent::engage();
    let total_bytes: u64 = items.iter().fold(0u64, |acc, item| acc.saturating_add(item.size));
    let total_files = items.len();
    let items_state = Arc::new(Mutex::new(items));
    let emitted_ready = Arc::new(Mutex::new(HashSet::<usize>::with_capacity(total_files)));

    let link_hints = Arc::new(AdaptiveLinkHints::new(
        if lan_only || engine.force_local_test {
            ConnectionMode::Local
        } else {
            ConnectionMode::Direct
        },
    ));
    let pending_db = Arc::new(PendingDbProgress::new(0, 0));
    let flusher_token = token.child_token();
    let flusher_handle = if !zero_trace {
        let flusher_db = engine.db.clone();
        let flusher_tid = transfer_id.clone();
        let flusher_pending = pending_db.clone();
        let flusher_stop = flusher_token.clone();
        Some(tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = flusher_stop.cancelled() => break,
                    _ = interval.tick() => {
                        flusher_pending.flush_if_dirty(&flusher_db, &flusher_tid);
                    }
                }
            }
            flusher_pending.flush_if_dirty(&flusher_db, &flusher_tid);
        }))
    } else {
        None
    };

    let reporter = Arc::new(Mutex::new(ProgressReporter::new(
        engine.clone(),
        link_hints.clone(),
        pending_db.clone(),
        transfer_id.clone(),
        total_files,
        total_bytes,
        0,
        0,
        zero_trace,
    )));

    let backoffs = [1u64, 2, 4, 8, 15, 30];
    let mut attempt = 0usize;
    let final_outcome: TossResult<()>;

    loop {
        if token.is_cancelled() {
            final_outcome = Err(TossError::Canceled);
            break;
        }

        let res = receive_attempt(
            &engine,
            &transfer_id,
            &ticket,
            crypto.as_ref(),
            &target_dir,
            &items_state,
            lan_only,
            custom_relay_url.as_deref(),
            zero_trace,
            attempt > 0,
            if attempt == 0 {
                initial_conn.take()
            } else {
                None
            },
            &link_hints,
            &token,
            &reporter,
            &emitted_ready,
        )
        .await;

        match res {
            Ok(()) => {
                final_outcome = Ok(());
                break;
            }
            Err(TossError::Canceled) => {
                final_outcome = Err(TossError::Canceled);
                break;
            }
            // Paused or canceled while an attempt was failing (e.g. during reconnect):
            // honour the user's stop instead of surfacing the network error.
            Err(_) if token.is_cancelled() => {
                final_outcome = Err(TossError::Canceled);
                break;
            }
            Err(err) if err.is_transient_network() => {
                // Keep waiting for the sender instead of giving up: when they reopen Toss
                // their share comes back under the same ticket and the download continues
                // from the last verified chunk. The user can still pause or cancel.
                tracing::info!("receive attempt {attempt} failed, retrying: {err}");
                let delay_secs = backoffs[attempt.min(backoffs.len() - 1)];
                attempt += 1;
                if let Ok(mut rep) = reporter.lock() {
                    rep.set_connection(None);
                    let peak = rep.peak_bytes;
                    rep.tick(peak, 0, true, STATE_RECONNECTING);
                }
                tokio::select! {
                    _ = token.cancelled() => {
                        final_outcome = Err(TossError::Canceled);
                        break;
                    }
                    _ = tokio::time::sleep(Duration::from_secs(delay_secs)) => {}
                }
            }
            Err(err) => {
                final_outcome = Err(err);
                break;
            }
        }
    }

    match final_outcome {
        Ok(()) => {
            if !zero_trace {
                let _ = engine
                    .db
                    .update_progress(&transfer_id, total_files, total_bytes);
                let _ = engine.db.update_status(&transfer_id, ST_COMPLETED);
            }
            engine.emit_done(
                &transfer_id,
                ST_COMPLETED,
                Some(target_dir.to_string_lossy().to_string()),
            );
        }
        Err(TossError::Canceled) => {
            let reason = stop_reason.load(Ordering::Acquire);
            if reason == STOP_CANCEL {
                if let Ok(guard) = items_state.lock() {
                    for item in guard.iter() {
                        if item.status != IT_COMPLETED && !item.part_path.is_empty() {
                            let _ = std::fs::remove_file(to_fs_path(&PathBuf::from(&item.part_path)));
                        }
                    }
                }
                if !zero_trace {
                    let _ = engine.db.mark_interrupted(&transfer_id);
                    let _ = engine.db.update_status(&transfer_id, ST_CANCELED);
                }
                engine.emit_done(
                    &transfer_id,
                    ST_CANCELED,
                    Some(target_dir.to_string_lossy().to_string()),
                );
            } else {
                // STOP_PAUSE or STOP_SHUTDOWN: preserve .part and checkpoints.
                if let Ok(mut rep) = reporter.lock() {
                    let peak = rep.peak_bytes;
                    rep.tick(peak, 0, true, STATE_PAUSED);
                }
                if !zero_trace {
                    let _ = engine.db.mark_interrupted(&transfer_id);
                    let _ = engine.db.update_status(&transfer_id, ST_PAUSED);
                }
                engine.emit_done(
                    &transfer_id,
                    ST_PAUSED,
                    Some(target_dir.to_string_lossy().to_string()),
                );
            }
        }
        Err(err) => {
            if let Ok(mut rep) = reporter.lock() {
                rep.set_connection(None);
                let peak = rep.peak_bytes;
                rep.tick(peak, 0, true, STATE_PAUSED);
            }
            if !zero_trace {
                let _ = engine.db.mark_interrupted(&transfer_id);
                let _ = engine.db.update_status(&transfer_id, ST_PAUSED);
            }
            engine.emit_error(&transfer_id, err.code());
        }
    }
    flusher_token.cancel();
    if let Some(h) = flusher_handle {
        let _ = h.await;
    }
    engine.chunk_pool.trim_to(16);
    let _ = STOP_PAUSE;
    let _ = STOP_SHUTDOWN;
    engine.finish_receive_task(&transfer_id);
}

#[allow(clippy::too_many_arguments)]
async fn receive_attempt(
    engine: &Arc<TossEngine>,
    transfer_id: &str,
    ticket: &TossTicket,
    crypto: Option<&Arc<SessionCrypto>>,
    target_dir: &Path,
    items_state: &Arc<Mutex<Vec<ItemRow>>>,
    lan_only: bool,
    custom_relay_url: Option<&str>,
    zero_trace: bool,
    is_reconnect: bool,
    initial_conn: Option<(Endpoint, Connection)>,
    link_hints: &Arc<AdaptiveLinkHints>,
    token: &CancellationToken,
    reporter: &Arc<Mutex<ProgressReporter>>,
    emitted_ready: &Arc<Mutex<HashSet<usize>>>,
) -> TossResult<()> {
    if token.is_cancelled() {
        if let Some((ep, conn)) = initial_conn {
            conn.close(0u32.into(), b"canceled");
            let _ = tokio::time::timeout(Duration::from_millis(300), ep.close()).await;
        }
        return Err(TossError::Canceled);
    }

    let (endpoint, connection) = if let Some((ep, conn)) = initial_conn {
        (ep, conn)
    } else {
        let endpoint = net_tune::bind_ephemeral_endpoint(
            lan_only,
            custom_relay_url,
            engine.force_local_test,
            Vec::new(),
        )
        .await?;

        let conn_res = session::connect_to_peer(
            &endpoint,
            ticket,
            lan_only,
            engine.force_local_test,
            is_reconnect,
        )
        .await;

        let connection = match conn_res {
            Ok(conn) => conn,
            Err(err) => {
                let _ = tokio::time::timeout(Duration::from_millis(300), endpoint.close()).await;
                return Err(err);
            }
        };
        (endpoint, connection)
    };

    if !lan_only && !engine.force_local_test {
        let _ = net_tune::wait_for_direct_path(&connection, Duration::from_secs(2), token).await;
    }

    if let Ok(mut rep) = reporter.lock() {
        rep.set_connection(Some(connection.clone()));
    }

    let mon_token = token.child_token();
    let mon_handle = PathMonitor::spawn(
        engine.clone(),
        transfer_id.to_string(),
        endpoint.clone(),
        connection.clone(),
        link_hints.clone(),
        mon_token.clone(),
    );

    let transfer_res = receive_connected(
        engine,
        transfer_id,
        &connection,
        ticket,
        crypto,
        target_dir,
        items_state,
        zero_trace,
        link_hints,
        token,
        reporter,
        emitted_ready,
    )
    .await;

    mon_token.cancel();
    let _ = mon_handle.await;

    if transfer_res.is_ok() {
        let auth_proof = crypto.map(|c| c.auth_proof()).unwrap_or([0u8; 32]);
        let confirm_fut = async {
            if let Ok((mut send, mut recv)) = connection.open_bi().await {
                if write_request(
                    &mut send,
                    &WireRequest::ConfirmComplete(Handshake::new(ticket.session_id, auth_proof, 0)),
                )
                .await
                .is_ok()
                {
                    let _ = send.finish();
                    let _ = read_ack(&mut recv).await;
                }
            }
        };
        let _ = tokio::time::timeout(Duration::from_secs(4), confirm_fut).await;
    }

    connection.close(0u32.into(), b"done");
    let _ = tokio::time::timeout(Duration::from_millis(400), endpoint.close()).await;
    transfer_res
}

enum PreparedItem {
    AlreadyDone {
        index: usize,
        path: PathBuf,
    },
    NeedTransfer {
        index: usize,
        wire_file_index: u32,
        item: Box<ItemRow>,
        part_path: PathBuf,
        final_dest: PathBuf,
        start_chunk: u64,
        safe_offset: u64,
        last_chunk_hash: String,
    },
}

struct PendingPeerVerify {
    index: usize,
    wire_file_index: u32,
    item: Box<ItemRow>,
    part_path: PathBuf,
    final_dest: PathBuf,
    disk_len: u64,
    safe_offset: u64,
    last_idx: u64,
    disk_hash: [u8; 32],
    checkpoint_hash: String,
}

fn wire_file_index_for(item: &ItemRow, list_index: usize) -> u32 {
    if item.file_index >= 0 {
        u32::try_from(item.file_index).unwrap_or(list_index as u32)
    } else {
        list_index as u32
    }
}

fn resolve_non_colliding_folder_name(target_dir: &Path, root_name: &str) -> String {
    let base = target_dir.join(root_name);
    if !to_fs_path(&base).exists() {
        return root_name.to_string();
    }
    for idx in 1..10_000 {
        let candidate = format!("{root_name} ({idx})");
        if !to_fs_path(&target_dir.join(&candidate)).exists() {
            return candidate;
        }
    }
    format!("{root_name} (copy)")
}

fn compute_folder_root_remap(
    target_dir: &Path,
    sanitized_rels: &[PathBuf],
    items: &[ItemRow],
    resumable_map: &HashMap<(String, String, u64), ItemRow>,
) -> Option<(String, String)> {
    if sanitized_rels.is_empty() {
        return None;
    }
    let mut top_roots = HashSet::new();
    let mut has_nested = false;
    for rel in sanitized_rels {
        let mut comps = rel.components();
        let first = comps.next()?.as_os_str().to_string_lossy().to_string();
        if comps.next().is_some() {
            has_nested = true;
        }
        top_roots.insert(first);
        if top_roots.len() > 1 {
            return None;
        }
    }
    if !has_nested {
        return None;
    }
    let root_name = top_roots.into_iter().next()?;

    // Never remap if any item in this transfer already has completed/resumable state on disk.
    for item in items {
        if item.status == IT_COMPLETED || !item.part_path.is_empty() || !item.final_path.is_empty()
        {
            return None;
        }
        let key = (
            item.relative_path.clone(),
            item.fingerprint.clone(),
            item.size,
        );
        if resumable_map.contains_key(&key) {
            return None;
        }
        if let Ok(rel) = sanitize_rel(&item.relative_path) {
            if to_fs_path(&part_path(&target_dir.join(&rel))).exists() {
                return None;
            }
        }
    }

    let resolved = resolve_non_colliding_folder_name(target_dir, &root_name);
    if resolved == root_name {
        None
    } else {
        Some((root_name, resolved))
    }
}

fn apply_folder_remap(rel: &Path, remap: Option<&(String, String)>) -> PathBuf {
    let Some((orig_root, new_root)) = remap else {
        return rel.to_path_buf();
    };
    let mut comps = rel.components();
    let Some(first) = comps.next() else {
        return rel.to_path_buf();
    };
    if first.as_os_str().to_string_lossy() != *orig_root {
        return rel.to_path_buf();
    }
    let mut out = PathBuf::from(new_root);
    for c in comps {
        out.push(c);
    }
    out
}

#[allow(clippy::too_many_arguments)]
async fn receive_connected(
    engine: &Arc<TossEngine>,
    transfer_id: &str,
    connection: &Connection,
    ticket: &TossTicket,
    crypto: Option<&Arc<SessionCrypto>>,
    target_dir: &Path,
    items_state: &Arc<Mutex<Vec<ItemRow>>>,
    zero_trace: bool,
    link_hints: &Arc<AdaptiveLinkHints>,
    token: &CancellationToken,
    reporter: &Arc<Mutex<ProgressReporter>>,
    emitted_ready: &Arc<Mutex<HashSet<usize>>>,
) -> TossResult<()> {
    let snapshot: Vec<ItemRow> = {
        let guard = match items_state.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.clone()
    };

    let reserved = Arc::new(Mutex::new(HashSet::<PathBuf>::with_capacity(snapshot.len())));
    let target_dir_owned = target_dir.to_path_buf();
    let tid_owned = transfer_id.to_string();
    let engine_cl = engine.clone();
    let reserved_cl = reserved.clone();
    let snapshot_cl = snapshot.clone();

    let (mut prepared_list, needs_peer_verify, needs_reset_pending) =
        tokio::task::spawn_blocking(
            move || -> TossResult<(Vec<PreparedItem>, Vec<PendingPeerVerify>, Vec<String>)> {
                let mut raw_sanitized = Vec::with_capacity(snapshot_cl.len());
                for item in &snapshot_cl {
                    raw_sanitized.push(sanitize_rel(&item.relative_path)?);
                }

                let resumable_map = if !zero_trace {
                    let target_str = target_dir_owned.to_string_lossy().to_string();
                    engine_cl
                        .db
                        .find_resumable_items_in_dir(&tid_owned, &target_str)
                        .unwrap_or_default()
                } else {
                    HashMap::new()
                };

                let folder_remap = compute_folder_root_remap(
                    &target_dir_owned,
                    &raw_sanitized,
                    &snapshot_cl,
                    &resumable_map,
                );
                let sanitized_rels: Vec<PathBuf> = raw_sanitized
                    .iter()
                    .map(|r| apply_folder_remap(r, folder_remap.as_ref()))
                    .collect();

                precreate_unique_parent_dirs(&target_dir_owned, &sanitized_rels)?;

                let mut prepared_list = Vec::with_capacity(snapshot_cl.len());
                let mut needs_peer_verify = Vec::new();
                let mut needs_reset_pending = Vec::new();
                let mut reserved_guard = match reserved_cl.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };

                for (index, (item, rel)) in
                    snapshot_cl.iter().zip(sanitized_rels.iter()).enumerate()
                {
                    let wire_file_index = wire_file_index_for(item, index);
                    let destination = target_dir_owned.join(rel);

                    if item.status == IT_COMPLETED {
                        let candidate = if !item.final_path.is_empty() {
                            PathBuf::from(&item.final_path)
                        } else {
                            destination.clone()
                        };
                        let fs_candidate = to_fs_path(&candidate);
                        if let Ok(meta) = std::fs::symlink_metadata(&fs_candidate) {
                            if meta.is_file()
                                && !is_meta_reparse_or_symlink(&meta)
                                && meta.len() == item.size
                            {
                                let hash_ok =
                                    if item.size == 0 || item.last_chunk_hash.is_empty() {
                                        true
                                    } else {
                                        let total_chunks = chunk_count_for_size(item.size);
                                        let last_idx = total_chunks - 1;
                                        let offset = last_idx.saturating_mul(CHUNK_SIZE as u64);
                                        let len = item
                                            .size
                                            .saturating_sub(offset)
                                            .min(CHUNK_SIZE as u64)
                                            as usize;
                                        File::open(&fs_candidate)
                                            .and_then(|mut f| {
                                                f.seek(SeekFrom::Start(offset))?;
                                                let mut buf = vec![0u8; len];
                                                f.read_exact(&mut buf)?;
                                                Ok(HEXUPPER
                                                    .encode(blake3::hash(&buf).as_bytes())
                                                    .eq_ignore_ascii_case(&item.last_chunk_hash))
                                            })
                                            .unwrap_or(false)
                                    };
                                if hash_ok {
                                    reserved_guard.insert(candidate.clone());
                                    prepared_list.push(PreparedItem::AlreadyDone {
                                        index,
                                        path: candidate,
                                    });
                                    continue;
                                }
                            }
                        }
                        needs_reset_pending.push(item.relative_path.clone());
                    }

                    let mut checkpoint_verified = item.verified_bytes;
                    let mut checkpoint_hash = item.last_chunk_hash.clone();
                    let mut chosen_part: Option<PathBuf> = None;

                    if !item.part_path.is_empty() {
                        let p = PathBuf::from(&item.part_path);
                        if let Ok(m) = std::fs::symlink_metadata(to_fs_path(&p)) {
                            if m.is_file() && !is_meta_reparse_or_symlink(&m) {
                                chosen_part = Some(p);
                            }
                        }
                    }

                    if chosen_part.is_none() && !zero_trace && item.size > 0 {
                        let key = (
                            item.relative_path.clone(),
                            item.fingerprint.clone(),
                            item.size,
                        );
                        if let Some(prev) = resumable_map.get(&key) {
                            let prev_part = PathBuf::from(&prev.part_path);
                            if let Ok(m) = std::fs::symlink_metadata(to_fs_path(&prev_part)) {
                                if m.is_file() && !is_meta_reparse_or_symlink(&m) {
                                    chosen_part = Some(prev_part);
                                    checkpoint_verified = prev.verified_bytes;
                                    checkpoint_hash = prev.last_chunk_hash.clone();
                                }
                            }
                        }
                    }

                    if chosen_part.is_none() && item.size > 0 {
                        let disk_part = part_path(&destination);
                        if let Ok(m) = std::fs::symlink_metadata(to_fs_path(&disk_part)) {
                            if m.is_file() && !is_meta_reparse_or_symlink(&m) {
                                chosen_part = Some(disk_part);
                            }
                        }
                    }

                    let Some(part) = chosen_part else {
                        let final_dest =
                            resolve_non_colliding_path(&destination, &mut reserved_guard);
                        prepared_list.push(PreparedItem::NeedTransfer {
                            index,
                            wire_file_index,
                            item: Box::new(item.clone()),
                            part_path: part_path(&final_dest),
                            final_dest,
                            start_chunk: 0,
                            safe_offset: 0,
                            last_chunk_hash: String::new(),
                        });
                        continue;
                    };

                    let derived_dest =
                        strip_part_suffix(&part).unwrap_or_else(|| destination.clone());
                    reserved_guard.insert(derived_dest.clone());

                    let disk_len = std::fs::metadata(to_fs_path(&part))
                        .map(|m| m.len())
                        .unwrap_or(0);
                    let total_chunks = chunk_count_for_size(item.size);
                    let safe_offset = if item.size == 0 {
                        0
                    } else {
                        let raw = if checkpoint_verified > 0 {
                            disk_len.min(checkpoint_verified)
                        } else {
                            disk_len
                        };
                        if raw == item.size && !checkpoint_hash.is_empty() {
                            item.size
                        } else {
                            (raw / CHUNK_SIZE as u64)
                                .saturating_mul(CHUNK_SIZE as u64)
                                .min(item.size)
                        }
                    };

                    if safe_offset > 0 && item.size > 0 {
                        let last_idx = if safe_offset == item.size {
                            total_chunks - 1
                        } else {
                            (safe_offset / CHUNK_SIZE as u64) - 1
                        };
                        let chunk_offset = last_idx.saturating_mul(CHUNK_SIZE as u64);
                        let chunk_len = item
                            .size
                            .saturating_sub(chunk_offset)
                            .min(CHUNK_SIZE as u64) as usize;
                        let mut f = OpenOptions::new().read(true).open(to_fs_path(&part))?;
                        f.seek(SeekFrom::Start(chunk_offset))?;
                        let mut buf = vec![0u8; chunk_len];
                        f.read_exact(&mut buf)?;
                        let disk_hash = *blake3::hash(&buf).as_bytes();
                        needs_peer_verify.push(PendingPeerVerify {
                            index,
                            wire_file_index,
                            item: Box::new(item.clone()),
                            part_path: part,
                            final_dest: derived_dest,
                            disk_len,
                            safe_offset,
                            last_idx,
                            disk_hash,
                            checkpoint_hash,
                        });
                    } else {
                        prepared_list.push(PreparedItem::NeedTransfer {
                            index,
                            wire_file_index,
                            item: Box::new(item.clone()),
                            part_path: part,
                            final_dest: derived_dest,
                            start_chunk: 0,
                            safe_offset: 0,
                            last_chunk_hash: String::new(),
                        });
                    }
                }

                Ok((prepared_list, needs_peer_verify, needs_reset_pending))
            },
        )
        .await
        .map_err(TossError::engine)??;

    if !zero_trace && !needs_reset_pending.is_empty() {
        let _ = engine.db.set_items_pending(transfer_id, &needs_reset_pending);
    }

    for pv in needs_peer_verify {
        if token.is_cancelled() {
            return Err(TossError::Canceled);
        }
        let peer_hash = verify_chunk_with_peer(
            connection,
            ticket,
            crypto.map(Arc::as_ref),
            pv.wire_file_index,
            pv.last_idx,
            pv.safe_offset,
            pv.disk_hash,
        )
        .await?;

        let disk_hex = HEXUPPER.encode(&pv.disk_hash);
        let matches_ckpt =
            pv.checkpoint_hash.is_empty() || pv.checkpoint_hash.eq_ignore_ascii_case(&disk_hex);
        let (safe_offset, verified_last_hash) = if pv.disk_hash == peer_hash && matches_ckpt {
            if pv.disk_len != pv.safe_offset {
                let part_trunc = pv.part_path.clone();
                let target_len = pv.safe_offset;
                tokio::task::spawn_blocking(move || -> TossResult<()> {
                    let f = OpenOptions::new().write(true).open(to_fs_path(&part_trunc))?;
                    f.set_len(target_len)?;
                    Ok(())
                })
                .await
                .map_err(TossError::engine)??;
            }
            (pv.safe_offset, disk_hex)
        } else {
            tracing::warn!(
                "last verified chunk mismatch on {:?}, resetting to 0",
                pv.part_path
            );
            let part_reset = pv.part_path.clone();
            tokio::task::spawn_blocking(move || -> TossResult<()> {
                let f = OpenOptions::new().write(true).open(to_fs_path(&part_reset))?;
                f.set_len(0)?;
                Ok(())
            })
            .await
            .map_err(TossError::engine)??;
            (0, String::new())
        };

        let total_chunks = chunk_count_for_size(pv.item.size);
        let start_chunk = if pv.item.size == 0 {
            0
        } else if safe_offset == pv.item.size {
            total_chunks
        } else {
            safe_offset / CHUNK_SIZE as u64
        };

        if !zero_trace {
            let _ = engine.db.update_item_checkpoint(
                transfer_id,
                &pv.item.relative_path,
                safe_offset,
                &verified_last_hash,
                &pv.part_path.to_string_lossy(),
                IT_PENDING,
            );
        }

        prepared_list.push(PreparedItem::NeedTransfer {
            index: pv.index,
            wire_file_index: pv.wire_file_index,
            item: pv.item,
            part_path: pv.part_path,
            final_dest: pv.final_dest,
            start_chunk,
            safe_offset,
            last_chunk_hash: verified_last_hash,
        });
    }

    let mut tiny_queue = Vec::new();
    let mut medium_queue = Vec::new();
    let mut large_queue = Vec::new();
    let mut completed_count = 0usize;
    let mut initial_bytes = 0u64;

    for entry in prepared_list {
        match entry {
            PreparedItem::AlreadyDone { index, path, .. } => {
                if let Some(item) = snapshot.get(index) {
                    completed_count += 1;
                    initial_bytes = initial_bytes.saturating_add(item.size);
                    if let Ok(mut guard) = items_state.lock() {
                        if let Some(slot) = guard.get_mut(index) {
                            slot.status = IT_COMPLETED.to_string();
                            slot.verified_bytes = item.size;
                            slot.final_path = path.to_string_lossy().to_string();
                            slot.part_path.clear();
                        }
                    }
                    finish_item(engine, transfer_id, item, index, &path, emitted_ready);
                }
            }
            p @ PreparedItem::NeedTransfer { .. } => {
                if let PreparedItem::NeedTransfer {
                    index,
                    ref item,
                    safe_offset,
                    ref part_path,
                    ref last_chunk_hash,
                    start_chunk,
                    ..
                } = p
                {
                    initial_bytes = initial_bytes.saturating_add(safe_offset);
                    if let Ok(mut guard) = items_state.lock() {
                        if let Some(slot) = guard.get_mut(index) {
                            slot.verified_bytes = safe_offset;
                            slot.part_path = part_path.to_string_lossy().to_string();
                            slot.last_chunk_hash = last_chunk_hash.clone();
                        }
                    }
                    if item.size >= LARGE_FILE_THRESHOLD {
                        large_queue.push(p);
                    } else if item.size < TINY_FILE_THRESHOLD && start_chunk == 0 {
                        tiny_queue.push(p);
                    } else {
                        medium_queue.push(p);
                    }
                }
            }
        }
    }

    let bytes_done_atomic = Arc::new(AtomicU64::new(initial_bytes));
    let completed_atomic = Arc::new(AtomicU64::new(completed_count as u64));

    if let Ok(mut rep) = reporter.lock() {
        rep.reset_baseline(completed_count, initial_bytes);
        if let Some(PreparedItem::NeedTransfer {
            index,
            item,
            safe_offset,
            ..
        }) = tiny_queue
            .first()
            .or_else(|| medium_queue.first())
            .or_else(|| large_queue.first())
        {
            rep.set_file(item.file_name.clone(), *index, item.size);
            rep.tick(initial_bytes, *safe_offset, true, STATE_ACTIVE);
        }
    }

    if tiny_queue.is_empty() && medium_queue.is_empty() && large_queue.is_empty() {
        return Ok(());
    }

    if !zero_trace {
        engine.db.set_items_status(transfer_id, IT_DOWNLOADING)?;
    }

    let has_bulk = !large_queue.is_empty() || !medium_queue.is_empty();
    let phase_token = token.child_token();

    let tiny_fut = async {
        if tiny_queue.is_empty() {
            return Ok(());
        }
        let res = transfer_tiny_files_packed(
            engine,
            transfer_id,
            connection,
            ticket,
            crypto.map(Arc::as_ref),
            tiny_queue,
            items_state,
            &reserved,
            zero_trace,
            has_bulk,
            link_hints,
            &phase_token,
            reporter,
            &bytes_done_atomic,
            &completed_atomic,
            emitted_ready,
        )
        .await;
        if res.is_err() {
            phase_token.cancel();
        }
        res
    };

    let bulk_fut = async {
        let res: TossResult<()> = async {
            for prep in large_queue {
                if phase_token.is_cancelled() {
                    return Err(TossError::Canceled);
                }
                let (file_size, remaining_chunks) = match &prep {
                    PreparedItem::NeedTransfer {
                        item, start_chunk, ..
                    } => (
                        item.size,
                        chunk_count_for_size(item.size).saturating_sub(*start_chunk),
                    ),
                    PreparedItem::AlreadyDone { .. } => (0, 0),
                };
                let (streams, segment_chunks) =
                    choose_stream_plan(file_size, remaining_chunks, link_hints);
                link_hints.active_streams.store(streams, Ordering::Release);
                download_prepared_item(
                    engine,
                    transfer_id,
                    connection,
                    ticket,
                    crypto,
                    prep,
                    items_state,
                    &reserved,
                    zero_trace,
                    &phase_token,
                    reporter,
                    &bytes_done_atomic,
                    &completed_atomic,
                    streams,
                    segment_chunks,
                    emitted_ready,
                )
                .await?;
            }

            if !medium_queue.is_empty() {
                let mode = link_hints.mode();
                let bw = link_hints.bw_est_bps.load(Ordering::Acquire);
                let medium_concurrency = if mode == ConnectionMode::Relay
                    || link_hints.loss_pct() > 1.0
                    || (bw > 0 && bw < 15_000_000)
                {
                    2
                } else if mode == ConnectionMode::Local || bw >= 80_000_000 {
                    io_worker_concurrency().clamp(8, 12)
                } else {
                    4
                };
                link_hints
                    .active_streams
                    .store(medium_concurrency.min(medium_queue.len()), Ordering::Release);
                let results: Vec<TossResult<()>> =
                    futures_util::stream::iter(medium_queue.into_iter().map(|prep| {
                        let engine = engine.clone();
                        let transfer_id = transfer_id.to_string();
                        let connection = connection.clone();
                        let ticket = ticket.clone();
                        let crypto = crypto.cloned();
                        let items_state = items_state.clone();
                        let reserved = reserved.clone();
                        let token = phase_token.clone();
                        let reporter = reporter.clone();
                        let bytes_done_atomic = bytes_done_atomic.clone();
                        let completed_atomic = completed_atomic.clone();
                        let emitted_ready = emitted_ready.clone();
                        let remaining_chunks = match &prep {
                            PreparedItem::NeedTransfer {
                                item, start_chunk, ..
                            } => chunk_count_for_size(item.size).saturating_sub(*start_chunk),
                            PreparedItem::AlreadyDone { .. } => 1,
                        };
                        async move {
                            download_prepared_item(
                                &engine,
                                &transfer_id,
                                &connection,
                                &ticket,
                                crypto.as_ref(),
                                prep,
                                &items_state,
                                &reserved,
                                zero_trace,
                                &token,
                                &reporter,
                                &bytes_done_atomic,
                                &completed_atomic,
                                1,
                                remaining_chunks.max(1),
                                &emitted_ready,
                            )
                            .await
                        }
                    }))
                    .buffer_unordered(medium_concurrency)
                    .collect()
                    .await;

                for r in results {
                    r?;
                }
            }
            Ok(())
        }
        .await;
        if res.is_err() {
            phase_token.cancel();
        }
        res
    };

    tokio::try_join!(tiny_fut, bulk_fut)?;

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn transfer_tiny_files_packed(
    engine: &Arc<TossEngine>,
    transfer_id: &str,
    connection: &Connection,
    ticket: &TossTicket,
    crypto: Option<&SessionCrypto>,
    tiny_items: Vec<PreparedItem>,
    items_state: &Arc<Mutex<Vec<ItemRow>>>,
    _reserved: &Arc<Mutex<HashSet<PathBuf>>>,
    zero_trace: bool,
    has_bulk: bool,
    link_hints: &Arc<AdaptiveLinkHints>,
    token: &CancellationToken,
    reporter: &Arc<Mutex<ProgressReporter>>,
    bytes_done_atomic: &Arc<AtomicU64>,
    completed_atomic: &Arc<AtomicU64>,
    emitted_ready: &Arc<Mutex<HashSet<usize>>>,
) -> TossResult<()> {
    let mut batches: Vec<Vec<TinyEntry>> = Vec::new();
    let mut cur_batch: Vec<TinyEntry> = Vec::new();
    let mut cur_bytes = 0u64;
    let mode = link_hints.mode();
    let bw = link_hints.bw_est_bps.load(Ordering::Acquire);
    let slow_or_lossy =
        mode == ConnectionMode::Relay || link_hints.loss_pct() > 1.0 || (bw > 0 && bw < 15_000_000);
    let max_batch_bytes = if slow_or_lossy {
        (1024 * 1024).min(PACKED_BATCH_MAX_BYTES)
    } else {
        PACKED_BATCH_MAX_BYTES
    };

    for entry in tiny_items {
        let PreparedItem::NeedTransfer {
            index,
            wire_file_index,
            item,
            final_dest,
            ..
        } = entry
        else {
            continue;
        };
        let sz = item.size;
        if !cur_batch.is_empty()
            && (cur_batch.len() >= PACKED_BATCH_MAX_FILES
                || cur_bytes.saturating_add(sz) > max_batch_bytes)
        {
            batches.push(std::mem::take(&mut cur_batch));
            cur_bytes = 0;
        }
        cur_bytes = cur_bytes.saturating_add(sz);
        cur_batch.push(TinyEntry {
            index,
            wire_file_index,
            item,
            final_dest,
        });
    }
    if !cur_batch.is_empty() {
        batches.push(cur_batch);
    }
    if batches.is_empty() {
        return Ok(());
    }

    let stream_count = if slow_or_lossy {
        2.min(batches.len())
    } else if has_bulk {
        // Large files run alongside on their own streams; keep enough tiny-file streams
        // that per-file open/create latency on either side does not cap throughput.
        8.min(batches.len())
    } else {
        io_worker_concurrency().clamp(6, 10).min(batches.len())
    };
    link_hints
        .active_streams
        .store(stream_count, Ordering::Release);
    let disk_worker_count = io_worker_concurrency();
    let tiny_pool = BufferPool::new(
        TINY_FILE_THRESHOLD as usize,
        io_worker_concurrency().saturating_mul(6).max(64),
    );

    let (db_tx, db_rx) = std::sync::mpsc::channel::<Vec<(String, String, u64, String)>>();
    let db_handle = if !zero_trace {
        let db = engine.db.clone();
        let tid = transfer_id.to_string();
        Some(tokio::task::spawn_blocking(move || -> TossResult<()> {
            let mut pending = Vec::with_capacity(512);
            while let Ok(rows) = db_rx.recv() {
                pending.extend(rows);
                if pending.len() >= 512 {
                    if let Err(err) = db.mark_items_completed_batch(&tid, &pending) {
                        tracing::warn!("batch mark completed failed: {err}");
                    }
                    pending.clear();
                }
            }
            if !pending.is_empty() {
                if let Err(err) = db.mark_items_completed_batch(&tid, &pending) {
                    tracing::warn!("final batch mark completed failed: {err}");
                }
            }
            Ok(())
        }))
    } else {
        drop(db_rx);
        None
    };

    let work_sem = Arc::new(tokio::sync::Semaphore::new(64));
    let work_queue = Arc::new(SharedTinyWork {
        state: Mutex::new((VecDeque::with_capacity(64), false)),
        cv: std::sync::Condvar::new(),
    });

    let mut disk_handles = Vec::with_capacity(disk_worker_count);
    for _ in 0..disk_worker_count {
        let work_q = work_queue.clone();
        let engine_cl = engine.clone();
        let tid_cl = transfer_id.to_string();
        let items_state_cl = items_state.clone();
        let reporter_cl = reporter.clone();
        let bytes_cl = bytes_done_atomic.clone();
        let completed_cl = completed_atomic.clone();
        let emitted_ready_cl = emitted_ready.clone();
        let db_tx_cl = db_tx.clone();
        let worker_token = token.clone();

        disk_handles.push(tokio::task::spawn_blocking(move || -> TossResult<()> {
            loop {
                let (sub_batch, _permit) = {
                    let mut guard = match work_q.state.lock() {
                        Ok(g) => g,
                        Err(p) => p.into_inner(),
                    };
                    loop {
                        if worker_token.is_cancelled() {
                            return Err(TossError::Canceled);
                        }
                        if let Some(item) = guard.0.pop_front() {
                            break item;
                        }
                        if guard.1 {
                            return Ok(());
                        }
                        guard = match work_q.cv.wait(guard) {
                            Ok(g) => g,
                            Err(p) => p.into_inner(),
                        };
                    }
                };

                let step_res: TossResult<()> = (|| {
                    let count = sub_batch.len();
                    let mut sub_bytes = 0u64;
                    let mut state_updates = Vec::with_capacity(count);
                    let mut ready_events = Vec::with_capacity(count);
                    let mut db_rows = Vec::with_capacity(count);
                    let mut last_name = String::new();
                    let mut last_idx = 0usize;
                    let mut last_size = 0u64;

                    for entry in sub_batch {
                        if worker_token.is_cancelled() {
                            return Err(TossError::Canceled);
                        }
                        let fs_final = to_fs_path(&entry.final_dest);
                        {
                            let mut f = File::create(&fs_final)?;
                            if entry.len > 0 {
                                f.write_all(&entry.buf[..entry.len])?;
                            }
                        }
                        drop(entry.buf);
                        write_motw(&entry.final_dest);

                        let final_str = entry.final_dest.to_string_lossy().to_string();
                        sub_bytes = sub_bytes.saturating_add(entry.item.size);
                        last_name.clone_from(&entry.item.file_name);
                        last_idx = entry.index;
                        last_size = entry.item.size;

                        state_updates.push((
                            entry.index,
                            entry.item.size,
                            final_str.clone(),
                            entry.hash_hex.clone(),
                        ));
                        ready_events.push((entry.item, entry.index, entry.final_dest));
                        if !zero_trace {
                            db_rows.push((
                                ready_events.last().expect("pushed").0.relative_path.clone(),
                                final_str,
                                last_size,
                                entry.hash_hex,
                            ));
                        }
                    }

                    let completed =
                        completed_cl.fetch_add(count as u64, Ordering::AcqRel) as usize + count;
                    let total_done = bytes_cl
                        .fetch_add(sub_bytes, Ordering::Relaxed)
                        .saturating_add(sub_bytes);

                    if let Ok(mut guard) = items_state_cl.lock() {
                        for (idx, sz, final_str, hash_hex) in state_updates {
                            if let Some(slot) = guard.get_mut(idx) {
                                slot.status = IT_COMPLETED.to_string();
                                slot.verified_bytes = sz;
                                slot.final_path = final_str;
                                slot.part_path.clear();
                                slot.last_chunk_hash = hash_hex;
                            }
                        }
                    }
                    if let Ok(mut rep) = reporter_cl.lock() {
                        rep.set_completed(completed);
                        rep.set_file(last_name, last_idx, last_size);
                        rep.tick(total_done, last_size, false, STATE_ACTIVE);
                    }
                    for (item, idx, dest) in ready_events {
                        finish_item(&engine_cl, &tid_cl, &item, idx, &dest, &emitted_ready_cl);
                    }
                    if !zero_trace && !db_rows.is_empty() {
                        let _ = db_tx_cl.send(db_rows);
                    }
                    Ok(())
                })();

                if let Err(err) = step_res {
                    worker_token.cancel();
                    work_q.cv.notify_all();
                    return Err(err);
                }
            }
        }));
    }
    drop(db_tx);

    let queue = Arc::new(Mutex::new(VecDeque::from(batches)));
    let auth_proof = crypto.map(SessionCrypto::auth_proof).unwrap_or([0u8; 32]);
    let crypto_arc = crypto.cloned().map(Arc::new);

    const PIPELINE_DEPTH: usize = 2;
    const SUB_BATCH_MAX_FILES: usize = 16;
    const SUB_BATCH_MAX_BYTES: usize = 512 * 1024;

    let mut handles = Vec::with_capacity(stream_count);
    for _ in 0..stream_count {
        let conn = connection.clone();
        let session_id = ticket.session_id;
        let crypto_cl = crypto_arc.clone();
        let queue = queue.clone();
        let tiny_pool = tiny_pool.clone();
        let token = token.clone();
        let work_sem = work_sem.clone();
        let work_queue = work_queue.clone();

        handles.push(tokio::spawn(async move {
            let (mut send, mut recv) = conn
                .open_bi()
                .await
                .map_err(|e| TossError::connection_failed(format!("open packed bi: {e}")))?;
            write_request(
                &mut send,
                &WireRequest::PackedStream(Handshake::new(session_id, auth_proof, 0)),
            )
            .await?;
            let ack = read_ack(&mut recv).await?;
            if ack.status != WireStatus::Ok {
                return Err(ack.status.into_error());
            }

            let mut recv_buf = vec![0u8; TINY_FILE_THRESHOLD as usize];
            let mut in_flight: VecDeque<Vec<TinyEntry>> = VecDeque::with_capacity(PIPELINE_DEPTH);

            let pop_batch = |q: &Mutex<VecDeque<Vec<TinyEntry>>>| -> Option<Vec<TinyEntry>> {
                let mut guard = match q.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                guard.pop_front()
            };

            while in_flight.len() < PIPELINE_DEPTH {
                let Some(batch) = pop_batch(&queue) else {
                    break;
                };
                let indices = PackedSmallBatch {
                    file_indices: batch.iter().map(|e| e.wire_file_index).collect(),
                };
                write_packed_batch_request(&mut send, &indices).await?;
                in_flight.push_back(batch);
            }

            while let Some(batch) = in_flight.pop_front() {
                if token.is_cancelled() {
                    return Err(TossError::Canceled);
                }
                if let Some(next_batch) = pop_batch(&queue) {
                    let indices = PackedSmallBatch {
                        file_indices: next_batch.iter().map(|e| e.wire_file_index).collect(),
                    };
                    write_packed_batch_request(&mut send, &indices).await?;
                    in_flight.push_back(next_batch);
                }

                let mut sub_batch = Vec::with_capacity(SUB_BATCH_MAX_FILES);
                let mut sub_bytes = 0usize;

                for expected in batch {
                    if token.is_cancelled() {
                        return Err(TossError::Canceled);
                    }
                    let (frame_status, file_index, len, tag_or_hash) = tokio::select! {
                        _ = token.cancelled() => return Err(TossError::Canceled),
                        r = read_packed_file_frame(&mut recv, &mut recv_buf) => r?,
                    };
                    if frame_status != WireStatus::Ok {
                        return Err(frame_status.into_error());
                    }
                    if file_index != expected.wire_file_index || len as u64 != expected.item.size {
                        return Err(TossError::protocol_mismatch(format!(
                            "packed frame mismatch: got file_index={file_index} len={len}, expected {} len={}",
                            expected.wire_file_index, expected.item.size
                        )));
                    }

                    let mut pbuf = tiny_pool.acquire_len(len);
                    if len > 0 {
                        pbuf[..len].copy_from_slice(&recv_buf[..len]);
                    }
                    let hash_hex = if let Some(ref c) = crypto_cl {
                        let mut tag = [0u8; AEAD_TAG_LEN];
                        tag.copy_from_slice(&tag_or_hash[..AEAD_TAG_LEN]);
                        c.decrypt_chunk_in_place(file_index, 0, true, &mut pbuf[..len], &tag)?;
                        HEXUPPER.encode(blake3::hash(&pbuf[..len]).as_bytes())
                    } else {
                        let actual = *blake3::hash(&pbuf[..len]).as_bytes();
                        if actual != tag_or_hash {
                            return Err(TossError::chunk_corrupted(format!(
                                "BLAKE3 mismatch on packed file {}",
                                expected.item.relative_path
                            )));
                        }
                        HEXUPPER.encode(&actual)
                    };

                    sub_bytes += len;
                    sub_batch.push(VerifiedTinyFile {
                        index: expected.index,
                        item: expected.item,
                        final_dest: expected.final_dest,
                        len,
                        buf: pbuf,
                        hash_hex,
                    });

                    if sub_batch.len() >= SUB_BATCH_MAX_FILES || sub_bytes >= SUB_BATCH_MAX_BYTES {
                        let chunk = std::mem::take(&mut sub_batch);
                        sub_bytes = 0;
                        enqueue_tiny_work(&work_sem, &work_queue, chunk, &token).await?;
                    }
                }

                if !sub_batch.is_empty() {
                    enqueue_tiny_work(&work_sem, &work_queue, sub_batch, &token).await?;
                }
            }

            let _ = write_packed_batch_request(
                &mut send,
                &PackedSmallBatch {
                    file_indices: Vec::new(),
                },
            )
            .await;
            let _ = send.finish();
            Ok::<(), TossError>(())
        }));
    }

    let mut first_err: Option<TossError> = None;
    for h in handles {
        match h.await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                token.cancel();
                work_queue.cv.notify_all();
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
            Err(join_err) => {
                token.cancel();
                work_queue.cv.notify_all();
                if first_err.is_none() {
                    first_err = Some(TossError::engine(join_err));
                }
            }
        }
    }
    {
        let mut guard = match work_queue.state.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.1 = true;
        work_queue.cv.notify_all();
    }

    for dh in disk_handles {
        match dh.await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                token.cancel();
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
            Err(join_err) => {
                token.cancel();
                if first_err.is_none() {
                    first_err = Some(TossError::engine(join_err));
                }
            }
        }
    }

    if let Some(dbh) = db_handle {
        match dbh.await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
            Err(join_err) => {
                if first_err.is_none() {
                    first_err = Some(TossError::engine(join_err));
                }
            }
        }
    }

    if let Some(err) = first_err {
        return Err(err);
    }
    if let Ok(mut rep) = reporter.lock() {
        let done = bytes_done_atomic.load(Ordering::Acquire);
        let comp = completed_atomic.load(Ordering::Acquire) as usize;
        rep.set_completed(comp);
        rep.tick(done, 0, true, STATE_ACTIVE);
    }
    Ok(())
}

async fn verify_chunk_with_peer(
    connection: &Connection,
    ticket: &TossTicket,
    crypto: Option<&SessionCrypto>,
    file_index: u32,
    chunk_index: u64,
    verified_bytes: u64,
    last_chunk_hash: [u8; 32],
) -> TossResult<[u8; 32]> {
    let (mut send, mut recv) = connection
        .open_bi()
        .await
        .map_err(|e| TossError::connection_failed(format!("open verify bi: {e}")))?;
    let auth_proof = crypto.map(SessionCrypto::auth_proof).unwrap_or([0u8; 32]);
    write_request(
        &mut send,
        &WireRequest::VerifyChunk {
            handshake: Handshake::new(ticket.session_id, auth_proof, 0),
            resume: ResumeBitmap {
                file_index,
                verified_bytes,
                verified_chunks: chunk_index,
                last_chunk_hash,
            },
        },
    )
    .await?;
    let _ = send.finish();

    let ack = read_ack(&mut recv).await?;
    if ack.status != WireStatus::Ok {
        return Err(ack.status.into_error());
    }
    let frame = protocol::read_frame(&mut recv, 128).await?;
    if let Some(c) = crypto {
        c.decrypt_verify_hash(file_index, chunk_index, &frame)
    } else {
        if frame.len() != 32 {
            return Err(TossError::protocol_mismatch("invalid verify hash frame length"));
        }
        let mut out = [0u8; 32];
        out.copy_from_slice(&frame);
        Ok(out)
    }
}

async fn verify_file_eof_with_peer(
    connection: &Connection,
    ticket: &TossTicket,
    crypto: Option<&SessionCrypto>,
    file_index: u32,
) -> TossResult<[u8; 32]> {
    let (mut send, mut recv) = connection
        .open_bi()
        .await
        .map_err(|e| TossError::connection_failed(format!("open eof bi: {e}")))?;
    let auth_proof = crypto.map(SessionCrypto::auth_proof).unwrap_or([0u8; 32]);
    write_request(
        &mut send,
        &WireRequest::VerifyFileEof {
            handshake: Handshake::new(ticket.session_id, auth_proof, 0),
            file_index,
        },
    )
    .await?;
    let _ = send.finish();

    let ack = read_ack(&mut recv).await?;
    if ack.status != WireStatus::Ok {
        return Err(ack.status.into_error());
    }
    let frame = protocol::read_frame(&mut recv, 128).await?;
    if let Some(c) = crypto {
        c.decrypt_verify_hash(file_index, u64::MAX, &frame)
    } else {
        if frame.len() != 32 {
            return Err(TossError::protocol_mismatch("invalid eof hash frame length"));
        }
        let mut out = [0u8; 32];
        out.copy_from_slice(&frame);
        Ok(out)
    }
}

struct TinyEntry {
    index: usize,
    wire_file_index: u32,
    item: Box<ItemRow>,
    final_dest: PathBuf,
}

struct VerifiedTinyFile {
    index: usize,
    item: Box<ItemRow>,
    final_dest: PathBuf,
    len: usize,
    buf: PooledBuf,
    hash_hex: String,
}

type TinyWorkBatch = (Vec<VerifiedTinyFile>, tokio::sync::OwnedSemaphorePermit);

struct SharedTinyWork {
    state: Mutex<(VecDeque<TinyWorkBatch>, bool)>,
    cv: std::sync::Condvar,
}

async fn enqueue_tiny_work(
    work_sem: &Arc<tokio::sync::Semaphore>,
    work_queue: &Arc<SharedTinyWork>,
    chunk: Vec<VerifiedTinyFile>,
    token: &CancellationToken,
) -> TossResult<()> {
    let permit = tokio::select! {
        _ = token.cancelled() => return Err(TossError::Canceled),
        res = work_sem.clone().acquire_owned() => {
            res.map_err(|_| TossError::Canceled)?
        }
    };
    let mut guard = match work_queue.state.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    guard.0.push_back((chunk, permit));
    work_queue.cv.notify_one();
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn download_prepared_item(
    engine: &Arc<TossEngine>,
    transfer_id: &str,
    connection: &Connection,
    ticket: &TossTicket,
    crypto: Option<&Arc<SessionCrypto>>,
    prep: PreparedItem,
    items_state: &Arc<Mutex<Vec<ItemRow>>>,
    reserved: &Mutex<HashSet<PathBuf>>,
    zero_trace: bool,
    token: &CancellationToken,
    reporter: &Arc<Mutex<ProgressReporter>>,
    bytes_done_atomic: &Arc<AtomicU64>,
    completed_atomic: &Arc<AtomicU64>,
    num_streams: usize,
    segment_chunks: u64,
    emitted_ready: &Mutex<HashSet<usize>>,
) -> TossResult<()> {
    let PreparedItem::NeedTransfer {
        index,
        wire_file_index,
        item,
        part_path,
        final_dest,
        start_chunk,
        safe_offset,
        last_chunk_hash,
    } = prep
    else {
        return Ok(());
    };

    let total_chunks = chunk_count_for_size(item.size);
    if start_chunk >= total_chunks {
        let renamed = rename_part_no_clobber(&part_path, &final_dest, reserved).await?;
        write_motw(&renamed);
        mark_file_finished(
            engine,
            transfer_id,
            &item,
            index,
            &renamed,
            &last_chunk_hash,
            items_state,
            zero_trace,
            reporter,
            bytes_done_atomic,
            completed_atomic,
            emitted_ready,
        );
        return Ok(());
    }

    let (cursor_tx, cursor_rx) = watch::channel(start_chunk);
    struct IncomingChunk {
        chunk_idx: u64,
        len: usize,
        buf: PooledBuf,
        plain_hash: [u8; 32],
        hash_hex: String,
        eof_digest: Option<[u8; 32]>,
    }
    let (chunk_tx, mut chunk_rx) = tokio::sync::mpsc::channel::<IncomingChunk>(24);

    let writer_part = part_path.clone();
    let writer_part_str = part_path.to_string_lossy().to_string();
    let writer_rel = item.relative_path.clone();
    let writer_name = item.file_name.clone();
    let writer_tid = transfer_id.to_string();
    let writer_db = engine.db.clone();
    let writer_reporter = reporter.clone();
    let writer_bytes = bytes_done_atomic.clone();
    let writer_items_state = items_state.clone();
    let init_last_hash = last_chunk_hash.clone();
    let file_size = item.size;
    let write_pool = engine.write_pool.clone();
    // Single-pass per-chunk BLAKE3 + VerifyFileEof eliminates double whole-file hashing on both peers.
    let inline_eof_mode = false;

    // On resume (start_chunk > 0), hash the already-verified 0..start_chunk disk prefix in parallel
    // while network workers immediately begin downloading start_chunk..total_chunks.
    let prefix_hash_handle = if start_chunk > 0 {
        let prefix_part = part_path.clone();
        Some(tokio::task::spawn_blocking(move || -> TossResult<Vec<[u8; 32]>> {
            let mut rf = File::open(to_fs_path(&prefix_part))?;
            rf.seek(SeekFrom::Start(0))?;
            let mut out = Vec::with_capacity(start_chunk as usize);
            let mut tmp = vec![0u8; CHUNK_SIZE];
            for cidx in 0..start_chunk {
                let off = cidx.saturating_mul(CHUNK_SIZE as u64);
                let clen = file_size.saturating_sub(off).min(CHUNK_SIZE as u64) as usize;
                if clen > 0 {
                    rf.read_exact(&mut tmp[..clen])?;
                }
                out.push(*blake3::hash(&tmp[..clen]).as_bytes());
            }
            Ok(out)
        }))
    } else {
        None
    };

    let writer_handle = tokio::task::spawn_blocking(
        move || -> TossResult<(u64, u64, String, Vec<[u8; 32]>)> {
            let fs_part = to_fs_path(&writer_part);
            let mut raw_file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&fs_part)?;

            let mut chunk_hashes = Vec::with_capacity((total_chunks.saturating_sub(start_chunk)) as usize);
            raw_file.seek(SeekFrom::Start(safe_offset))?;

            let use_coalesce = file_size >= WRITE_BUF_BYTES as u64;
            let mut coalesce_buf = if use_coalesce {
                Some(write_pool.acquire())
            } else {
                None
            };
            let mut coalesce_pos = 0usize;

            let mut next_chunk = start_chunk;
            let mut written_bytes = safe_offset;
            let mut current_hash = init_last_hash;
            let mut reorder: BTreeMap<u64, IncomingChunk> = BTreeMap::new();
            let mut bytes_since_ckpt = 0u64;
            let mut last_ckpt = Instant::now();
            let mut whole_hasher = if inline_eof_mode {
                Some(blake3::Hasher::new())
            } else {
                None
            };
            let mut expected_inline_eof: Option<[u8; 32]> = None;

            while let Some(incoming) = chunk_rx.blocking_recv() {
                reorder.insert(incoming.chunk_idx, incoming);
                while let Some(item_chunk) = reorder.remove(&next_chunk) {
                    let clen = item_chunk.len;
                    if let Some(ref mut hasher) = whole_hasher {
                        hasher.update(&item_chunk.buf[..clen]);
                    } else {
                        chunk_hashes.push(item_chunk.plain_hash);
                    }
                    if let Some(eof) = item_chunk.eof_digest {
                        expected_inline_eof = Some(eof);
                    }

                    if let Some(ref mut cbuf) = coalesce_buf {
                        let slice = &item_chunk.buf[..clen];
                        let mut off = 0usize;
                        while off < slice.len() {
                            let space = WRITE_BUF_BYTES - coalesce_pos;
                            let take = space.min(slice.len() - off);
                            cbuf[coalesce_pos..coalesce_pos + take]
                                .copy_from_slice(&slice[off..off + take]);
                            coalesce_pos += take;
                            off += take;
                            if coalesce_pos == WRITE_BUF_BYTES {
                                raw_file.write_all(&cbuf[..WRITE_BUF_BYTES])?;
                                coalesce_pos = 0;
                            }
                        }
                    } else if clen > 0 {
                        raw_file.write_all(&item_chunk.buf[..clen])?;
                    }
                    drop(item_chunk.buf);

                    let clen_u64 = clen as u64;
                    next_chunk += 1;
                    written_bytes = written_bytes.saturating_add(clen_u64);
                    bytes_since_ckpt = bytes_since_ckpt.saturating_add(clen_u64);
                    current_hash = item_chunk.hash_hex;

                    let _ = cursor_tx.send(next_chunk);

                    let total_done = writer_bytes
                        .fetch_add(clen_u64, Ordering::Relaxed)
                        .saturating_add(clen_u64);
                    if let Ok(mut rep) = writer_reporter.lock() {
                        rep.set_file(writer_name.clone(), index, file_size);
                        rep.tick(total_done, written_bytes, false, STATE_ACTIVE);
                    }

                    if bytes_since_ckpt >= CHECKPOINT_BYTES
                        || last_ckpt.elapsed() >= CHECKPOINT_INTERVAL
                    {
                        if let Some(ref cbuf) = coalesce_buf {
                            if coalesce_pos > 0 {
                                raw_file.write_all(&cbuf[..coalesce_pos])?;
                                coalesce_pos = 0;
                            }
                        }
                        raw_file.flush()?;
                        bytes_since_ckpt = 0;
                        last_ckpt = Instant::now();
                        if !zero_trace {
                            let _ = writer_db.update_item_checkpoint(
                                &writer_tid,
                                &writer_rel,
                                written_bytes,
                                &current_hash,
                                &writer_part_str,
                                IT_DOWNLOADING,
                            );
                        }
                        if let Ok(mut guard) = writer_items_state.lock() {
                            if let Some(slot) = guard.get_mut(index) {
                                slot.verified_bytes = written_bytes;
                                slot.last_chunk_hash = current_hash.clone();
                            }
                        }
                    }
                }
            }

            if let Some(ref cbuf) = coalesce_buf {
                if coalesce_pos > 0 {
                    raw_file.write_all(&cbuf[..coalesce_pos])?;
                }
            }
            drop(coalesce_buf);
            raw_file.flush()?;
            if file_size >= LARGE_FILE_THRESHOLD {
                raw_file.sync_data()?;
            }
            drop(raw_file);

            if next_chunk == total_chunks {
                if let Some(hasher) = whole_hasher {
                    let actual_eof = *hasher.finalize().as_bytes();
                    let expected_eof = expected_inline_eof.ok_or_else(|| {
                        TossError::protocol_mismatch("missing inline EOF BLAKE3 digest")
                    })?;
                    if actual_eof != expected_eof {
                        return Err(TossError::chunk_corrupted(format!(
                            "whole-file EOF BLAKE3 mismatch on {writer_rel}"
                        )));
                    }
                }
            }

            Ok((next_chunk, written_bytes, current_hash, chunk_hashes))
        },
    );

    let next_req_chunk = Arc::new(AtomicU64::new(start_chunk));
    let worker_failed = Arc::new(AtomicBool::new(false));
    let item_token = token.child_token();
    let segment_chunks = segment_chunks.max(1);
    let mut workers = Vec::with_capacity(num_streams);

    for _ in 0..num_streams {
        let conn = connection.clone();
        let ticket = ticket.clone();
        let crypto = crypto.cloned();
        let next_req = next_req_chunk.clone();
        let mut my_cursor_rx = cursor_rx.clone();
        let tx = chunk_tx.clone();
        let token = item_token.clone();
        let failed = worker_failed.clone();
        let chunk_pool = engine.chunk_pool.clone();
        let want_eof_hash = inline_eof_mode;

        workers.push(tokio::spawn(async move {
            loop {
                if token.is_cancelled() {
                    return Err(TossError::Canceled);
                }
                if failed.load(Ordering::Acquire) {
                    return Ok(());
                }
                let seg_start = next_req.fetch_add(segment_chunks, Ordering::AcqRel);
                if seg_start >= total_chunks {
                    return Ok(());
                }
                let seg_end = seg_start.saturating_add(segment_chunks).min(total_chunks);

                loop {
                    let cur = *my_cursor_rx.borrow_and_update();
                    if seg_start < cur.saturating_add(MAX_REORDER_CHUNKS) {
                        break;
                    }
                    if token.is_cancelled() {
                        return Err(TossError::Canceled);
                    }
                    if failed.load(Ordering::Acquire) {
                        return Ok(());
                    }
                    tokio::select! {
                        res = my_cursor_rx.changed() => {
                            if res.is_err() {
                                return Ok(());
                            }
                        }
                        _ = token.cancelled() => return Err(TossError::Canceled),
                    }
                }

                let (mut send, mut recv) = conn
                    .open_bi()
                    .await
                    .map_err(|e| TossError::connection_failed(format!("open range bi: {e}")))?;
                let auth_proof = crypto
                    .as_ref()
                    .map(|c| c.auth_proof())
                    .unwrap_or([0u8; 32]);
                write_request(
                    &mut send,
                    &WireRequest::GetRange {
                        handshake: Handshake::new(ticket.session_id, auth_proof, 0),
                        file_index: wire_file_index,
                        start_chunk: seg_start,
                        end_chunk: seg_end,
                        want_eof_hash,
                    },
                )
                .await?;
                let _ = send.finish();

                let ack = read_ack(&mut recv).await?;
                if ack.status != WireStatus::Ok {
                    return Err(ack.status.into_error());
                }

                let mut pending_verify: FuturesOrdered<
                    tokio::task::JoinHandle<TossResult<IncomingChunk>>,
                > = FuturesOrdered::new();

                for expected_idx in seg_start..seg_end {
                    while let Some(Some(joined)) = pending_verify.next().now_or_never() {
                        let verified = joined.map_err(TossError::engine)??;
                        if tx.send(verified).await.is_err() {
                            return Err(TossError::Canceled);
                        }
                    }
                    if pending_verify.len() >= VERIFY_PIPELINE_DEPTH {
                        let joined = tokio::select! {
                            _ = token.cancelled() => return Err(TossError::Canceled),
                            r = pending_verify.next() => r,
                        };
                        if let Some(joined) = joined {
                            let verified = joined.map_err(TossError::engine)??;
                            if tx.send(verified).await.is_err() {
                                return Err(TossError::Canceled);
                            }
                        }
                    }

                    if token.is_cancelled() {
                        return Err(TossError::Canceled);
                    }
                    let mut pooled_buf = chunk_pool.acquire_len(0);
                    let frame = tokio::select! {
                        _ = token.cancelled() => return Err(TossError::Canceled),
                        r = read_parallel_chunk_frame_into(&mut recv, &mut pooled_buf) => r?,
                    };
                    if frame.file_index != wire_file_index || frame.chunk_index != expected_idx {
                        return Err(TossError::protocol_mismatch(format!(
                            "unexpected chunk frame file={} chunk={}, expected file={} chunk={}",
                            frame.file_index, frame.chunk_index, wire_file_index, expected_idx
                        )));
                    }

                    let len = pooled_buf.len();
                    let crypto_cl = crypto.clone();
                    let is_final = frame.chunk_index + 1 == total_chunks;
                    let tag_or_hash = frame.chunk_hash_or_tag;
                    let raw_eof = frame.eof_hash;
                    let cidx = frame.chunk_index;

                    let eof_digest = if let Some(ref eof_bytes) = raw_eof {
                        if let Some(ref c) = crypto_cl {
                            Some(c.decrypt_verify_hash(wire_file_index, u64::MAX, eof_bytes)?)
                        } else if eof_bytes.len() == 32 {
                            let mut out = [0u8; 32];
                            out.copy_from_slice(eof_bytes);
                            Some(out)
                        } else {
                            return Err(TossError::protocol_mismatch("invalid eof digest len"));
                        }
                    } else {
                        None
                    };

                    if len >= 128 * 1024 {
                        pending_verify.push_back(tokio::task::spawn_blocking(
                            move || -> TossResult<IncomingChunk> {
                                let (plain_hash, hex) = verify_or_decrypt_chunk(
                                    crypto_cl.as_deref(),
                                    wire_file_index,
                                    cidx,
                                    is_final,
                                    &mut pooled_buf[..len],
                                    &tag_or_hash,
                                )?;
                                Ok(IncomingChunk {
                                    chunk_idx: cidx,
                                    len,
                                    buf: pooled_buf,
                                    plain_hash,
                                    hash_hex: hex,
                                    eof_digest,
                                })
                            },
                        ));
                    } else {
                        while let Some(joined) = pending_verify.next().await {
                            let verified = joined.map_err(TossError::engine)??;
                            if tx.send(verified).await.is_err() {
                                return Err(TossError::Canceled);
                            }
                        }
                        let (plain_hash, hex) = verify_or_decrypt_chunk(
                            crypto_cl.as_deref(),
                            wire_file_index,
                            cidx,
                            is_final,
                            &mut pooled_buf[..len],
                            &tag_or_hash,
                        )?;
                        if tx
                            .send(IncomingChunk {
                                chunk_idx: cidx,
                                len,
                                buf: pooled_buf,
                                plain_hash,
                                hash_hex: hex,
                                eof_digest,
                            })
                            .await
                            .is_err()
                        {
                            return Err(TossError::Canceled);
                        }
                    }
                }
                while let Some(joined) = pending_verify.next().await {
                    let verified = joined.map_err(TossError::engine)??;
                    if tx.send(verified).await.is_err() {
                        return Err(TossError::Canceled);
                    }
                }
            }
        }));
    }
    drop(chunk_tx);

    let mut first_err: Option<TossError> = None;
    for w in workers {
        match w.await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                worker_failed.store(true, Ordering::Release);
                item_token.cancel();
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
            Err(join_err) => {
                worker_failed.store(true, Ordering::Release);
                item_token.cancel();
                if first_err.is_none() {
                    first_err = Some(TossError::engine(join_err));
                }
            }
        }
    }

    let (written_chunks, written_bytes, final_hash, tail_hashes) = writer_handle
        .await
        .map_err(TossError::engine)??;

    if written_chunks < total_chunks {
        if let Some(h) = prefix_hash_handle {
            h.abort();
        }
        if !zero_trace {
            let status = if first_err
                .as_ref()
                .is_some_and(|e| matches!(e, TossError::ChunkCorrupted(_)))
            {
                IT_FAILED
            } else {
                IT_PENDING
            };
            let _ = engine.db.update_item_checkpoint(
                transfer_id,
                &item.relative_path,
                written_bytes,
                &final_hash,
                &part_path.to_string_lossy(),
                status,
            );
        }
        if let Ok(mut guard) = items_state.lock() {
            if let Some(slot) = guard.get_mut(index) {
                slot.verified_bytes = written_bytes;
                slot.last_chunk_hash = final_hash;
            }
        }
        return Err(first_err.unwrap_or(TossError::Canceled));
    }

    if let Some(err) = first_err {
        if let Some(h) = prefix_hash_handle {
            h.abort();
        }
        return Err(err);
    }

    let mut chunk_hashes = if let Some(h) = prefix_hash_handle {
        h.await.map_err(TossError::engine)??
    } else {
        Vec::with_capacity(tail_hashes.len())
    };
    chunk_hashes.extend_from_slice(&tail_hashes);

    if !inline_eof_mode {
        let peer_eof = verify_file_eof_with_peer(
            connection,
            ticket,
            crypto.map(Arc::as_ref),
            wire_file_index,
        )
        .await?;
        let local_eof = compute_chunk_tree_eof(&chunk_hashes);
        if local_eof != peer_eof {
            return Err(TossError::chunk_corrupted(format!(
                "EOF chunk-tree BLAKE3 mismatch on {}",
                item.relative_path
            )));
        }
    }

    let renamed = rename_part_no_clobber(&part_path, &final_dest, reserved).await?;
    write_motw(&renamed);
    mark_file_finished(
        engine,
        transfer_id,
        &item,
        index,
        &renamed,
        &final_hash,
        items_state,
        zero_trace,
        reporter,
        bytes_done_atomic,
        completed_atomic,
        emitted_ready,
    );
    Ok(())
}

fn verify_or_decrypt_chunk(
    crypto: Option<&SessionCrypto>,
    file_index: u32,
    chunk_idx: u64,
    is_final: bool,
    payload: &mut [u8],
    tag_or_hash: &[u8; 32],
) -> TossResult<([u8; 32], String)> {
    if let Some(c) = crypto {
        let mut tag = [0u8; AEAD_TAG_LEN];
        tag.copy_from_slice(&tag_or_hash[..AEAD_TAG_LEN]);
        c.decrypt_chunk_in_place(file_index, chunk_idx, is_final, payload, &tag)?;
        let plain_hash = *blake3::hash(payload).as_bytes();
        Ok((plain_hash, HEXUPPER.encode(&plain_hash)))
    } else {
        let actual = *blake3::hash(payload).as_bytes();
        if actual != *tag_or_hash {
            return Err(TossError::chunk_corrupted(format!(
                "BLAKE3 chunk mismatch on file {file_index} chunk {chunk_idx}"
            )));
        }
        Ok((actual, HEXUPPER.encode(&actual)))
    }
}

#[allow(dead_code)]
fn rename_part_no_clobber_sync(
    part: &Path,
    destination: &Path,
    reserved: &Mutex<HashSet<PathBuf>>,
) -> TossResult<PathBuf> {
    let mut target = destination.to_path_buf();
    let mut last_error = std::io::Error::other("rename failed");
    let fs_part = to_fs_path(part);
    for attempt in 0..10u64 {
        if to_fs_path(&target).exists() {
            let mut guard = match reserved.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            target = resolve_non_colliding_path(destination, &mut guard);
        }
        match std::fs::rename(&fs_part, to_fs_path(&target)) {
            Ok(()) => return Ok(target),
            Err(err) => {
                last_error = err;
                std::thread::sleep(Duration::from_millis(80 + attempt * 40));
            }
        }
    }
    Err(TossError::from(last_error))
}

#[allow(clippy::too_many_arguments)]
fn mark_file_finished(
    engine: &TossEngine,
    transfer_id: &str,
    item: &ItemRow,
    index: usize,
    final_dest: &Path,
    last_hash: &str,
    items_state: &Arc<Mutex<Vec<ItemRow>>>,
    zero_trace: bool,
    reporter: &Arc<Mutex<ProgressReporter>>,
    bytes_done_atomic: &Arc<AtomicU64>,
    completed_atomic: &Arc<AtomicU64>,
    emitted_ready: &Mutex<HashSet<usize>>,
) {
    let completed = completed_atomic.fetch_add(1, Ordering::AcqRel) as usize + 1;
    let total_done = bytes_done_atomic.load(Ordering::Acquire);
    let final_str = final_dest.to_string_lossy().to_string();

    if !zero_trace {
        let _ = engine.db.mark_item_completed(
            transfer_id,
            &item.relative_path,
            &final_str,
            item.size,
            last_hash,
        );
    }
    if let Ok(mut guard) = items_state.lock() {
        if let Some(slot) = guard.get_mut(index) {
            slot.status = IT_COMPLETED.to_string();
            slot.verified_bytes = item.size;
            slot.final_path = final_str;
            slot.part_path.clear();
            slot.last_chunk_hash = last_hash.to_string();
        }
    }
    if let Ok(mut rep) = reporter.lock() {
        rep.set_completed(completed);
        rep.set_file(item.file_name.clone(), idx_or_0(index), item.size);
        rep.tick(total_done, item.size, true, STATE_ACTIVE);
    }
    finish_item(engine, transfer_id, item, index, final_dest, emitted_ready);
}

fn idx_or_0(index: usize) -> usize {
    index
}

fn finish_item(
    engine: &TossEngine,
    transfer_id: &str,
    item: &ItemRow,
    index: usize,
    destination: &Path,
    emitted_ready: &Mutex<HashSet<usize>>,
) {
    let should_emit = {
        let mut guard = match emitted_ready.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.insert(index)
    };
    if !should_emit {
        return;
    }
    engine.emit_file_ready(FileReadyEvent {
        transfer_id: transfer_id.to_string(),
        file_name: item.file_name.clone(),
        relative_path: item.relative_path.clone(),
        full_path: destination.to_string_lossy().to_string(),
        index,
    });
}

pub fn resolve_non_colliding_path(destination: &Path, reserved: &mut HashSet<PathBuf>) -> PathBuf {
    if !to_fs_path(destination).exists() && !reserved.contains(destination) {
        reserved.insert(destination.to_path_buf());
        return destination.to_path_buf();
    }
    let file_name = destination
        .file_name()
        .map(|v| v.to_string_lossy().to_string())
        .unwrap_or_else(|| "file".to_string());
    let (stem, ext) = split_name_ext(&file_name);
    for index in 1..10_000 {
        let candidate = destination.with_file_name(format!("{stem} ({index}){ext}"));
        if !to_fs_path(&candidate).exists() && !reserved.contains(&candidate) {
            reserved.insert(candidate.clone());
            return candidate;
        }
    }
    let fallback = destination.with_file_name(format!("{stem} ({}){ext}", reserved.len() + 1));
    reserved.insert(fallback.clone());
    fallback
}

fn split_name_ext(file_name: &str) -> (&str, &str) {
    match file_name.rfind('.') {
        Some(idx) if idx > 0 => (&file_name[..idx], &file_name[idx..]),
        _ => (file_name, ""),
    }
}

pub fn part_path(destination: &Path) -> PathBuf {
    let name = destination
        .file_name()
        .map(|value| value.to_string_lossy().to_string())
        .unwrap_or_else(|| "file".to_string());
    destination.with_file_name(format!("{name}.part"))
}

fn strip_part_suffix(part: &Path) -> Option<PathBuf> {
    let name = part.file_name()?.to_str()?;
    let orig = name.strip_suffix(".part")?;
    Some(part.with_file_name(orig))
}

async fn rename_part_no_clobber(
    part: &Path,
    destination: &Path,
    reserved: &Mutex<HashSet<PathBuf>>,
) -> TossResult<PathBuf> {
    let mut target = destination.to_path_buf();
    let mut last_error = std::io::Error::other("rename failed");
    let fs_part = to_fs_path(part);
    for attempt in 0..10u64 {
        if to_fs_path(&target).exists() {
            let mut guard = match reserved.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            target = resolve_non_colliding_path(destination, &mut guard);
        }
        match tokio::fs::rename(&fs_part, to_fs_path(&target)).await {
            Ok(()) => return Ok(target),
            Err(err) => {
                last_error = err;
                tokio::time::sleep(Duration::from_millis(80 + attempt * 40)).await;
            }
        }
    }
    Err(TossError::from(last_error))
}

#[cfg(test)]
pub async fn hash_file(path: PathBuf) -> TossResult<String> {
    tokio::task::spawn_blocking(move || -> TossResult<String> {
        let mut file = File::open(to_fs_path(&path))?;
        let mut hasher = blake3::Hasher::new();
        let mut buffer = vec![0u8; 512 * 1024];
        loop {
            let read = file.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
        }
        Ok(hasher.finalize().to_hex().to_string())
    })
    .await
    .map_err(TossError::engine)?
}
