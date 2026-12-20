use std::{
    collections::{HashMap, HashSet, VecDeque},
    fs::{File, OpenOptions},
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex, RwLock,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use iroh::{endpoint::Connection, Endpoint};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    archive::{
        ArchiveBatcher, ArchiveStore, ArchiveTransferRow, ChunkBitset, ChunkBitsetUpdate,
        ItemCompletion,
    },
    buf_pool::{BufferPool, PooledBuf},
    error::{TossError, TossResult},
    net::{
        bind_endpoint, large_stream_count, sample_connection_telemetry, small_stream_count,
        tune_receive_window, wait_for_direct_path, NetConfig, CONNECTION_RECEIVE_WINDOW,
        DIRECT_UPGRADE_WAIT, TOSS_V2_ALPN,
    },
    protocol::{
        check_disk_space, chunk_count_for_size, chunk_len_for_index, compute_auth_mac,
        derive_password_key, ensure_safe_parent_dir_cached, read_postcard_frame, sanitize_rel_path,
        write_postcard_frame, AuthResult, ClientAuth, Manifest, ManifestFile, ServerChallenge,
        StreamHello, LARGE_CHUNK_SIZE, LARGE_FILE_THRESHOLD, MEDIUM_READ_CHUNK,
        PROGRESS_THROTTLE_MS, PROTOCOL_VERSION, SMALL_BUF_WRITER_SIZE, TINY_READ_THRESHOLD,
    },
    sender::{FileReadyEvent, ProgressEvent, TransferEvents},
    ticket::TossTicket,
};

#[cfg(any(target_os = "android", target_os = "ios"))]
const LARGE_WRITER_DEPTH: usize = 2;
#[cfg(not(any(target_os = "android", target_os = "ios")))]
const LARGE_WRITER_DEPTH: usize = 4;

#[cfg(any(target_os = "android", target_os = "ios"))]
const SMALL_WRITER_DEPTH: usize = 4;
#[cfg(not(any(target_os = "android", target_os = "ios")))]
const SMALL_WRITER_DEPTH: usize = 8;

const TINY_WRITER_BATCH: usize = 32;

/// Result returned when a receive completes successfully.
#[derive(Debug, Clone)]
pub struct ReceiveResult {
    pub transfer_id: String,
    pub manifest: Manifest,
    pub target_dir: PathBuf,
    pub bytes_received_this_run: u64,
    pub files_completed: usize,
}

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn part_path_for(final_path: &Path) -> PathBuf {
    let mut name = final_path.as_os_str().to_os_string();
    name.push(".part");
    PathBuf::from(name)
}

fn write_exact_at(file: &File, offset: u64, data: &[u8]) -> std::io::Result<()> {
    #[cfg(target_os = "windows")]
    {
        use std::os::windows::fs::FileExt;
        let mut written = 0usize;
        while written < data.len() {
            let n = file.seek_write(&data[written..], offset + written as u64)?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "seek_write returned 0 bytes",
                ));
            }
            written += n;
        }
        Ok(())
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        let mut written = 0usize;
        while written < data.len() {
            let n = file.write_at(&data[written..], offset + written as u64)?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "write_at returned 0 bytes",
                ));
            }
            written += n;
        }
        Ok(())
    }
}

/// Fast atomic rename avoiding an extra `exists()` NTFS stat on brand-new files.
fn atomic_replace(part: &Path, final_path: &Path) -> TossResult<()> {
    match std::fs::rename(part, final_path) {
        Ok(()) => Ok(()),
        Err(first_err) => {
            if final_path.exists() {
                let _ = std::fs::remove_file(final_path);
                std::fs::rename(part, final_path)?;
                Ok(())
            } else {
                Err(first_err.into())
            }
        }
    }
}

fn coalesce_contiguous_ranges(missing: &[u64]) -> Vec<(u64, u64)> {
    let mut ranges = Vec::new();
    let mut iter = missing.iter().copied();
    let Some(mut start) = iter.next() else {
        return ranges;
    };
    let mut end = start + 1;
    for idx in iter {
        if idx == end {
            end += 1;
        } else {
            ranges.push((start, end));
            start = idx;
            end = idx + 1;
        }
    }
    ranges.push((start, end));
    ranges
}

async fn connect_and_auth(
    endpoint: &Endpoint,
    ticket: &TossTicket,
    password: Option<&str>,
    preview_only: bool,
) -> TossResult<(Connection, Manifest)> {
    let conn = endpoint
        .connect(ticket.addr.clone(), TOSS_V2_ALPN)
        .await
        .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;

    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;

    write_postcard_frame(
        &mut send,
        &StreamHello::Control {
            version: PROTOCOL_VERSION,
            session_id: ticket.session_id,
        },
    )
    .await?;

    let challenge: ServerChallenge = read_postcard_frame(&mut recv).await?;
    if !challenge.ok {
        return Err(TossError::ProtocolMismatch(
            challenge
                .error
                .unwrap_or_else(|| "handshake rejected".into()),
        ));
    }

    let mac = if challenge.locked {
        let pw = password
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or(TossError::PasswordRequired)?;
        let key = derive_password_key(pw);
        compute_auth_mac(&key, &ticket.session_id, &challenge.nonce)
    } else {
        [0u8; 32]
    };

    write_postcard_frame(&mut send, &ClientAuth { mac, preview_only }).await?;
    let _ = send.finish();

    let auth_res: AuthResult = read_postcard_frame(&mut recv).await?;
    if !auth_res.ok {
        if auth_res.error.as_deref() == Some("WRONG_PASSWORD") {
            return Err(TossError::WrongPassword);
        }
        return Err(TossError::ProtocolMismatch(
            auth_res.error.unwrap_or_else(|| "auth rejected".into()),
        ));
    }

    let manifest = auth_res
        .manifest
        .ok_or_else(|| TossError::ProtocolMismatch("missing manifest".into()))?;
    Ok((conn, manifest))
}

/// An already authenticated sender connection kept alive from `preview_ticket_connection`
/// so `receive_ticket_with_preconnected` can start sending data immediately without a second
/// endpoint bind, handshake, or NAT hole-punching wait.
pub struct PreconnectedReceive {
    pub endpoint: Endpoint,
    pub connection: Connection,
    pub manifest: Manifest,
}

/// Connects to a sender, authenticates (zero cleartext), retrieves the manifest, and disconnects.
pub async fn preview_ticket(
    raw_ticket: &str,
    password: Option<&str>,
    net_config: NetConfig,
) -> TossResult<Manifest> {
    let (manifest, endpoint, conn) =
        preview_ticket_connection(raw_ticket, password, net_config).await?;
    conn.close(0u32.into(), b"preview-done");
    endpoint.close().await;
    Ok(manifest)
}

/// Same as `preview_ticket`, but keeps the endpoint and connection open so the caller can hand
/// them to `receive_ticket_with_preconnected` instead of connecting a second time.
pub async fn preview_ticket_connection(
    raw_ticket: &str,
    password: Option<&str>,
    net_config: NetConfig,
) -> TossResult<(Manifest, Endpoint, Connection)> {
    let ticket = TossTicket::decode(raw_ticket)?;
    let endpoint = bind_endpoint(&net_config, false).await?;
    match connect_and_auth(&endpoint, &ticket, password, true).await {
        Ok((conn, manifest)) => Ok((manifest, endpoint, conn)),
        Err(e) => {
            endpoint.close().await;
            Err(e)
        }
    }
}

struct PreparedReceivePlan {
    completed_count: usize,
    already_bytes: u64,
    remaining_bytes: u64,
    sanitized_paths: HashMap<u32, PathBuf>,
    initial_bitsets: HashMap<(String, u32), ChunkBitset>,
    small_files: Vec<ManifestFile>,
    large_files: Vec<(ManifestFile, Vec<u64>, u64)>,
}

struct LargeFileState {
    file_meta: ManifestFile,
    total_chunks: u64,
    part_path: PathBuf,
    final_path: PathBuf,
    part_file: RwLock<Option<File>>,
    remaining_chunks: AtomicUsize,
}

struct LargeRangeTask {
    file: Arc<LargeFileState>,
    start_chunk: u64,
    end_chunk: u64,
}

struct TinyWriteItem {
    meta: ManifestFile,
    part_path: PathBuf,
    final_path: PathBuf,
    data: Option<PooledBuf>,
    len: usize,
    expected_hash: [u8; 32],
}

enum SmallWriteCmd {
    TinyBatch(Vec<TinyWriteItem>),
    BeginMedium {
        meta: ManifestFile,
        part_path: PathBuf,
        final_path: PathBuf,
        size: u64,
    },
    MediumChunk(PooledBuf, usize),
    EndMedium {
        expected_hash: [u8; 32],
    },
}

/// Receives all files for a `TOSS-...` ticket using:
/// - **NAT hole-punching upgrade wait**: waits briefly (event-driven) if starting on Relay so
///   Direct/LAN paths unlock full concurrency immediately.
/// - **Large files (`> 16 MiB`)**: work-stealing persistent `LargeRange` streams (6 LAN / 4 Direct /
///   2 Relay) with zero per-chunk RTT stalls, pooled 4 MiB buffers, and overlapped BLAKE3 + disk writes.
/// - **Small files (`<= 16 MiB`)**: 8 persistent worker streams (4 on Relay) with pooled network
///   reads overlapped against dedicated blocking disk writers (no Tokio stalls).
/// - **Batched SQLite WAL commits**: every 500ms or 100 items.
/// - **Dynamic BDP receive window + 150ms live telemetry**.
#[allow(clippy::too_many_arguments)]
pub async fn receive_ticket(
    raw_ticket: &str,
    target_dir: PathBuf,
    transfer_id: Option<String>,
    password: Option<&str>,
    net_config: NetConfig,
    archive: ArchiveStore,
    events: Arc<dyn TransferEvents>,
    cancel: CancellationToken,
) -> TossResult<ReceiveResult> {
    receive_ticket_with_preconnected(
        raw_ticket,
        target_dir,
        transfer_id,
        password,
        net_config,
        archive,
        events,
        cancel,
        None,
    )
    .await
}

/// Receives a ticket, optionally reusing a connection opened by `preview_ticket_connection`.
#[allow(clippy::too_many_arguments)]
pub async fn receive_ticket_with_preconnected(
    raw_ticket: &str,
    target_dir: PathBuf,
    transfer_id: Option<String>,
    password: Option<&str>,
    net_config: NetConfig,
    archive: ArchiveStore,
    events: Arc<dyn TransferEvents>,
    cancel: CancellationToken,
    preconnected: Option<PreconnectedReceive>,
) -> TossResult<ReceiveResult> {
    let ticket = TossTicket::decode(raw_ticket)?;
    let tid = transfer_id.unwrap_or_else(|| Uuid::new_v4().to_string());

    std::fs::create_dir_all(&target_dir)?;

    let (endpoint, conn, manifest) = match preconnected {
        Some(pre) => (pre.endpoint, pre.connection, pre.manifest),
        None => {
            let endpoint = bind_endpoint(&net_config, false).await?;
            let (conn, manifest) = match connect_and_auth(&endpoint, &ticket, password, false).await {
                Ok(pair) => pair,
                Err(e) => {
                    endpoint.close().await;
                    return Err(e);
                }
            };
            (endpoint, conn, manifest)
        }
    };

    // Start data immediately on whatever path is live (already Direct/LAN whenever possible).
    // Hole punching keeps running in the background and upgrades the path mid-transfer.
    let init_telem = if !net_config.lan_only && !net_config.loopback_only {
        let telem = sample_connection_telemetry(&conn);
        if telem.connection_type.is_relay() {
            wait_for_direct_path(&conn, DIRECT_UPGRADE_WAIT, &cancel).await
        } else {
            telem
        }
    } else {
        sample_connection_telemetry(&conn)
    };

    // Validate paths, pre-create unique parent dirs (cached!), load bitsets, and check disk space off-reactor.
    let plan = {
        let archive = archive.clone();
        let tid = tid.clone();
        let target_dir = target_dir.clone();
        let manifest_files = manifest.files.clone();
        let prep_res = tokio::task::spawn_blocking(move || -> TossResult<PreparedReceivePlan> {
            let completed_ids = archive.load_completed_file_ids(&tid)?;
            let mut sanitized_paths: HashMap<u32, PathBuf> =
                HashMap::with_capacity(manifest_files.len());
            let mut verified_dirs: HashSet<PathBuf> = HashSet::new();
            let mut remaining_bytes = 0u64;
            let mut already_bytes = 0u64;
            let mut initial_bitsets: HashMap<(String, u32), ChunkBitset> = HashMap::new();
            let mut small_files: Vec<ManifestFile> = Vec::new();
            let mut large_files: Vec<(ManifestFile, Vec<u64>, u64)> = Vec::new();

            for f in &manifest_files {
                let rel = sanitize_rel_path(&f.relative_path)?;
                let final_path =
                    ensure_safe_parent_dir_cached(&target_dir, &rel, &mut verified_dirs)?;
                sanitized_paths.insert(f.file_id, final_path.clone());

                if completed_ids.contains(&f.file_id) && final_path.exists() {
                    already_bytes = already_bytes.saturating_add(f.size);
                    continue;
                }

                if f.size > LARGE_FILE_THRESHOLD {
                    let total_chunks = chunk_count_for_size(f.size);
                    let bs = archive.load_chunk_bitset(&tid, f.file_id, total_chunks)?;
                    let missing = bs.missing_indices();
                    let done_bytes = (total_chunks - missing.len() as u64)
                        .saturating_mul(LARGE_CHUNK_SIZE as u64)
                        .min(f.size);
                    already_bytes = already_bytes.saturating_add(done_bytes);
                    remaining_bytes = remaining_bytes.saturating_add(f.size.saturating_sub(done_bytes));
                    initial_bitsets.insert((tid.clone(), f.file_id), bs);
                    large_files.push((f.clone(), missing, total_chunks));
                } else {
                    remaining_bytes = remaining_bytes.saturating_add(f.size);
                    small_files.push(f.clone());
                }
            }

            check_disk_space(&target_dir, remaining_bytes)?;

            Ok(PreparedReceivePlan {
                completed_count: completed_ids.len(),
                already_bytes,
                remaining_bytes,
                sanitized_paths,
                initial_bitsets,
                small_files,
                large_files,
            })
        })
        .await
        .map_err(|e| TossError::TaskJoin(e.to_string()))?;

        match prep_res {
            Ok(p) => p,
            Err(e) => {
                endpoint.close().await;
                return Err(e);
            }
        }
    };
    let _ = plan.remaining_bytes;

    archive.upsert_transfer(&ArchiveTransferRow {
        id: tid.clone(),
        direction: "RECEIVE".into(),
        status: "IN_PROGRESS".into(),
        ticket: raw_ticket.to_string(),
        display_name: manifest.display_name.clone(),
        is_folder: manifest.is_folder,
        created_at: now_epoch_ms(),
        total_files: manifest.total_files,
        completed_files: plan.completed_count,
        total_bytes: manifest.total_bytes,
        bytes_transferred: plan.already_bytes,
        target_dir: Some(target_dir.to_string_lossy().to_string()),
        locked: ticket.locked,
    })?;

    #[cfg(any(target_os = "android", target_os = "ios"))]
    let (cap_4m, cap_1m, cap_tiny) = (12, 12, 64);
    #[cfg(not(any(target_os = "android", target_os = "ios")))]
    let (cap_4m, cap_1m, cap_tiny) = (32, 32, 256);

    let buf_pool_4m = BufferPool::new(LARGE_CHUNK_SIZE, cap_4m);
    let buf_pool_1m = BufferPool::new(MEDIUM_READ_CHUNK, cap_1m);
    let buf_pool_tiny = BufferPool::new(TINY_READ_THRESHOLD as usize, cap_tiny);

    let (batcher, batcher_handle) = ArchiveBatcher::spawn(archive.clone(), plan.initial_bitsets);
    let bytes_done = Arc::new(AtomicU64::new(plan.already_bytes));
    let bytes_this_run = Arc::new(AtomicU64::new(0));
    let files_done = Arc::new(AtomicUsize::new(plan.completed_count));
    let sanitized_paths = Arc::new(plan.sanitized_paths);

    // Throttled 150ms telemetry + dynamic BDP receive window tuning loop.
    let telem_cancel = cancel.child_token();
    let telem_task = {
        let conn = conn.clone();
        let events = events.clone();
        let bytes_done = bytes_done.clone();
        let files_done = files_done.clone();
        let tid = tid.clone();
        let total_bytes = manifest.total_bytes;
        let total_files = manifest.total_files;
        let tc = telem_cancel.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(PROGRESS_THROTTLE_MS));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut prev_bytes = bytes_done.load(Ordering::Acquire);
            let mut prev_at = Instant::now();
            let mut last_recv_win = CONNECTION_RECEIVE_WINDOW as u64;
            loop {
                tokio::select! {
                    _ = tc.cancelled() => break,
                    _ = ticker.tick() => {
                        let cur = bytes_done.load(Ordering::Acquire);
                        let now = Instant::now();
                        let dt = now.duration_since(prev_at).as_secs_f64();
                        let speed = if dt > 0.0 {
                            cur.saturating_sub(prev_bytes) as f64 / dt
                        } else {
                            0.0
                        };
                        prev_bytes = cur;
                        prev_at = now;
                        let telem = sample_connection_telemetry(&conn);
                        tune_receive_window(&conn, telem, &mut last_recv_win);
                        events.on_progress(ProgressEvent {
                            transfer_id: tid.clone(),
                            bytes_done: cur,
                            total_bytes,
                            files_done: files_done.load(Ordering::Acquire),
                            total_files,
                            speed_bps: speed,
                            connection_type: telem.connection_type.as_str().to_string(),
                            rtt_ms: telem.rtt_ms,
                        });
                    }
                }
            }
        })
    };

    let work_cancel = cancel.child_token();
    let mut run_err: Option<TossError> = None;
    let has_small = !plan.small_files.is_empty();
    let has_large = !plan.large_files.is_empty();

    if init_telem.connection_type.is_relay() {
        // Relay: finish small files first, then large files so a single relay link isn't fragmented.
        if has_small && !work_cancel.is_cancelled() {
            if let Err(e) = run_small_files(
                conn.clone(),
                ticket.session_id,
                tid.clone(),
                plan.small_files,
                sanitized_paths.clone(),
                batcher.clone(),
                events.clone(),
                bytes_done.clone(),
                bytes_this_run.clone(),
                files_done.clone(),
                buf_pool_1m.clone(),
                buf_pool_tiny.clone(),
                small_stream_count(init_telem.connection_type),
                work_cancel.clone(),
            )
            .await
            {
                run_err = Some(e);
            }
        }
        if run_err.is_none() && has_large && !work_cancel.is_cancelled() {
            if let Err(e) = run_large_files(
                conn.clone(),
                ticket.session_id,
                tid.clone(),
                plan.large_files,
                sanitized_paths.clone(),
                batcher.clone(),
                events.clone(),
                bytes_done.clone(),
                bytes_this_run.clone(),
                files_done.clone(),
                buf_pool_4m.clone(),
                large_stream_count(init_telem.connection_type),
                work_cancel.clone(),
            )
            .await
            {
                run_err = Some(e);
            }
        }
    } else if has_small && has_large {
        // LAN / Direct: overlap small-file pipelining and large-file work-stealing ranges concurrently.
        let small_workers = small_stream_count(init_telem.connection_type);
        let large_workers = large_stream_count(init_telem.connection_type);
        let (small_res, large_res) = tokio::join!(
            run_small_files(
                conn.clone(),
                ticket.session_id,
                tid.clone(),
                plan.small_files,
                sanitized_paths.clone(),
                batcher.clone(),
                events.clone(),
                bytes_done.clone(),
                bytes_this_run.clone(),
                files_done.clone(),
                buf_pool_1m.clone(),
                buf_pool_tiny.clone(),
                small_workers,
                work_cancel.clone(),
            ),
            run_large_files(
                conn.clone(),
                ticket.session_id,
                tid.clone(),
                plan.large_files,
                sanitized_paths.clone(),
                batcher.clone(),
                events.clone(),
                bytes_done.clone(),
                bytes_this_run.clone(),
                files_done.clone(),
                buf_pool_4m.clone(),
                large_workers,
                work_cancel.clone(),
            ),
        );
        if let Err(e) = small_res {
            run_err = Some(e);
        } else if let Err(e) = large_res {
            run_err = Some(e);
        }
    } else if has_small {
        if let Err(e) = run_small_files(
            conn.clone(),
            ticket.session_id,
            tid.clone(),
            plan.small_files,
            sanitized_paths.clone(),
            batcher.clone(),
            events.clone(),
            bytes_done.clone(),
            bytes_this_run.clone(),
            files_done.clone(),
            buf_pool_1m.clone(),
            buf_pool_tiny.clone(),
            small_stream_count(init_telem.connection_type),
            work_cancel.clone(),
        )
        .await
        {
            run_err = Some(e);
        }
    } else if has_large {
        if let Err(e) = run_large_files(
            conn.clone(),
            ticket.session_id,
            tid.clone(),
            plan.large_files,
            sanitized_paths.clone(),
            batcher.clone(),
            events.clone(),
            bytes_done.clone(),
            bytes_this_run.clone(),
            files_done.clone(),
            buf_pool_4m.clone(),
            large_stream_count(init_telem.connection_type),
            work_cancel.clone(),
        )
        .await
        {
            run_err = Some(e);
        }
    }

    telem_cancel.cancel();
    let _ = telem_task.await;

    // Sample live telemetry BEFORE closing the endpoint.
    let final_telem = sample_connection_telemetry(&conn);

    // Strictly flush batched SQLite writes before returning (even on cancel/error!).
    let _ = batcher.flush().await;
    drop(batcher);
    let _ = batcher_handle.await;

    let final_bytes = bytes_done.load(Ordering::Acquire);
    let final_files = files_done.load(Ordering::Acquire);
    let status = if run_err.is_none() && !cancel.is_cancelled() {
        "COMPLETED"
    } else {
        "PAUSED"
    };
    let _ = archive.update_transfer_status(&tid, status, final_files, final_bytes);

    endpoint.close().await;

    if let Some(err) = run_err {
        return Err(err);
    }
    if cancel.is_cancelled() {
        return Err(TossError::Canceled);
    }

    // Emit final 100% progress event.
    events.on_progress(ProgressEvent {
        transfer_id: tid.clone(),
        bytes_done: final_bytes,
        total_bytes: manifest.total_bytes,
        files_done: final_files,
        total_files: manifest.total_files,
        speed_bps: 0.0,
        connection_type: final_telem.connection_type.as_str().to_string(),
        rtt_ms: final_telem.rtt_ms,
    });

    Ok(ReceiveResult {
        transfer_id: tid,
        manifest,
        target_dir,
        bytes_received_this_run: bytes_this_run.load(Ordering::Acquire),
        files_completed: final_files,
    })
}

#[allow(clippy::too_many_arguments)]
async fn run_small_files(
    conn: Connection,
    session_id: [u8; 16],
    transfer_id: String,
    small_files: Vec<ManifestFile>,
    paths: Arc<HashMap<u32, PathBuf>>,
    batcher: ArchiveBatcher,
    events: Arc<dyn TransferEvents>,
    bytes_done: Arc<AtomicU64>,
    bytes_this_run: Arc<AtomicU64>,
    files_done: Arc<AtomicUsize>,
    buf_pool_1m: BufferPool,
    buf_pool_tiny: BufferPool,
    max_workers: usize,
    cancel: CancellationToken,
) -> TossResult<()> {
    let worker_count = max_workers.max(1).min(small_files.len());
    let mut buckets: Vec<Vec<ManifestFile>> = (0..worker_count).map(|_| Vec::new()).collect();
    for (idx, f) in small_files.into_iter().enumerate() {
        buckets[idx % worker_count].push(f);
    }

    let mut handles = Vec::with_capacity(buckets.len());
    for bucket in buckets {
        if bucket.is_empty() {
            continue;
        }
        let conn = conn.clone();
        let tid = transfer_id.clone();
        let paths = paths.clone();
        let batcher = batcher.clone();
        let events = events.clone();
        let bytes_done = bytes_done.clone();
        let bytes_this_run = bytes_this_run.clone();
        let files_done = files_done.clone();
        let pool_1m = buf_pool_1m.clone();
        let pool_tiny = buf_pool_tiny.clone();
        let cancel = cancel.clone();
        handles.push(tokio::spawn(async move {
            receive_small_bucket(
                conn,
                session_id,
                tid,
                bucket,
                paths,
                batcher,
                events,
                bytes_done,
                bytes_this_run,
                files_done,
                pool_1m,
                pool_tiny,
                cancel,
            )
            .await
        }));
    }

    let mut first_err: Option<TossError> = None;
    for h in handles {
        match h.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                if first_err.is_none() {
                    first_err = Some(e);
                    cancel.cancel();
                }
            }
            Err(e) => {
                if first_err.is_none() {
                    first_err = Some(TossError::TaskJoin(e.to_string()));
                    cancel.cancel();
                }
            }
        }
    }
    match first_err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_large_files(
    conn: Connection,
    session_id: [u8; 16],
    transfer_id: String,
    large_files: Vec<(ManifestFile, Vec<u64>, u64)>,
    paths: Arc<HashMap<u32, PathBuf>>,
    batcher: ArchiveBatcher,
    events: Arc<dyn TransferEvents>,
    bytes_done: Arc<AtomicU64>,
    bytes_this_run: Arc<AtomicU64>,
    files_done: Arc<AtomicUsize>,
    buf_pool_4m: BufferPool,
    max_workers: usize,
    cancel: CancellationToken,
) -> TossResult<()> {
    // Pre-allocate .part files and finalize any files that already have 0 missing chunks.
    let prep = {
        let paths = paths.clone();
        tokio::task::spawn_blocking(
            move || -> TossResult<(Vec<(Arc<LargeFileState>, Vec<u64>)>, Vec<Arc<LargeFileState>>)> {
                let mut active = Vec::new();
                let mut ready_now = Vec::new();
                for (file_meta, missing_chunks, total_chunks) in large_files {
                    let Some(final_path) = paths.get(&file_meta.file_id).cloned() else {
                        continue;
                    };
                    let part_path = part_path_for(&final_path);
                    let f = OpenOptions::new()
                        .create(true)
                        .read(true)
                        .write(true)
                        .truncate(false)
                        .open(&part_path)?;
                    if f.metadata()?.len() != file_meta.size {
                        f.set_len(file_meta.size)?;
                    }
                    let state = Arc::new(LargeFileState {
                        file_meta,
                        total_chunks,
                        part_path,
                        final_path,
                        part_file: RwLock::new(Some(f)),
                        remaining_chunks: AtomicUsize::new(missing_chunks.len()),
                    });
                    if missing_chunks.is_empty() {
                        ready_now.push(state);
                    } else {
                        active.push((state, missing_chunks));
                    }
                }
                Ok((active, ready_now))
            },
        )
        .await
        .map_err(|e| TossError::TaskJoin(e.to_string()))??
    };

    for st in prep.1 {
        finalize_large_file(&st, &transfer_id, &batcher, &events, &files_done)?;
    }
    if prep.0.is_empty() {
        return Ok(());
    }

    let total_missing: u64 = prep.0.iter().map(|(_, m)| m.len() as u64).sum();
    let workers = max_workers.max(1).min(total_missing.max(1) as usize);
    let seg_len: u64 = if workers <= 1 {
        u64::MAX
    } else {
        total_missing
            .div_ceil((workers as u64) * 2)
            .clamp(4, 16)
    };

    let mut tasks = VecDeque::new();
    for (state, missing) in prep.0 {
        for (start, end) in coalesce_contiguous_ranges(&missing) {
            let mut cur = start;
            while cur < end {
                let next_end = cur.saturating_add(seg_len).min(end);
                tasks.push_back(LargeRangeTask {
                    file: state.clone(),
                    start_chunk: cur,
                    end_chunk: next_end,
                });
                cur = next_end;
            }
        }
    }

    let actual_workers = workers.min(tasks.len());
    let queue = Arc::new(Mutex::new(tasks));
    let mut handles = Vec::with_capacity(actual_workers);

    for _ in 0..actual_workers {
        let conn = conn.clone();
        let tid = transfer_id.clone();
        let q = queue.clone();
        let batcher = batcher.clone();
        let events = events.clone();
        let bytes_done = bytes_done.clone();
        let bytes_this_run = bytes_this_run.clone();
        let files_done = files_done.clone();
        let pool = buf_pool_4m.clone();
        let cancel = cancel.clone();

        handles.push(tokio::spawn(async move {
            loop {
                if cancel.is_cancelled() {
                    return Err(TossError::Canceled);
                }
                let next = match q.lock() {
                    Ok(mut g) => g.pop_front(),
                    Err(p) => p.into_inner().pop_front(),
                };
                let Some(range_task) = next else {
                    break;
                };
                if let Err(e) = receive_large_range(
                    &conn,
                    session_id,
                    &tid,
                    range_task,
                    &batcher,
                    &events,
                    &bytes_done,
                    &bytes_this_run,
                    &files_done,
                    &pool,
                    &cancel,
                )
                .await
                {
                    cancel.cancel();
                    return Err(e);
                }
            }
            Ok(())
        }));
    }

    let mut first_err: Option<TossError> = None;
    for h in handles {
        match h.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                if first_err.is_none() {
                    first_err = Some(e);
                    cancel.cancel();
                }
            }
            Err(e) => {
                if first_err.is_none() {
                    first_err = Some(TossError::TaskJoin(e.to_string()));
                    cancel.cancel();
                }
            }
        }
    }
    match first_err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

fn finalize_large_file(
    st: &LargeFileState,
    transfer_id: &str,
    batcher: &ArchiveBatcher,
    events: &Arc<dyn TransferEvents>,
    files_done: &AtomicUsize,
) -> TossResult<()> {
    let maybe_file = match st.part_file.write() {
        Ok(mut g) => g.take(),
        Err(p) => p.into_inner().take(),
    };
    if let Some(file) = maybe_file {
        let _ = file.sync_data();
        drop(file);
    }
    atomic_replace(&st.part_path, &st.final_path)?;
    batcher.clear_bitset(transfer_id.to_string(), st.file_meta.file_id);
    batcher.complete_item(ItemCompletion {
        transfer_id: transfer_id.to_string(),
        file_id: st.file_meta.file_id,
        relative_path: st.file_meta.relative_path.clone(),
        file_size: st.file_meta.size,
        blake3_hex: String::new(),
    });
    files_done.fetch_add(1, Ordering::Relaxed);
    events.on_file_ready(FileReadyEvent {
        transfer_id: transfer_id.to_string(),
        file_id: st.file_meta.file_id,
        relative_path: st.file_meta.relative_path.clone(),
        full_path: st.final_path.to_string_lossy().to_string(),
        size: st.file_meta.size,
    });
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn receive_large_range(
    conn: &Connection,
    session_id: [u8; 16],
    transfer_id: &str,
    task: LargeRangeTask,
    batcher: &ArchiveBatcher,
    events: &Arc<dyn TransferEvents>,
    bytes_done: &Arc<AtomicU64>,
    bytes_this_run: &Arc<AtomicU64>,
    files_done: &Arc<AtomicUsize>,
    pool: &BufferPool,
    cancel: &CancellationToken,
) -> TossResult<()> {
    let file_id = task.file.file_meta.file_id;
    let file_size = task.file.file_meta.size;

    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;
    write_postcard_frame(
        &mut send,
        &StreamHello::LargeRange {
            session_id,
            file_id,
            start_chunk: task.start_chunk,
            end_chunk: task.end_chunk,
        },
    )
    .await?;
    let _ = send.finish();

    // Pipeline BLAKE3 verification + seek_write/write_at off the async network loop.
    let (tx, mut rx) =
        tokio::sync::mpsc::channel::<(u64, PooledBuf, usize, [u8; 32])>(LARGE_WRITER_DEPTH);
    let writer_file = task.file.clone();
    let writer_tid = transfer_id.to_string();
    let writer_batcher = batcher.clone();
    let writer_events = events.clone();
    let writer_bytes_done = bytes_done.clone();
    let writer_bytes_run = bytes_this_run.clone();
    let writer_files_done = files_done.clone();
    let writer_cancel = cancel.clone();

    let writer = tokio::task::spawn_blocking(move || -> TossResult<()> {
        while let Some((chunk_idx, buf, len, expected_hash)) = rx.blocking_recv() {
            if writer_cancel.is_cancelled() {
                return Err(TossError::Canceled);
            }
            let actual_hash = *blake3::hash(&buf[..len]).as_bytes();
            if actual_hash != expected_hash {
                return Err(TossError::ChunkCorrupted {
                    file_id,
                    chunk_index: chunk_idx,
                });
            }
            let offset = chunk_idx.saturating_mul(LARGE_CHUNK_SIZE as u64);
            {
                let guard = match writer_file.part_file.read() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                let f = guard
                    .as_ref()
                    .ok_or_else(|| TossError::Engine("part file closed early".into()))?;
                write_exact_at(f, offset, &buf[..len])?;
            }
            drop(buf);

            writer_batcher.mark_chunk(ChunkBitsetUpdate {
                transfer_id: writer_tid.clone(),
                file_id,
                total_chunks: writer_file.total_chunks,
                chunk_index: chunk_idx,
            });
            writer_bytes_done.fetch_add(len as u64, Ordering::Relaxed);
            writer_bytes_run.fetch_add(len as u64, Ordering::Relaxed);

            if writer_file.remaining_chunks.fetch_sub(1, Ordering::AcqRel) == 1 {
                finalize_large_file(
                    &writer_file,
                    &writer_tid,
                    &writer_batcher,
                    &writer_events,
                    &writer_files_done,
                )?;
            }
        }
        Ok(())
    });

    let mut read_err: Option<TossError> = None;
    for chunk_idx in task.start_chunk..task.end_chunk {
        if cancel.is_cancelled() {
            read_err = Some(TossError::Canceled);
            break;
        }
        let expected_len = match chunk_len_for_index(file_size, chunk_idx) {
            Some(l) => l,
            None => {
                read_err = Some(TossError::ChunkCorrupted {
                    file_id,
                    chunk_index: chunk_idx,
                });
                break;
            }
        };

        let mut hdr = [0u8; 16];
        if let Err(e) = recv.read_exact(&mut hdr).await {
            read_err = Some(TossError::ConnectionFailed(e.to_string()));
            break;
        }
        let r_fid = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]);
        let r_idx = u64::from_le_bytes([
            hdr[4], hdr[5], hdr[6], hdr[7], hdr[8], hdr[9], hdr[10], hdr[11],
        ]);
        let r_len = u32::from_le_bytes([hdr[12], hdr[13], hdr[14], hdr[15]]) as usize;
        if r_fid != file_id || r_idx != chunk_idx || r_len != expected_len {
            read_err = Some(TossError::ChunkCorrupted {
                file_id,
                chunk_index: chunk_idx,
            });
            break;
        }

        let mut buf = pool.acquire_len(r_len);
        if let Err(e) = recv.read_exact(&mut buf[..r_len]).await {
            read_err = Some(TossError::ConnectionFailed(e.to_string()));
            break;
        }
        let mut expected_hash = [0u8; 32];
        if let Err(e) = recv.read_exact(&mut expected_hash).await {
            read_err = Some(TossError::ConnectionFailed(e.to_string()));
            break;
        }

        if tx.send((chunk_idx, buf, r_len, expected_hash)).await.is_err() {
            break;
        }
    }

    drop(tx);
    let writer_res = writer
        .await
        .map_err(|e| TossError::TaskJoin(e.to_string()))?;
    if let Some(err) = read_err {
        return Err(err);
    }
    writer_res
}

#[allow(clippy::too_many_arguments)]
async fn receive_small_bucket(
    conn: Connection,
    session_id: [u8; 16],
    transfer_id: String,
    bucket: Vec<ManifestFile>,
    paths: Arc<HashMap<u32, PathBuf>>,
    batcher: ArchiveBatcher,
    events: Arc<dyn TransferEvents>,
    bytes_done: Arc<AtomicU64>,
    bytes_this_run: Arc<AtomicU64>,
    files_done: Arc<AtomicUsize>,
    pool_1m: BufferPool,
    pool_tiny: BufferPool,
    cancel: CancellationToken,
) -> TossResult<()> {
    let file_ids: Vec<u32> = bucket.iter().map(|f| f.file_id).collect();
    let by_id: HashMap<u32, ManifestFile> = bucket.into_iter().map(|f| (f.file_id, f)).collect();

    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;
    write_postcard_frame(
        &mut send,
        &StreamHello::SmallBatch {
            session_id,
            file_ids: file_ids.clone(),
        },
    )
    .await?;
    let _ = send.finish();

    // Dedicated blocking writer overlaps BLAKE3 + file create/write/flush/rename with QUIC reads.
    let (tx, mut rx) = tokio::sync::mpsc::channel::<SmallWriteCmd>(SMALL_WRITER_DEPTH);
    let w_tid = transfer_id.clone();
    let w_batcher = batcher.clone();
    let w_events = events.clone();
    let w_bytes_done = bytes_done.clone();
    let w_bytes_run = bytes_this_run.clone();
    let w_files_done = files_done.clone();
    let w_cancel = cancel.clone();

    let writer = tokio::task::spawn_blocking(move || -> TossResult<()> {
        let mut active_medium: Option<(
            ManifestFile,
            PathBuf,
            PathBuf,
            BufWriter<File>,
            blake3::Hasher,
        )> = None;

        while let Some(cmd) = rx.blocking_recv() {
            if w_cancel.is_cancelled() {
                if let Some((_, pp, _, writer, _)) = active_medium.take() {
                    drop(writer);
                    let _ = std::fs::remove_file(&pp);
                }
                return Err(TossError::Canceled);
            }
            match cmd {
                SmallWriteCmd::TinyBatch(items) => {
                    for item in items {
                        let data_slice = item
                            .data
                            .as_deref()
                            .map(|b| &b[..item.len])
                            .unwrap_or(&[]);
                        let actual = blake3::hash(data_slice);
                        if actual.as_bytes() != &item.expected_hash {
                            drop(item.data);
                            return Err(TossError::FileCorrupted {
                                file_id: item.meta.file_id,
                            });
                        }
                        {
                            let mut f = OpenOptions::new()
                                .create(true)
                                .write(true)
                                .truncate(true)
                                .open(&item.part_path)?;
                            if !data_slice.is_empty() {
                                f.write_all(data_slice)?;
                            }
                        }
                        drop(item.data);
                        atomic_replace(&item.part_path, &item.final_path)?;

                        w_batcher.complete_item(ItemCompletion {
                            transfer_id: w_tid.clone(),
                            file_id: item.meta.file_id,
                            relative_path: item.meta.relative_path.clone(),
                            file_size: item.meta.size,
                            blake3_hex: actual.to_hex().to_string(),
                        });
                        w_bytes_done.fetch_add(item.meta.size, Ordering::Relaxed);
                        w_bytes_run.fetch_add(item.meta.size, Ordering::Relaxed);
                        w_files_done.fetch_add(1, Ordering::Relaxed);
                        w_events.on_file_ready(FileReadyEvent {
                            transfer_id: w_tid.clone(),
                            file_id: item.meta.file_id,
                            relative_path: item.meta.relative_path,
                            full_path: item.final_path.to_string_lossy().to_string(),
                            size: item.meta.size,
                        });
                    }
                }
                SmallWriteCmd::BeginMedium {
                    meta,
                    part_path,
                    final_path,
                    size,
                } => {
                    let buf_cap = (size as usize).clamp(4096, SMALL_BUF_WRITER_SIZE);
                    let f = OpenOptions::new()
                        .create(true)
                        .write(true)
                        .truncate(true)
                        .open(&part_path)?;
                    let bw = BufWriter::with_capacity(buf_cap, f);
                    active_medium = Some((meta, part_path, final_path, bw, blake3::Hasher::new()));
                }
                SmallWriteCmd::MediumChunk(buf, len) => {
                    if let Some((_, _, _, ref mut bw, ref mut hasher)) = active_medium {
                        hasher.update(&buf[..len]);
                        bw.write_all(&buf[..len])?;
                        w_bytes_done.fetch_add(len as u64, Ordering::Relaxed);
                        w_bytes_run.fetch_add(len as u64, Ordering::Relaxed);
                    }
                    drop(buf);
                }
                SmallWriteCmd::EndMedium { expected_hash } => {
                    if let Some((meta, part_path, final_path, mut bw, hasher)) = active_medium.take()
                    {
                        let actual = hasher.finalize();
                        bw.flush()?;
                        drop(bw);
                        if actual.as_bytes() != &expected_hash {
                            let _ = std::fs::remove_file(&part_path);
                            return Err(TossError::FileCorrupted {
                                file_id: meta.file_id,
                            });
                        }
                        atomic_replace(&part_path, &final_path)?;
                        w_batcher.complete_item(ItemCompletion {
                            transfer_id: w_tid.clone(),
                            file_id: meta.file_id,
                            relative_path: meta.relative_path.clone(),
                            file_size: meta.size,
                            blake3_hex: actual.to_hex().to_string(),
                        });
                        w_files_done.fetch_add(1, Ordering::Relaxed);
                        w_events.on_file_ready(FileReadyEvent {
                            transfer_id: w_tid.clone(),
                            file_id: meta.file_id,
                            relative_path: meta.relative_path,
                            full_path: final_path.to_string_lossy().to_string(),
                            size: meta.size,
                        });
                    }
                }
            }
        }
        if let Some((_, pp, _, bw, _)) = active_medium.take() {
            drop(bw);
            let _ = std::fs::remove_file(&pp);
        }
        Ok(())
    });

    let mut tiny_batch: Vec<TinyWriteItem> = Vec::with_capacity(TINY_WRITER_BATCH);
    let mut read_err: Option<TossError> = None;

    for expected_id in file_ids {
        if cancel.is_cancelled() {
            read_err = Some(TossError::Canceled);
            break;
        }
        let Some(meta) = by_id.get(&expected_id) else {
            read_err = Some(TossError::ProtocolMismatch("missing bucket item".into()));
            break;
        };
        let Some(final_path) = paths.get(&expected_id) else {
            read_err = Some(TossError::ProtocolMismatch("missing target path".into()));
            break;
        };
        let part_path = part_path_for(final_path);

        let mut hdr = [0u8; 12];
        if let Err(e) = recv.read_exact(&mut hdr).await {
            read_err = Some(TossError::ConnectionFailed(e.to_string()));
            break;
        }
        let r_id = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]);
        let r_size = u64::from_le_bytes([
            hdr[4], hdr[5], hdr[6], hdr[7], hdr[8], hdr[9], hdr[10], hdr[11],
        ]);
        if r_id != expected_id || r_size != meta.size {
            read_err = Some(TossError::ProtocolMismatch(format!(
                "small stream mismatch got id={r_id} size={r_size}, expected id={expected_id} size={}",
                meta.size
            )));
            break;
        }

        if r_size <= TINY_READ_THRESHOLD {
            let len = r_size as usize;
            let data = if len > 0 {
                let mut buf = pool_tiny.acquire_len(len);
                if let Err(e) = recv.read_exact(&mut buf[..len]).await {
                    read_err = Some(TossError::ConnectionFailed(e.to_string()));
                    break;
                }
                Some(buf)
            } else {
                None
            };
            let mut expected_hash = [0u8; 32];
            if let Err(e) = recv.read_exact(&mut expected_hash).await {
                read_err = Some(TossError::ConnectionFailed(e.to_string()));
                break;
            }
            tiny_batch.push(TinyWriteItem {
                meta: meta.clone(),
                part_path,
                final_path: final_path.clone(),
                data,
                len,
                expected_hash,
            });
            if tiny_batch.len() >= TINY_WRITER_BATCH {
                let to_send = std::mem::replace(&mut tiny_batch, Vec::with_capacity(TINY_WRITER_BATCH));
                if tx.send(SmallWriteCmd::TinyBatch(to_send)).await.is_err() {
                    break;
                }
            }
        } else {
            if !tiny_batch.is_empty() {
                let to_send = std::mem::replace(&mut tiny_batch, Vec::with_capacity(TINY_WRITER_BATCH));
                if tx.send(SmallWriteCmd::TinyBatch(to_send)).await.is_err() {
                    break;
                }
            }
            if tx
                .send(SmallWriteCmd::BeginMedium {
                    meta: meta.clone(),
                    part_path,
                    final_path: final_path.clone(),
                    size: r_size,
                })
                .await
                .is_err()
            {
                break;
            }
            let mut remaining = r_size;
            while remaining > 0 {
                if cancel.is_cancelled() {
                    read_err = Some(TossError::Canceled);
                    break;
                }
                let want = remaining.min(MEDIUM_READ_CHUNK as u64) as usize;
                let mut buf = pool_1m.acquire_len(want);
                if let Err(e) = recv.read_exact(&mut buf[..want]).await {
                    read_err = Some(TossError::ConnectionFailed(e.to_string()));
                    break;
                }
                remaining -= want as u64;
                if tx.send(SmallWriteCmd::MediumChunk(buf, want)).await.is_err() {
                    break;
                }
            }
            if read_err.is_some() {
                break;
            }
            let mut expected_hash = [0u8; 32];
            if let Err(e) = recv.read_exact(&mut expected_hash).await {
                read_err = Some(TossError::ConnectionFailed(e.to_string()));
                break;
            }
            if tx
                .send(SmallWriteCmd::EndMedium { expected_hash })
                .await
                .is_err()
            {
                break;
            }
        }
    }

    if read_err.is_none() && !tiny_batch.is_empty() {
        let _ = tx.send(SmallWriteCmd::TinyBatch(tiny_batch)).await;
    }
    drop(tx);

    let writer_res = writer
        .await
        .map_err(|e| TossError::TaskJoin(e.to_string()))?;
    if let Some(err) = read_err {
        return Err(err);
    }
    writer_res
}
