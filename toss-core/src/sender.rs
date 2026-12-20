use std::{
    collections::HashMap,
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use iroh::{
    endpoint::{Connection, RecvStream, SendStream},
    Endpoint,
};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    buf_pool::{BufferPool, PooledBuf},
    error::{TossError, TossResult},
    net::{
        bind_endpoint, sample_connection_telemetry, wait_endpoint_ready, NetConfig,
        ENDPOINT_READY_TIMEOUT,
    },
    protocol::{
        chunk_count_for_size, chunk_len_for_index, compute_auth_mac, ct_eq_32, derive_password_key,
        is_meta_reparse_or_symlink, random_nonce_32, random_session_id, read_postcard_frame,
        sanitize_rel_path, write_postcard_frame, AuthResult, ClientAuth, Manifest, ManifestFile,
        ServerChallenge, StreamHello, COALESCE_BUF_SIZE, LARGE_CHUNK_SIZE, MEDIUM_READ_CHUNK,
        PROGRESS_THROTTLE_MS, PROTOCOL_VERSION, TINY_READ_THRESHOLD,
    },
    ticket::TossTicket,
};

#[cfg(any(target_os = "android", target_os = "ios"))]
const TINY_READ_WINDOW: usize = 16;
#[cfg(not(any(target_os = "android", target_os = "ios")))]
const TINY_READ_WINDOW: usize = 64;

#[cfg(any(target_os = "android", target_os = "ios"))]
const LARGE_READ_AHEAD: usize = 2;
#[cfg(not(any(target_os = "android", target_os = "ios")))]
const LARGE_READ_AHEAD: usize = 3;

#[cfg(any(target_os = "android", target_os = "ios"))]
const MEDIUM_READ_AHEAD: usize = 2;
#[cfg(not(any(target_os = "android", target_os = "ios")))]
const MEDIUM_READ_AHEAD: usize = 4;

/// Real-time progress snapshot emitted at most once every 150ms.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProgressEvent {
    pub transfer_id: String,
    pub bytes_done: u64,
    pub total_bytes: u64,
    pub files_done: usize,
    pub total_files: usize,
    pub speed_bps: f64,
    pub connection_type: String,
    pub rtt_ms: Option<u64>,
}

/// Emitted immediately after a received file is verified, flushed, handle-dropped, and renamed.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileReadyEvent {
    pub transfer_id: String,
    pub file_id: u32,
    pub relative_path: String,
    pub full_path: String,
    pub size: u64,
}

/// Callback sink implemented by Desktop (Tauri events) and Mobile (Tauri + ForegroundService).
pub trait TransferEvents: Send + Sync + 'static {
    fn on_progress(&self, _event: ProgressEvent) {}
    fn on_file_ready(&self, _event: FileReadyEvent) {}
}

/// No-op event sink useful for tests or headless CLI usage.
#[derive(Debug, Default)]
pub struct NoopEvents;
impl TransferEvents for NoopEvents {}

#[derive(Debug, Clone)]
pub struct SendEntry {
    pub file_id: u32,
    pub relative_path: String,
    pub size: u64,
    pub abs_path: PathBuf,
}

/// Active running send session handle.
pub struct ActiveSender {
    pub transfer_id: String,
    pub ticket: String,
    pub manifest: Manifest,
    pub endpoint: Endpoint,
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl ActiveSender {
    pub fn cancel(&self) {
        self.cancel.cancel();
    }

    pub async fn wait(self) {
        self.cancel.cancel();
        let _ = self.task.await;
        self.endpoint.close().await;
    }

    pub async fn shutdown(self) {
        self.cancel.cancel();
        self.endpoint.close().await;
        let _ = self.task.await;
    }
}

struct SenderState {
    transfer_id: String,
    session_id: [u8; 16],
    password_key: Option<Zeroizing<[u8; 32]>>,
    manifest: Manifest,
    entries_by_id: HashMap<u32, SendEntry>,
    bytes_sent: AtomicU64,
    files_sent: AtomicUsize,
    buf_pool_4m: BufferPool,
    buf_pool_1m: BufferPool,
    buf_pool_tiny: BufferPool,
    events: Arc<dyn TransferEvents>,
    cancel: CancellationToken,
}

fn walk_dir_fast(
    root_abs: &Path,
    rel_prefix: &Path,
    out: &mut Vec<(String, u64, PathBuf)>,
) -> TossResult<()> {
    let rd = std::fs::read_dir(root_abs)?;
    for entry_res in rd {
        let entry = entry_res?;
        let path = entry.path();
        let meta = match std::fs::symlink_metadata(&path) {
            Ok(m) => m,
            Err(_) => continue,
        };
        if is_meta_reparse_or_symlink(&meta) {
            continue;
        }
        let name = entry.file_name();
        let rel = rel_prefix.join(name);
        if meta.is_dir() {
            walk_dir_fast(&path, &rel, out)?;
        } else if meta.is_file() {
            let rel_str = rel.to_string_lossy().replace('\\', "/");
            // Validate every walked path so unsafe filenames never enter a manifest.
            let _ = sanitize_rel_path(&rel_str)?;
            out.push((rel_str, meta.len(), path));
        }
    }
    Ok(())
}

/// Walks selected paths immediately (NO copy into internal store, NO pre-hashing),
/// sorts ascending by file size (small files finish first!), and assigns compact `file_id: u32`.
pub fn build_manifest_fast(paths: &[PathBuf]) -> TossResult<(Manifest, Vec<SendEntry>)> {
    if paths.is_empty() {
        return Err(TossError::NoFiles);
    }

    let mut raw_files: Vec<(String, u64, PathBuf)> = Vec::new();
    let mut is_folder = false;
    let mut display_name = String::new();

    for (idx, p) in paths.iter().enumerate() {
        let meta = std::fs::symlink_metadata(p)
            .map_err(|_| TossError::FileNotFound(p.to_string_lossy().to_string()))?;
        if is_meta_reparse_or_symlink(&meta) {
            return Err(TossError::UnsafePath(p.to_string_lossy().to_string()));
        }
        let file_name = p
            .file_name()
            .map(|s| s.to_string_lossy().to_string())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| TossError::UnsafePath(p.to_string_lossy().to_string()))?;

        if idx == 0 {
            display_name = file_name.clone();
        }
        if meta.is_dir() {
            is_folder = true;
            walk_dir_fast(p, Path::new(&file_name), &mut raw_files)?;
        } else if meta.is_file() {
            let _ = sanitize_rel_path(&file_name)?;
            raw_files.push((file_name, meta.len(), p.clone()));
        }
    }

    if raw_files.is_empty() {
        return Err(TossError::NoFiles);
    }
    if paths.len() > 1 {
        is_folder = true;
    }

    // Sort ascending by size so small files finish first in the pipelined engine.
    raw_files.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));

    let mut total_bytes = 0u64;
    let mut entries = Vec::with_capacity(raw_files.len());
    let mut manifest_files = Vec::with_capacity(raw_files.len());

    for (i, (rel, size, abs_path)) in raw_files.into_iter().enumerate() {
        let file_id = u32::try_from(i)
            .map_err(|_| TossError::Engine("too many files (exceeds u32::MAX)".into()))?;
        total_bytes = total_bytes.saturating_add(size);
        manifest_files.push(ManifestFile {
            file_id,
            relative_path: rel.clone(),
            size,
        });
        entries.push(SendEntry {
            file_id,
            relative_path: rel,
            size,
            abs_path,
        });
    }

    let manifest = Manifest {
        display_name,
        is_folder,
        total_files: manifest_files.len(),
        total_bytes,
        files: manifest_files,
    };
    Ok((manifest, entries))
}

/// Starts a zero-wait Toss v2 Turbo send session (< 500ms even for 30,000+ files).
pub async fn start_send(
    paths: Vec<PathBuf>,
    password: Option<String>,
    net_config: NetConfig,
    events: Arc<dyn TransferEvents>,
) -> TossResult<ActiveSender> {
    let manifest_paths = paths.clone();
    let (manifest, entries) =
        tokio::task::spawn_blocking(move || build_manifest_fast(&manifest_paths))
            .await
            .map_err(|e| TossError::TaskJoin(e.to_string()))??;

    let session_id = random_session_id()?;
    let password_key = password
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(derive_password_key);
    let locked = password_key.is_some();

    let endpoint = bind_endpoint(&net_config, true).await?;
    wait_endpoint_ready(&endpoint, &net_config, ENDPOINT_READY_TIMEOUT).await;

    let addr = endpoint.addr();
    let ticket_obj = TossTicket::new(addr, session_id, locked);
    let ticket = ticket_obj.encode()?;

    let mut entries_by_id = HashMap::with_capacity(entries.len());
    for entry in entries {
        entries_by_id.insert(entry.file_id, entry);
    }

    #[cfg(any(target_os = "android", target_os = "ios"))]
    let (cap_4m, cap_1m, cap_tiny) = (8, 8, 32);
    #[cfg(not(any(target_os = "android", target_os = "ios")))]
    let (cap_4m, cap_1m, cap_tiny) = (24, 24, 128);

    let transfer_id = Uuid::new_v4().to_string();
    let cancel = CancellationToken::new();
    let state = Arc::new(SenderState {
        transfer_id: transfer_id.clone(),
        session_id,
        password_key,
        manifest: manifest.clone(),
        entries_by_id,
        bytes_sent: AtomicU64::new(0),
        files_sent: AtomicUsize::new(0),
        buf_pool_4m: BufferPool::new(LARGE_CHUNK_SIZE, cap_4m),
        buf_pool_1m: BufferPool::new(MEDIUM_READ_CHUNK, cap_1m),
        buf_pool_tiny: BufferPool::new(TINY_READ_THRESHOLD as usize, cap_tiny),
        events,
        cancel: cancel.clone(),
    });

    let ep_clone = endpoint.clone();
    let task = tokio::spawn(async move {
        accept_loop(ep_clone, state).await;
    });

    Ok(ActiveSender {
        transfer_id,
        ticket,
        manifest,
        endpoint,
        cancel,
        task,
    })
}

async fn accept_loop(endpoint: Endpoint, state: Arc<SenderState>) {
    loop {
        tokio::select! {
            _ = state.cancel.cancelled() => break,
            incoming = endpoint.accept() => {
                let Some(incoming) = incoming else {
                    break;
                };
                let st = state.clone();
                tokio::spawn(async move {
                    let conn = match incoming.await {
                        Ok(c) => c,
                        Err(e) => {
                            tracing::debug!("incoming accept error: {e}");
                            return;
                        }
                    };
                    if let Err(e) = handle_connection(conn, st).await {
                        tracing::debug!("sender connection ended: {e}");
                    }
                });
            }
        }
    }
}

async fn handle_connection(conn: Connection, state: Arc<SenderState>) -> TossResult<()> {
    let telem_cancel = state.cancel.child_token();
    let telem_cancel_worker = telem_cancel.clone();
    let telem_state = state.clone();
    let telem_conn = conn.clone();
    let telem_task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(PROGRESS_THROTTLE_MS));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_bytes = telem_state.bytes_sent.load(Ordering::Acquire);
        let mut last_at = Instant::now();
        loop {
            tokio::select! {
                _ = telem_cancel_worker.cancelled() => break,
                _ = ticker.tick() => {
                    let now_bytes = telem_state.bytes_sent.load(Ordering::Acquire);
                    let now = Instant::now();
                    let dt = now.duration_since(last_at).as_secs_f64();
                    let speed = if dt > 0.0 {
                        now_bytes.saturating_sub(last_bytes) as f64 / dt
                    } else {
                        0.0
                    };
                    last_bytes = now_bytes;
                    last_at = now;
                    let telem = sample_connection_telemetry(&telem_conn);
                    telem_state.events.on_progress(ProgressEvent {
                        transfer_id: telem_state.transfer_id.clone(),
                        bytes_done: now_bytes,
                        total_bytes: telem_state.manifest.total_bytes,
                        files_done: telem_state.files_sent.load(Ordering::Acquire),
                        total_files: telem_state.manifest.total_files,
                        speed_bps: speed,
                        connection_type: telem.connection_type.as_str().to_string(),
                        rtt_ms: telem.rtt_ms,
                    });
                }
            }
        }
    });

    // Track whether this connection completed password auth (when locked).
    let auth_ok = Arc::new(std::sync::atomic::AtomicBool::new(
        state.password_key.is_none(),
    ));

    loop {
        tokio::select! {
            _ = state.cancel.cancelled() => break,
            bi = conn.accept_bi() => {
                let (send, recv) = match bi {
                    Ok(pair) => pair,
                    Err(_) => break,
                };
                let st = state.clone();
                let auth_flag = auth_ok.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_stream(send, recv, st, auth_flag).await {
                        tracing::debug!("sender stream error: {e}");
                    }
                });
            }
        }
    }

    telem_cancel.cancel();
    let _ = telem_task.await;
    Ok(())
}

async fn write_large_chunk_frame(
    send: &mut SendStream,
    file_id: u32,
    chunk_index: u64,
    data: &[u8],
    hash: &[u8; 32],
) -> TossResult<()> {
    // Framed payload: [file_id:4B][chunk_index:8B][len:4B][raw bytes][blake3:32B]
    let mut header = [0u8; 16];
    header[0..4].copy_from_slice(&file_id.to_le_bytes());
    header[4..12].copy_from_slice(&chunk_index.to_le_bytes());
    header[12..16].copy_from_slice(&(data.len() as u32).to_le_bytes());
    send.write_all(&header)
        .await
        .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;
    send.write_all(data)
        .await
        .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;
    send.write_all(hash)
        .await
        .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;
    Ok(())
}

struct TinyReadResult {
    file_id: u32,
    size: u64,
    buf: Option<PooledBuf>,
    digest: [u8; 32],
}

enum MediumReadMsg {
    Chunk(PooledBuf, usize),
    Done([u8; 32]),
}

async fn handle_stream(
    mut send: SendStream,
    mut recv: RecvStream,
    state: Arc<SenderState>,
    auth_ok: Arc<std::sync::atomic::AtomicBool>,
) -> TossResult<()> {
    let hello: StreamHello = read_postcard_frame(&mut recv).await?;
    match hello {
        StreamHello::Control {
            version,
            session_id,
        } => {
            if version != PROTOCOL_VERSION || session_id != state.session_id {
                let _ = write_postcard_frame(
                    &mut send,
                    &ServerChallenge {
                        ok: false,
                        locked: false,
                        nonce: [0u8; 32],
                        error: Some("protocol_or_session_mismatch".into()),
                    },
                )
                .await;
                let _ = send.finish();
                return Err(TossError::ProtocolMismatch(
                    "version or session mismatch".into(),
                ));
            }
            let nonce = random_nonce_32()?;
            let locked = state.password_key.is_some();
            write_postcard_frame(
                &mut send,
                &ServerChallenge {
                    ok: true,
                    locked,
                    nonce,
                    error: None,
                },
            )
            .await?;

            if let Some(ref key) = state.password_key {
                let auth: ClientAuth = read_postcard_frame(&mut recv).await?;
                let expected = compute_auth_mac(key, &state.session_id, &nonce);
                if !ct_eq_32(&auth.mac, &expected) {
                    let _ = write_postcard_frame(
                        &mut send,
                        &AuthResult {
                            ok: false,
                            manifest: None,
                            error: Some("WRONG_PASSWORD".into()),
                        },
                    )
                    .await;
                    let _ = send.finish();
                    return Err(TossError::WrongPassword);
                }
            } else {
                // Drain optional client ack on unlocked sessions.
                let _ = read_postcard_frame::<ClientAuth>(&mut recv).await;
            }

            auth_ok.store(true, Ordering::Release);
            write_postcard_frame(
                &mut send,
                &AuthResult {
                    ok: true,
                    manifest: Some(state.manifest.clone()),
                    error: None,
                },
            )
            .await?;
            let _ = send.finish();
            Ok(())
        }
        StreamHello::LargeChunk {
            session_id,
            file_id,
            chunk_index,
        } => {
            if session_id != state.session_id || !auth_ok.load(Ordering::Acquire) {
                return Err(TossError::WrongPassword);
            }
            let entry = state
                .entries_by_id
                .get(&file_id)
                .ok_or_else(|| TossError::ProtocolMismatch(format!("unknown file_id {file_id}")))?
                .clone();
            let chunk_len = chunk_len_for_index(entry.size, chunk_index).ok_or_else(|| {
                TossError::ProtocolMismatch(format!("chunk {chunk_index} out of range"))
            })?;

            let offset = chunk_index.saturating_mul(LARGE_CHUNK_SIZE as u64);
            let abs_path = entry.abs_path.clone();
            let pool = state.buf_pool_4m.clone();
            let (data, hash) =
                tokio::task::spawn_blocking(move || -> TossResult<(PooledBuf, [u8; 32])> {
                    let mut f = File::open(&abs_path)?;
                    f.seek(SeekFrom::Start(offset))?;
                    let mut buf = pool.acquire_len(chunk_len);
                    f.read_exact(&mut buf[..chunk_len])?;
                    let digest = *blake3::hash(&buf[..chunk_len]).as_bytes();
                    Ok((buf, digest))
                })
                .await
                .map_err(|e| TossError::TaskJoin(e.to_string()))??;

            write_large_chunk_frame(&mut send, file_id, chunk_index, &data[..chunk_len], &hash)
                .await?;
            drop(data);
            let _ = send.finish();

            state
                .bytes_sent
                .fetch_add(chunk_len as u64, Ordering::Relaxed);
            Ok(())
        }
        StreamHello::LargeRange {
            session_id,
            file_id,
            start_chunk,
            end_chunk,
        } => {
            if session_id != state.session_id || !auth_ok.load(Ordering::Acquire) {
                return Err(TossError::WrongPassword);
            }
            let entry = state
                .entries_by_id
                .get(&file_id)
                .ok_or_else(|| TossError::ProtocolMismatch(format!("unknown file_id {file_id}")))?
                .clone();
            let total_chunks = chunk_count_for_size(entry.size);
            if start_chunk >= end_chunk || end_chunk > total_chunks {
                return Err(TossError::ProtocolMismatch(format!(
                    "chunk range {start_chunk}..{end_chunk} out of range (total={total_chunks})"
                )));
            }

            // Open file ONCE and pipeline sequential reads + BLAKE3 hashing ahead of QUIC writes.
            let (tx, mut rx) =
                tokio::sync::mpsc::channel::<TossResult<(u64, PooledBuf, usize, [u8; 32])>>(
                    LARGE_READ_AHEAD,
                );
            let abs_path = entry.abs_path.clone();
            let file_size = entry.size;
            let pool = state.buf_pool_4m.clone();
            let cancel = state.cancel.clone();

            let reader = tokio::task::spawn_blocking(move || {
                let mut f = match File::open(&abs_path) {
                    Ok(f) => f,
                    Err(e) => {
                        let _ = tx.blocking_send(Err(e.into()));
                        return;
                    }
                };
                let start_offset = start_chunk.saturating_mul(LARGE_CHUNK_SIZE as u64);
                if let Err(e) = f.seek(SeekFrom::Start(start_offset)) {
                    let _ = tx.blocking_send(Err(e.into()));
                    return;
                }
                for chunk_idx in start_chunk..end_chunk {
                    if cancel.is_cancelled() {
                        return;
                    }
                    let Some(chunk_len) = chunk_len_for_index(file_size, chunk_idx) else {
                        let _ = tx.blocking_send(Err(TossError::ProtocolMismatch(format!(
                            "chunk {chunk_idx} out of range"
                        ))));
                        return;
                    };
                    let mut buf = pool.acquire_len(chunk_len);
                    if let Err(e) = f.read_exact(&mut buf[..chunk_len]) {
                        let _ = tx.blocking_send(Err(e.into()));
                        return;
                    }
                    let digest = *blake3::hash(&buf[..chunk_len]).as_bytes();
                    if tx
                        .blocking_send(Ok((chunk_idx, buf, chunk_len, digest)))
                        .is_err()
                    {
                        return;
                    }
                }
            });

            let mut stream_err: Option<TossError> = None;
            while let Some(item) = rx.recv().await {
                if state.cancel.is_cancelled() {
                    stream_err = Some(TossError::Canceled);
                    break;
                }
                match item {
                    Ok((chunk_idx, buf, len, digest)) => {
                        if let Err(e) =
                            write_large_chunk_frame(&mut send, file_id, chunk_idx, &buf[..len], &digest)
                                .await
                        {
                            stream_err = Some(e);
                            break;
                        }
                        drop(buf);
                        state.bytes_sent.fetch_add(len as u64, Ordering::Relaxed);
                    }
                    Err(e) => {
                        stream_err = Some(e);
                        break;
                    }
                }
            }
            drop(rx);
            let _ = reader.await;
            let _ = send.finish();

            if let Some(err) = stream_err {
                return Err(err);
            }
            Ok(())
        }
        StreamHello::SmallBatch {
            session_id,
            file_ids,
        } => {
            if session_id != state.session_id || !auth_ok.load(Ordering::Acquire) {
                return Err(TossError::WrongPassword);
            }

            let mut entries = Vec::with_capacity(file_ids.len());
            for fid in file_ids {
                let entry = state
                    .entries_by_id
                    .get(&fid)
                    .ok_or_else(|| TossError::ProtocolMismatch(format!("unknown file_id {fid}")))?
                    .clone();
                entries.push(entry);
            }

            let mut out_buf = Vec::with_capacity(COALESCE_BUF_SIZE + 64 * 1024);
            let mut idx = 0usize;

            while idx < entries.len() {
                if state.cancel.is_cancelled() {
                    return Err(TossError::Canceled);
                }

                if entries[idx].size <= TINY_READ_THRESHOLD {
                    // Collect contiguous run of tiny files (<= 256 KiB).
                    let run_start = idx;
                    while idx < entries.len() && entries[idx].size <= TINY_READ_THRESHOLD {
                        idx += 1;
                    }
                    let tiny_run: Vec<SendEntry> = entries[run_start..idx].to_vec();

                    // Pipeline parallel window reads (64 desktop / 16 mobile) ahead of coalesced QUIC writes.
                    let (tx, mut rx) = tokio::sync::mpsc::channel::<TossResult<Vec<TinyReadResult>>>(2);
                    let tiny_pool = state.buf_pool_tiny.clone();
                    let cancel = state.cancel.clone();

                    let reader = tokio::task::spawn_blocking(move || {
                        for window in tiny_run.chunks(TINY_READ_WINDOW) {
                            if cancel.is_cancelled() {
                                return;
                            }
                            let results: Vec<TossResult<TinyReadResult>> = window
                                .par_iter()
                                .map(|entry| {
                                    let len = entry.size as usize;
                                    if len == 0 {
                                        let digest = *blake3::hash(&[]).as_bytes();
                                        return Ok(TinyReadResult {
                                            file_id: entry.file_id,
                                            size: 0,
                                            buf: None,
                                            digest,
                                        });
                                    }
                                    let mut buf = tiny_pool.acquire_len(len);
                                    let mut f = File::open(&entry.abs_path)?;
                                    f.read_exact(&mut buf[..len])?;
                                    let digest = *blake3::hash(&buf[..len]).as_bytes();
                                    Ok(TinyReadResult {
                                        file_id: entry.file_id,
                                        size: entry.size,
                                        buf: Some(buf),
                                        digest,
                                    })
                                })
                                .collect();
                            let mut ok_batch = Vec::with_capacity(results.len());
                            for res in results {
                                match res {
                                    Ok(item) => ok_batch.push(item),
                                    Err(e) => {
                                        let _ = tx.blocking_send(Err(e));
                                        return;
                                    }
                                }
                            }
                            if tx.blocking_send(Ok(ok_batch)).is_err() {
                                return;
                            }
                        }
                    });

                    let mut run_err: Option<TossError> = None;
                    while let Some(batch_res) = rx.recv().await {
                        if state.cancel.is_cancelled() {
                            run_err = Some(TossError::Canceled);
                            break;
                        }
                        let batch = match batch_res {
                            Ok(b) => b,
                            Err(e) => {
                                run_err = Some(e);
                                break;
                            }
                        };
                        for item in batch {
                            let data_len = item.size as usize;
                            // Header: [file_id:4B][size:8B][data][blake3:32B]
                            out_buf.extend_from_slice(&item.file_id.to_le_bytes());
                            out_buf.extend_from_slice(&item.size.to_le_bytes());
                            if let Some(ref b) = item.buf {
                                out_buf.extend_from_slice(&b[..data_len]);
                            }
                            out_buf.extend_from_slice(&item.digest);
                            drop(item.buf);

                            state.bytes_sent.fetch_add(item.size, Ordering::Relaxed);
                            state.files_sent.fetch_add(1, Ordering::Relaxed);

                            if out_buf.len() >= COALESCE_BUF_SIZE {
                                if let Err(e) = send.write_all(&out_buf).await {
                                    run_err = Some(TossError::ConnectionFailed(e.to_string()));
                                    break;
                                }
                                out_buf.clear();
                            }
                        }
                        if run_err.is_some() {
                            break;
                        }
                    }
                    drop(rx);
                    let _ = reader.await;
                    if let Some(err) = run_err {
                        return Err(err);
                    }
                } else {
                    // Flush any buffered tiny frames before streaming a medium file (256 KiB ..= 16 MiB).
                    if !out_buf.is_empty() {
                        send.write_all(&out_buf)
                            .await
                            .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;
                        out_buf.clear();
                    }

                    let entry = entries[idx].clone();
                    idx += 1;

                    let mut hdr = [0u8; 12];
                    hdr[0..4].copy_from_slice(&entry.file_id.to_le_bytes());
                    hdr[4..12].copy_from_slice(&entry.size.to_le_bytes());
                    send.write_all(&hdr)
                        .await
                        .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;

                    // Open medium file ONCE and pipeline 1 MiB sequential reads + incremental BLAKE3.
                    let (tx, mut rx) =
                        tokio::sync::mpsc::channel::<TossResult<MediumReadMsg>>(MEDIUM_READ_AHEAD);
                    let abs_path = entry.abs_path.clone();
                    let file_size = entry.size;
                    let pool = state.buf_pool_1m.clone();
                    let cancel = state.cancel.clone();

                    let reader = tokio::task::spawn_blocking(move || {
                        let mut f = match File::open(&abs_path) {
                            Ok(f) => f,
                            Err(e) => {
                                let _ = tx.blocking_send(Err(e.into()));
                                return;
                            }
                        };
                        let mut hasher = blake3::Hasher::new();
                        let mut remaining = file_size;
                        while remaining > 0 {
                            if cancel.is_cancelled() {
                                return;
                            }
                            let to_read = remaining.min(MEDIUM_READ_CHUNK as u64) as usize;
                            let mut buf = pool.acquire_len(to_read);
                            let mut got = 0usize;
                            while got < to_read {
                                match f.read(&mut buf[got..to_read]) {
                                    Ok(0) => break,
                                    Ok(n) => got += n,
                                    Err(e) => {
                                        let _ = tx.blocking_send(Err(e.into()));
                                        return;
                                    }
                                }
                            }
                            if got == 0 {
                                let _ = tx.blocking_send(Err(TossError::Io(std::io::Error::new(
                                    std::io::ErrorKind::UnexpectedEof,
                                    "source file truncated during send",
                                ))));
                                return;
                            }
                            hasher.update(&buf[..got]);
                            remaining -= got as u64;
                            if tx
                                .blocking_send(Ok(MediumReadMsg::Chunk(buf, got)))
                                .is_err()
                            {
                                return;
                            }
                        }
                        let digest = *hasher.finalize().as_bytes();
                        let _ = tx.blocking_send(Ok(MediumReadMsg::Done(digest)));
                    });

                    let mut file_err: Option<TossError> = None;
                    let mut sent_digest: Option<[u8; 32]> = None;
                    while let Some(msg) = rx.recv().await {
                        if state.cancel.is_cancelled() {
                            file_err = Some(TossError::Canceled);
                            break;
                        }
                        match msg {
                            Ok(MediumReadMsg::Chunk(buf, len)) => {
                                if let Err(e) = send.write_all(&buf[..len]).await {
                                    file_err = Some(TossError::ConnectionFailed(e.to_string()));
                                    break;
                                }
                                drop(buf);
                                state.bytes_sent.fetch_add(len as u64, Ordering::Relaxed);
                            }
                            Ok(MediumReadMsg::Done(digest)) => {
                                sent_digest = Some(digest);
                                break;
                            }
                            Err(e) => {
                                file_err = Some(e);
                                break;
                            }
                        }
                    }
                    drop(rx);
                    let _ = reader.await;
                    if let Some(err) = file_err {
                        return Err(err);
                    }
                    let digest = sent_digest.ok_or_else(|| {
                        TossError::Engine("medium reader ended before digest".into())
                    })?;
                    send.write_all(&digest)
                        .await
                        .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;
                    state.files_sent.fetch_add(1, Ordering::Relaxed);
                }
            }

            if !out_buf.is_empty() {
                send.write_all(&out_buf)
                    .await
                    .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;
            }
            let _ = send.finish();
            Ok(())
        }
    }
}
