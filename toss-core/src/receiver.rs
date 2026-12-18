use std::{
    collections::{HashMap, VecDeque},
    fs::{File, OpenOptions},
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex,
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
    error::{TossError, TossResult},
    net::{
        bind_endpoint, large_stream_count, sample_connection_telemetry, small_stream_count,
        NetConfig, TOSS_V2_ALPN,
    },
    protocol::{
        check_disk_space, chunk_count_for_size, chunk_len_for_index, compute_auth_mac,
        derive_password_key, ensure_safe_parent_dir, read_postcard_frame, sanitize_rel_path,
        write_postcard_frame, AuthResult, ClientAuth, Manifest, ManifestFile, ServerChallenge,
        StreamHello, LARGE_CHUNK_SIZE, LARGE_FILE_THRESHOLD, PROGRESS_THROTTLE_MS,
        PROTOCOL_VERSION, SMALL_BUF_WRITER_SIZE,
    },
    sender::{FileReadyEvent, ProgressEvent, TransferEvents},
    ticket::TossTicket,
};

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

fn atomic_replace(part: &Path, final_path: &Path) -> TossResult<()> {
    if final_path.exists() {
        let _ = std::fs::remove_file(final_path);
    }
    std::fs::rename(part, final_path)?;
    Ok(())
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
            challenge.error.unwrap_or_else(|| "handshake rejected".into()),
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

/// Connects to a sender, authenticates (zero cleartext), retrieves the manifest, and disconnects.
pub async fn preview_ticket(
    raw_ticket: &str,
    password: Option<&str>,
    net_config: NetConfig,
) -> TossResult<Manifest> {
    let ticket = TossTicket::decode(raw_ticket)?;
    let endpoint = bind_endpoint(&net_config, false).await?;
    let res = connect_and_auth(&endpoint, &ticket, password, true).await;
    endpoint.close().await;
    res.map(|(_, m)| m)
}

/// Receives all files for a `TOSS-...` ticket using:
/// - **Large files (`> 16 MiB`)**: 4–6 parallel streams (2 on Relay), 4 MiB chunks, in-memory BLAKE3,
///   exact byte-offset writes, SQLite compact bitset resume.
/// - **Small files (`<= 16 MiB`)**: 8 persistent worker streams (4 on Relay), zero-stall pipelining,
///   4 MiB `BufWriter`, on-the-fly BLAKE3 verify, flush/drop/atomic rename.
/// - **Batched SQLite WAL commits**: every 500ms or 100 items.
/// - **Throttled progress telemetry**: `AtomicU64` + live `connection_type`/`rtt_ms` every 150ms.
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
    let ticket = TossTicket::decode(raw_ticket)?;
    let tid = transfer_id.unwrap_or_else(|| Uuid::new_v4().to_string());

    std::fs::create_dir_all(&target_dir)?;

    let endpoint = bind_endpoint(&net_config, false).await?;
    let (conn, manifest) = match connect_and_auth(&endpoint, &ticket, password, false).await {
        Ok(pair) => pair,
        Err(e) => {
            endpoint.close().await;
            return Err(e);
        }
    };

    // Load previously completed files & chunk bitsets for exact resume.
    let completed_ids = archive.load_completed_file_ids(&tid)?;
    let mut sanitized_paths: HashMap<u32, PathBuf> = HashMap::with_capacity(manifest.files.len());
    let mut remaining_bytes = 0u64;
    let mut already_bytes = 0u64;
    let mut initial_bitsets: HashMap<(String, u32), ChunkBitset> = HashMap::new();
    let mut small_files: Vec<ManifestFile> = Vec::new();
    let mut large_files: Vec<(ManifestFile, Vec<u64>, u64)> = Vec::new();

    for f in &manifest.files {
        let rel = sanitize_rel_path(&f.relative_path)?;
        let final_path = ensure_safe_parent_dir(&target_dir, &rel)?;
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

    // Pre-flight disk space check before writing any payload bytes.
    if let Err(e) = check_disk_space(&target_dir, remaining_bytes) {
        endpoint.close().await;
        return Err(e);
    }

    archive.upsert_transfer(&ArchiveTransferRow {
        id: tid.clone(),
        direction: "RECEIVE".into(),
        status: "IN_PROGRESS".into(),
        ticket: raw_ticket.to_string(),
        display_name: manifest.display_name.clone(),
        is_folder: manifest.is_folder,
        created_at: now_epoch_ms(),
        total_files: manifest.total_files,
        completed_files: completed_ids.len(),
        total_bytes: manifest.total_bytes,
        bytes_transferred: already_bytes,
        target_dir: Some(target_dir.to_string_lossy().to_string()),
        locked: ticket.locked,
    })?;

    let (batcher, batcher_handle) = ArchiveBatcher::spawn(archive.clone(), initial_bitsets);
    let bytes_done = Arc::new(AtomicU64::new(already_bytes));
    let bytes_this_run = Arc::new(AtomicU64::new(0));
    let files_done = Arc::new(AtomicUsize::new(completed_ids.len()));

    // Throttled 150ms telemetry loop reporting live connection_type & rtt_ms.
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

    let init_telem = sample_connection_telemetry(&conn);
    let mut run_err: Option<TossError> = None;

    // 1. Small files (<= 16 MiB) — Zero-stall persistent pipelining (8 direct / 4 relay).
    if !small_files.is_empty() && !cancel.is_cancelled() {
        let worker_count = small_stream_count(init_telem.connection_type).min(small_files.len());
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
            let sid = ticket.session_id;
            let tid = tid.clone();
            let paths = sanitized_paths.clone();
            let batcher = batcher.clone();
            let events = events.clone();
            let bytes_done = bytes_done.clone();
            let bytes_this_run = bytes_this_run.clone();
            let files_done = files_done.clone();
            let cancel = cancel.clone();
            handles.push(tokio::spawn(async move {
                receive_small_bucket(
                    conn,
                    sid,
                    tid,
                    bucket,
                    paths,
                    batcher,
                    events,
                    bytes_done,
                    bytes_this_run,
                    files_done,
                    cancel,
                )
                .await
            }));
        }

        for h in handles {
            match h.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    if run_err.is_none() {
                        run_err = Some(e);
                    }
                }
                Err(e) => {
                    if run_err.is_none() {
                        run_err = Some(TossError::TaskJoin(e.to_string()));
                    }
                }
            }
        }
    }

    // 2. Large files (> 16 MiB) — Multi-stream 4 MiB chunk slicing (6 direct / 2 relay).
    if run_err.is_none() && !cancel.is_cancelled() {
        for (file_meta, missing_chunks, total_chunks) in large_files {
            if cancel.is_cancelled() {
                run_err = Some(TossError::Canceled);
                break;
            }
            let Some(final_path) = sanitized_paths.get(&file_meta.file_id).cloned() else {
                continue;
            };
            let part_path = part_path_for(&final_path);

            // Pre-allocate .part file to exact size.
            let prealloc_path = part_path.clone();
            let target_len = file_meta.size;
            let part_file = tokio::task::spawn_blocking(move || -> TossResult<Arc<File>> {
                let f = OpenOptions::new()
                    .create(true)
                    .read(true)
                    .write(true)
                    .truncate(false)
                    .open(&prealloc_path)?;
                let cur_len = f.metadata()?.len();
                if cur_len != target_len {
                    f.set_len(target_len)?;
                }
                Ok(Arc::new(f))
            })
            .await
            .map_err(|e| TossError::TaskJoin(e.to_string()))??;

            if !missing_chunks.is_empty() {
                let queue = Arc::new(Mutex::new(VecDeque::from(missing_chunks)));
                let telem = sample_connection_telemetry(&conn);
                let workers = large_stream_count(telem.connection_type);
                let mut handles = Vec::with_capacity(workers);

                for _ in 0..workers {
                    let conn = conn.clone();
                    let sid = ticket.session_id;
                    let tid = tid.clone();
                    let fid = file_meta.file_id;
                    let fsize = file_meta.size;
                    let q = queue.clone();
                    let file = part_file.clone();
                    let batcher = batcher.clone();
                    let bytes_done = bytes_done.clone();
                    let bytes_this_run = bytes_this_run.clone();
                    let cancel = cancel.clone();

                    handles.push(tokio::spawn(async move {
                        loop {
                            if cancel.is_cancelled() {
                                return Err(TossError::Canceled);
                            }
                            let next_chunk = match q.lock() {
                                Ok(mut g) => g.pop_front(),
                                Err(p) => p.into_inner().pop_front(),
                            };
                            let Some(chunk_idx) = next_chunk else {
                                break;
                            };
                            let expected_len = chunk_len_for_index(fsize, chunk_idx)
                                .ok_or(TossError::ChunkCorrupted {
                                    file_id: fid,
                                    chunk_index: chunk_idx,
                                })?;

                            let (mut send, mut recv) = conn
                                .open_bi()
                                .await
                                .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;
                            write_postcard_frame(
                                &mut send,
                                &StreamHello::LargeChunk {
                                    session_id: sid,
                                    file_id: fid,
                                    chunk_index: chunk_idx,
                                },
                            )
                            .await?;
                            let _ = send.finish();

                            let mut hdr = [0u8; 16];
                            recv.read_exact(&mut hdr)
                                .await
                                .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;
                            let r_fid = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]);
                            let r_idx = u64::from_le_bytes([
                                hdr[4], hdr[5], hdr[6], hdr[7], hdr[8], hdr[9], hdr[10], hdr[11],
                            ]);
                            let r_len =
                                u32::from_le_bytes([hdr[12], hdr[13], hdr[14], hdr[15]]) as usize;
                            if r_fid != fid || r_idx != chunk_idx || r_len != expected_len {
                                return Err(TossError::ChunkCorrupted {
                                    file_id: fid,
                                    chunk_index: chunk_idx,
                                });
                            }

                            let mut buf = vec![0u8; r_len];
                            recv.read_exact(&mut buf)
                                .await
                                .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;
                            let mut expected_hash = [0u8; 32];
                            recv.read_exact(&mut expected_hash)
                                .await
                                .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;

                            let offset = chunk_idx.saturating_mul(LARGE_CHUNK_SIZE as u64);
                            let f_clone = file.clone();
                            tokio::task::spawn_blocking(move || -> TossResult<()> {
                                let actual_hash = *blake3::hash(&buf).as_bytes();
                                if actual_hash != expected_hash {
                                    return Err(TossError::ChunkCorrupted {
                                        file_id: fid,
                                        chunk_index: chunk_idx,
                                    });
                                }
                                write_exact_at(&f_clone, offset, &buf)?;
                                Ok(())
                            })
                            .await
                            .map_err(|e| TossError::TaskJoin(e.to_string()))??;

                            batcher.mark_chunk(ChunkBitsetUpdate {
                                transfer_id: tid.clone(),
                                file_id: fid,
                                total_chunks,
                                chunk_index: chunk_idx,
                            });
                            bytes_done.fetch_add(r_len as u64, Ordering::Relaxed);
                            bytes_this_run.fetch_add(r_len as u64, Ordering::Relaxed);
                        }
                        Ok(())
                    }));
                }

                for h in handles {
                    match h.await {
                        Ok(Ok(())) => {}
                        Ok(Err(e)) => {
                            if run_err.is_none() {
                                run_err = Some(e);
                            }
                        }
                        Err(e) => {
                            if run_err.is_none() {
                                run_err = Some(TossError::TaskJoin(e.to_string()));
                            }
                        }
                    }
                }
            }

            // Explicitly flush and drop the file handle before atomic rename on Windows.
            let _ = part_file.sync_data();
            drop(part_file);

            if run_err.is_some() {
                break;
            }
            if cancel.is_cancelled() {
                run_err = Some(TossError::Canceled);
                break;
            }

            let pp = part_path.clone();
            let fp = final_path.clone();
            tokio::task::spawn_blocking(move || atomic_replace(&pp, &fp))
                .await
                .map_err(|e| TossError::TaskJoin(e.to_string()))??;

            batcher.clear_bitset(tid.clone(), file_meta.file_id);
            batcher.complete_item(ItemCompletion {
                transfer_id: tid.clone(),
                file_id: file_meta.file_id,
                relative_path: file_meta.relative_path.clone(),
                file_size: file_meta.size,
                blake3_hex: String::new(),
            });
            files_done.fetch_add(1, Ordering::Relaxed);
            events.on_file_ready(FileReadyEvent {
                transfer_id: tid.clone(),
                file_id: file_meta.file_id,
                relative_path: file_meta.relative_path.clone(),
                full_path: final_path.to_string_lossy().to_string(),
                size: file_meta.size,
            });
        }
    }

    telem_cancel.cancel();
    let _ = telem_task.await;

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
    let final_telem = sample_connection_telemetry(&conn);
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
async fn receive_small_bucket(
    conn: Connection,
    session_id: [u8; 16],
    transfer_id: String,
    bucket: Vec<ManifestFile>,
    paths: HashMap<u32, PathBuf>,
    batcher: ArchiveBatcher,
    events: Arc<dyn TransferEvents>,
    bytes_done: Arc<AtomicU64>,
    bytes_this_run: Arc<AtomicU64>,
    files_done: Arc<AtomicUsize>,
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

    let mut read_buf = vec![0u8; 256 * 1024];

    for expected_id in file_ids {
        if cancel.is_cancelled() {
            return Err(TossError::Canceled);
        }
        let meta = by_id
            .get(&expected_id)
            .ok_or_else(|| TossError::ProtocolMismatch("missing bucket item".into()))?;
        let final_path = paths
            .get(&expected_id)
            .ok_or_else(|| TossError::ProtocolMismatch("missing target path".into()))?;
        let part_path = part_path_for(final_path);

        let mut hdr = [0u8; 12];
        recv.read_exact(&mut hdr)
            .await
            .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;
        let r_id = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]);
        let r_size = u64::from_le_bytes([
            hdr[4], hdr[5], hdr[6], hdr[7], hdr[8], hdr[9], hdr[10], hdr[11],
        ]);
        if r_id != expected_id || r_size != meta.size {
            return Err(TossError::ProtocolMismatch(format!(
                "small stream mismatch got id={r_id} size={r_size}, expected id={expected_id} size={}",
                meta.size
            )));
        }

        // Write through a 4 MiB BufWriter (capped to file size so tiny files stay light).
        let buf_cap = (meta.size as usize).clamp(4096, SMALL_BUF_WRITER_SIZE);
        let pp = part_path.clone();
        let mut writer = tokio::task::spawn_blocking(move || -> TossResult<BufWriter<File>> {
            let f = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&pp)?;
            Ok(BufWriter::with_capacity(buf_cap, f))
        })
        .await
        .map_err(|e| TossError::TaskJoin(e.to_string()))??;

        let mut hasher = blake3::Hasher::new();
        let mut remaining = r_size;
        while remaining > 0 {
            if cancel.is_cancelled() {
                drop(writer);
                let _ = std::fs::remove_file(&part_path);
                return Err(TossError::Canceled);
            }
            let want = remaining.min(read_buf.len() as u64) as usize;
            recv.read_exact(&mut read_buf[..want])
                .await
                .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;
            hasher.update(&read_buf[..want]);
            writer.write_all(&read_buf[..want])?;
            remaining -= want as u64;
            bytes_done.fetch_add(want as u64, Ordering::Relaxed);
            bytes_this_run.fetch_add(want as u64, Ordering::Relaxed);
        }

        let mut expected_hash = [0u8; 32];
        recv.read_exact(&mut expected_hash)
            .await
            .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;
        let actual = hasher.finalize();

        // Flush and explicitly drop handle immediately before atomic rename (Windows safe).
        writer.flush()?;
        drop(writer);

        if actual.as_bytes() != &expected_hash {
            let _ = std::fs::remove_file(&part_path);
            return Err(TossError::FileCorrupted {
                file_id: expected_id,
            });
        }

        atomic_replace(&part_path, final_path)?;

        batcher.complete_item(ItemCompletion {
            transfer_id: transfer_id.clone(),
            file_id: expected_id,
            relative_path: meta.relative_path.clone(),
            file_size: meta.size,
            blake3_hex: actual.to_hex().to_string(),
        });
        files_done.fetch_add(1, Ordering::Relaxed);
        events.on_file_ready(FileReadyEvent {
            transfer_id: transfer_id.clone(),
            file_id: expected_id,
            relative_path: meta.relative_path.clone(),
            full_path: final_path.to_string_lossy().to_string(),
            size: meta.size,
        });
    }

    Ok(())
}
