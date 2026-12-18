use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use data_encoding::HEXUPPER;
use iroh::{
    endpoint::{Connection, RecvStream, SendStream},
    Endpoint,
};
use rayon::prelude::*;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::core::{
    buf_pool::{BufferPool, PooledBuf},
    db::{ItemRow, SendResumeRow, TransferRow},
    display::{self, DisplayInfo},
    error::{TossError, TossResult},
    net_diag::{AdaptiveLinkHints, PathMonitor},
    net_tune::{self, ConnectionMode},
    protocol::{
        self, chunk_count_for_size, compute_chunk_tree_eof, compute_fast_fingerprint,
        compute_metadata_fingerprint, read_ack, read_packed_batch_request, read_request, write_ack,
        write_frame, write_parallel_chunk_frame, write_request, Ack, Handshake, Manifest,
        ManifestItem, ParallelChunkFrame, TossTicket, WireRequest, WireStatus, CHUNK_SIZE,
        FRAME_FLAG_EOF_PLAIN, FRAME_FLAG_EOF_SEALED, LARGE_SAMPLE_THRESHOLD,
        MAX_MANIFEST_FRAME_LEN, PROTOCOL_VERSION, TINY_FILE_THRESHOLD, TOSS_ALPN,
    },
    security::{
        self,
        crypto::{self, SessionCrypto, BASE_NONCE_LEN, SALT_LEN},
        to_fs_path,
    },
    sleep_prevent, transfer, ActiveSendHandle, ActiveSendProgress, ArchiveRecord,
    CollectionPreview, FileMeta, SendPrepEvent, SendSession, TossEngine, DIR_RECEIVE, DIR_SEND,
    IT_COMPLETED, IT_PENDING, STATE_ACTIVE, STATE_PAUSED, ST_CANCELED, ST_COMPLETED,
    ST_IN_PROGRESS, ST_PAUSED, STOP_CANCEL, STOP_NONE, STOP_PAUSE,
};

/// Tiny files read concurrently per packed stream on the sender.
const PACKED_READ_WINDOW: usize = 64;

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_secs() as i64)
        .unwrap_or(0)
}

fn display_name(relative_path: &str) -> String {
    relative_path
        .rsplit('/')
        .next()
        .unwrap_or(relative_path)
        .to_string()
}

pub struct SendItemEntry {
    pub source_path: PathBuf,
    pub size: u64,
    pub chunk_hashes: Mutex<Vec<Option<[u8; 32]>>>,
}

pub struct StagedBatch {
    pub display_info: DisplayInfo,
    pub items: Vec<FileMeta>,
    pub source_strings: Vec<String>,
    pub server_items: Vec<SendItemEntry>,
    pub manifest_items: Vec<ManifestItem>,
    pub total_bytes: u64,
}

/// Zero-open parallel metadata walk + parallel large-file sampling with lock-free 120ms telemetry.
pub async fn stage_files_for_send(
    engine: &Arc<TossEngine>,
    paths: Vec<String>,
) -> TossResult<StagedBatch> {
    let display_info = display::compute_send_display_info(&paths);
    let prep_display_name = display_info.display_name.clone();
    let prep_extra_count = display_info.extra_count;
    let prep_is_folder = display_info.is_folder;
    let counters = Arc::new(transfer::StagingCounters::new());
    let ticker_counters = counters.clone();
    let ticker_engine = engine.clone();

    let ticker_handle = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(120));
        let start = Instant::now();
        let mut prev_bytes = 0u64;
        let mut prev_files = 0u64;
        let mut prev_time = start;
        let mut speed_bps = 0.0f64;
        let mut files_per_sec = 0.0f64;

        loop {
            interval.tick().await;
            let done = ticker_counters.done.load(Ordering::Acquire);
            let files_scanned = ticker_counters.files_scanned.load(Ordering::Relaxed);
            let bytes_scanned = ticker_counters.bytes_scanned.load(Ordering::Relaxed);
            if !done && files_scanned == 0 {
                continue;
            }
            let now = Instant::now();
            let elapsed = now.duration_since(prev_time).as_secs_f64().max(0.001);
            let inst_bps = bytes_scanned.saturating_sub(prev_bytes) as f64 / elapsed;
            let inst_fps = files_scanned.saturating_sub(prev_files) as f64 / elapsed;
            speed_bps = if speed_bps <= 0.0 {
                inst_bps
            } else {
                speed_bps * 0.65 + inst_bps * 0.35
            };
            files_per_sec = if files_per_sec <= 0.0 {
                inst_fps
            } else {
                files_per_sec * 0.65 + inst_fps * 0.35
            };
            prev_bytes = bytes_scanned;
            prev_files = files_scanned;
            prev_time = now;

            let total_files = ticker_counters.total_files.load(Ordering::Relaxed).max(files_scanned);
            let total_bytes = ticker_counters.total_bytes.load(Ordering::Relaxed).max(bytes_scanned);
            if total_files > 25 {
                ticker_engine.emit_send_prep(SendPrepEvent {
                    display_name: prep_display_name.clone(),
                    extra_count: prep_extra_count,
                    is_folder: prep_is_folder,
                    total_files: total_files as usize,
                    total_bytes,
                    index: files_scanned as usize,
                    name: String::new(),
                    bytes_done: bytes_scanned,
                    speed_bps: if speed_bps.is_finite() { speed_bps } else { 0.0 },
                    files_per_sec: if files_per_sec.is_finite() {
                        files_per_sec
                    } else {
                        0.0
                    },
                });
            }
            if done {
                break;
            }
        }
    });

    let stage_counters = counters.clone();
    let res = tokio::task::spawn_blocking(move || -> TossResult<StagedBatch> {
        let mut entries =
            transfer::collect_files_with_counters(&paths, Some(stage_counters.as_ref()))?;
        let total_bytes: u64 = entries
            .iter()
            .fold(0u64, |acc, entry| acc.saturating_add(entry.size));
        stage_counters
            .total_files
            .store(entries.len() as u64, Ordering::Relaxed);
        stage_counters
            .total_bytes
            .store(total_bytes, Ordering::Relaxed);

        entries.par_sort_unstable_by(|a, b| a.size.cmp(&b.size).then_with(|| a.rel.cmp(&b.rel)));

        let computed: TossResult<Vec<(FileMeta, String, SendItemEntry, ManifestItem)>> = entries
            .into_par_iter()
            .enumerate()
            .map(|(idx, entry)| {
                let file_index = u32::try_from(idx)
                    .map_err(|_| TossError::Engine("too many files in batch".into()))?;
                let fingerprint = if entry.size < LARGE_SAMPLE_THRESHOLD {
                    compute_metadata_fingerprint(&entry.rel, entry.size, entry.mtime_ns)
                } else {
                    compute_fast_fingerprint(&entry.abs, entry.size, entry.mtime_ms)?
                };
                let src_str = entry.abs.to_string_lossy().to_string();
                let chunk_count = chunk_count_for_size(entry.size) as usize;
                let server_entry = SendItemEntry {
                    source_path: entry.abs,
                    size: entry.size,
                    chunk_hashes: Mutex::new(vec![None; chunk_count]),
                };
                let manifest_item = ManifestItem {
                    file_index,
                    name: entry.name.clone(),
                    relative_path: entry.rel.clone(),
                    size: entry.size,
                    fingerprint: fingerprint.clone(),
                    chunk_size: CHUNK_SIZE as u32,
                };
                let meta = FileMeta {
                    file_index: Some(file_index),
                    name: entry.name,
                    relative_path: entry.rel,
                    size: entry.size,
                    fingerprint,
                };
                Ok((meta, src_str, server_entry, manifest_item))
            })
            .collect();

        let tuples = computed?;
        let count = tuples.len();
        let mut items = Vec::with_capacity(count);
        let mut source_strings = Vec::with_capacity(count);
        let mut server_items = Vec::with_capacity(count);
        let mut manifest_items = Vec::with_capacity(count);
        for (meta, src_str, server_entry, manifest_item) in tuples {
            items.push(meta);
            source_strings.push(src_str);
            server_items.push(server_entry);
            manifest_items.push(manifest_item);
        }

        Ok(StagedBatch {
            display_info,
            items,
            source_strings,
            server_items,
            manifest_items,
            total_bytes,
        })
    })
    .await
    .map_err(TossError::engine);

    counters.done.store(true, Ordering::Release);
    let _ = ticker_handle.await;

    res?
}

struct SendSessionState {
    engine: Arc<TossEngine>,
    endpoint: Endpoint,
    transfer_id: String,
    session_id: [u8; 16],
    manifest_bytes: Vec<u8>,
    items: Vec<SendItemEntry>,
    crypto: Option<Arc<SessionCrypto>>,
    single_use: bool,
    zero_trace: bool,
    paused: Arc<AtomicBool>,
    paused_notify: Arc<Notify>,
    revoked: Arc<AtomicBool>,
    token: CancellationToken,
    link_hints: Arc<AdaptiveLinkHints>,
    progress: Arc<Mutex<ActiveSendProgress>>,
    #[cfg(test)]
    served_chunks_log: Arc<Mutex<Vec<(u32, u64)>>>,
    #[cfg(test)]
    test_chunk_delay_ms: Arc<std::sync::atomic::AtomicU64>,
}

pub async fn start_send(
    engine: &Arc<TossEngine>,
    paths: Vec<String>,
    password: Option<String>,
) -> TossResult<SendSession> {
    let staged = stage_files_for_send(engine, paths).await?;
    let display_info = staged.display_info;
    let total_bytes = staged.total_bytes;
    let items = staged.items;
    let source_strings = staged.source_strings;
    let server_items = staged.server_items;
    let manifest_items = staged.manifest_items;

    let transfer_id = Uuid::new_v4().to_string();
    let settings = engine.db.settings()?;

    let session_id: [u8; 16] = crypto::random_bytes()?;
    let trimmed_pw = password
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let locked = trimmed_pw.is_some();

    let (salt, base_nonce, crypto_opt, master_key) = if let Some(pw) = trimmed_pw {
        let pw_zero = Zeroizing::new(pw);
        let salt: [u8; SALT_LEN] = crypto::random_bytes()?;
        let base_nonce: [u8; BASE_NONCE_LEN] = crypto::random_bytes()?;
        let (derived, master) = tokio::task::spawn_blocking(move || {
            SessionCrypto::derive_with_master(&pw_zero, session_id, salt, base_nonce)
        })
        .await
        .map_err(TossError::engine)??;
        (salt, base_nonce, Some(Arc::new(derived)), Some(master))
    } else {
        ([0u8; SALT_LEN], [0u8; BASE_NONCE_LEN], None, None)
    };

    let manifest = Manifest {
        protocol_version: PROTOCOL_VERSION,
        items: manifest_items,
    };
    let raw_manifest = postcard::to_stdvec(&manifest).map_err(TossError::engine)?;
    let manifest_bytes = if let Some(ref c) = crypto_opt {
        c.encrypt_manifest(&raw_manifest)?
    } else {
        raw_manifest
    };

    let custom_relay = if settings.custom_relay_url.trim().is_empty() {
        None
    } else {
        Some(settings.custom_relay_url.as_str())
    };
    let endpoint_secret = iroh::SecretKey::generate();
    let endpoint = net_tune::bind_endpoint_with_key(
        endpoint_secret.clone(),
        settings.lan_only,
        custom_relay,
        engine.force_local_test,
        vec![TOSS_ALPN.to_vec()],
    )
    .await?;

    if !settings.lan_only && !engine.force_local_test {
        let _ = tokio::time::timeout(Duration::from_millis(4000), endpoint.online()).await;
    }

    let ticket = TossTicket {
        version: 2,
        addr: endpoint.addr(),
        session_id,
        locked,
        salt,
        base_nonce,
    }
    .encode()?;

    if !settings.zero_trace {
        let record = TransferRow {
            id: transfer_id.clone(),
            direction: DIR_SEND.to_string(),
            status: ST_IN_PROGRESS.to_string(),
            ticket: ticket.clone(),
            display_name: display_info.display_name.clone(),
            extra_count: display_info.extra_count,
            is_folder: display_info.is_folder,
            source_path: display_info.source_path.clone(),
            created_at: now_secs(),
            total_files: items.len(),
            completed_files: 0,
            total_bytes,
            bytes_transferred: 0,
            target_dir: None,
            locked,
            owner_instance: engine.instance_id.clone(),
        };
        let salt_hex = if locked {
            HEXUPPER.encode(&salt)
        } else {
            String::new()
        };
        let nonce_hex = if locked {
            HEXUPPER.encode(&base_nonce)
        } else {
            String::new()
        };
        engine.db.insert_transfer_and_items(
            &record,
            &items,
            Some(&source_strings),
            &salt_hex,
            &nonce_hex,
            IT_PENDING,
        )?;
        if let Err(err) = engine.db.save_send_resume(&SendResumeRow {
            transfer_id: transfer_id.clone(),
            endpoint_secret: endpoint_secret.to_bytes(),
            session_id,
            master_key: master_key.as_deref().copied(),
            created_at: now_secs(),
        }) {
            tracing::warn!("could not persist send identity, share will not survive restart: {err}");
        }
    }
    drop(master_key);

    launch_send_session(
        engine,
        transfer_id.clone(),
        session_id,
        manifest_bytes,
        server_items,
        crypto_opt,
        &settings,
        endpoint,
        &items,
    );

    Ok(SendSession {
        transfer_id,
        ticket,
        display_name: display_info.display_name,
        extra_count: display_info.extra_count,
        is_folder: display_info.is_folder,
        total_files: items.len(),
        total_bytes,
        items,
        locked,
        lan_only: settings.lan_only,
    })
}

#[allow(clippy::too_many_arguments)]
fn launch_send_session(
    engine: &Arc<TossEngine>,
    transfer_id: String,
    session_id: [u8; 16],
    manifest_bytes: Vec<u8>,
    server_items: Vec<SendItemEntry>,
    crypto_opt: Option<Arc<SessionCrypto>>,
    settings: &crate::core::AppSettings,
    endpoint: Endpoint,
    items: &[FileMeta],
) {
    let token = CancellationToken::new();
    let paused = Arc::new(AtomicBool::new(false));
    let paused_notify = Arc::new(Notify::new());
    let revoked = Arc::new(AtomicBool::new(false));
    let progress = Arc::new(Mutex::new(ActiveSendProgress::new(
        transfer_id.clone(),
        items,
    )));
    #[cfg(test)]
    let served_chunks_log = Arc::new(Mutex::new(Vec::new()));
    #[cfg(test)]
    let test_chunk_delay_ms = Arc::new(std::sync::atomic::AtomicU64::new(0));

    let link_hints = Arc::new(AdaptiveLinkHints::new(if settings.lan_only {
        ConnectionMode::Local
    } else {
        ConnectionMode::Direct
    }));
    let state = Arc::new(SendSessionState {
        engine: engine.clone(),
        endpoint: endpoint.clone(),
        transfer_id: transfer_id.clone(),
        session_id,
        manifest_bytes,
        items: server_items,
        crypto: crypto_opt,
        single_use: settings.single_use_ticket,
        zero_trace: settings.zero_trace,
        paused: paused.clone(),
        paused_notify: paused_notify.clone(),
        revoked: revoked.clone(),
        token: token.clone(),
        link_hints: link_hints.clone(),
        progress: progress.clone(),
        #[cfg(test)]
        served_chunks_log: served_chunks_log.clone(),
        #[cfg(test)]
        test_chunk_delay_ms: test_chunk_delay_ms.clone(),
    });

    let ep_clone = endpoint.clone();
    let handle = tokio::spawn(async move {
        serve_send_session(ep_clone, state).await;
    });

    engine.register_send_session(
        transfer_id,
        ActiveSendHandle {
            token,
            paused,
            paused_notify,
            revoked,
            endpoint,
            link_hints,
            progress,
            #[cfg(test)]
            served_chunks_log,
            #[cfg(test)]
            test_chunk_delay_ms,
            handle,
        },
    );
}

/// How long an unfinished share stays resumable after the sender closes the app.
const SEND_RESUME_MAX_AGE_SECS: i64 = 14 * 24 * 60 * 60;

/// Brings every unfinished send share back online after the app starts, under the
/// same EndpointId and session keys, so receivers can resume with the original ticket.
pub async fn restore_send_sessions(engine: &Arc<TossEngine>) -> Vec<String> {
    let rows = match engine.db.resumable_sends() {
        Ok(rows) => rows,
        Err(err) => {
            tracing::warn!("could not list resumable sends: {err}");
            return Vec::new();
        }
    };
    let mut restored = Vec::new();
    for row in rows {
        let id = row.transfer_id.clone();
        if now_secs().saturating_sub(row.created_at) > SEND_RESUME_MAX_AGE_SECS {
            let _ = engine.db.update_status(&id, ST_CANCELED);
            let _ = engine.db.delete_send_resume(&id);
            continue;
        }
        match restore_one_send(engine, row).await {
            Ok(()) => {
                tracing::info!("restored send share {id}");
                restored.push(id);
            }
            Err(err) => {
                tracing::warn!("could not restore send share {id}: {err}");
                let _ = engine.db.update_status(&id, ST_CANCELED);
                let _ = engine.db.delete_send_resume(&id);
            }
        }
    }
    restored
}

async fn restore_one_send(
    engine: &Arc<TossEngine>,
    row: crate::core::db::SendResumeRow,
) -> TossResult<()> {
    if engine.has_send_session(&row.transfer_id) {
        return Ok(());
    }
    let record = engine
        .db
        .transfer(&row.transfer_id)?
        .ok_or(TossError::FileNotFound)?;
    let ticket = TossTicket::decode(&record.ticket)?;
    if ticket.session_id != row.session_id {
        return Err(TossError::InvalidTicket);
    }
    let crypto_opt = match (ticket.locked, row.master_key) {
        (true, Some(master)) => Some(Arc::new(SessionCrypto::from_master(
            &master,
            ticket.session_id,
            ticket.salt,
            ticket.base_nonce,
        ))),
        (true, None) => return Err(TossError::PasswordRequired),
        (false, _) => None,
    };

    let mut rows = engine.db.items(&row.transfer_id)?;
    rows.sort_by_key(|r| r.file_index);
    let mut items = Vec::with_capacity(rows.len());
    let mut server_items = Vec::with_capacity(rows.len());
    let mut manifest_items = Vec::with_capacity(rows.len());
    for (pos, r) in rows.into_iter().enumerate() {
        let file_index = u32::try_from(r.file_index).map_err(|_| TossError::InvalidTicket)?;
        if file_index as usize != pos || r.source_path.trim().is_empty() {
            return Err(TossError::FileNotFound);
        }
        let source_path = PathBuf::from(&r.source_path);
        // A file that changed size since the share was created can no longer be served
        // consistently; the receiver's per-chunk BLAKE3 checks catch content edits.
        match std::fs::metadata(to_fs_path(&source_path)) {
            Ok(meta) if meta.len() == r.size => {}
            _ => return Err(TossError::FileNotFound),
        }
        server_items.push(SendItemEntry {
            source_path,
            size: r.size,
            chunk_hashes: Mutex::new(vec![None; chunk_count_for_size(r.size) as usize]),
        });
        manifest_items.push(ManifestItem {
            file_index,
            name: r.file_name.clone(),
            relative_path: r.relative_path.clone(),
            size: r.size,
            fingerprint: r.fingerprint.clone(),
            chunk_size: CHUNK_SIZE as u32,
        });
        items.push(FileMeta {
            file_index: Some(file_index),
            name: r.file_name,
            relative_path: r.relative_path,
            size: r.size,
            fingerprint: r.fingerprint,
        });
    }

    let manifest = Manifest {
        protocol_version: PROTOCOL_VERSION,
        items: manifest_items,
    };
    let raw_manifest = postcard::to_stdvec(&manifest).map_err(TossError::engine)?;
    let manifest_bytes = if let Some(ref c) = crypto_opt {
        c.encrypt_manifest(&raw_manifest)?
    } else {
        raw_manifest
    };

    let settings = engine.db.settings()?;
    let custom_relay = if settings.custom_relay_url.trim().is_empty() {
        None
    } else {
        Some(settings.custom_relay_url.as_str())
    };
    let endpoint = net_tune::bind_endpoint_with_key(
        iroh::SecretKey::from_bytes(&row.endpoint_secret),
        settings.lan_only,
        custom_relay,
        engine.force_local_test,
        vec![TOSS_ALPN.to_vec()],
    )
    .await?;
    if endpoint.id() != ticket.addr.id {
        return Err(TossError::InvalidTicket);
    }

    engine.db.claim_send(&row.transfer_id, &engine.instance_id)?;
    launch_send_session(
        engine,
        row.transfer_id,
        row.session_id,
        manifest_bytes,
        server_items,
        crypto_opt,
        &settings,
        endpoint,
        &items,
    );
    Ok(())
}

async fn serve_send_session(endpoint: Endpoint, state: Arc<SendSessionState>) {
    let _awake = sleep_prevent::engage();
    loop {
        tokio::select! {
            _ = state.token.cancelled() => break,
            incoming = endpoint.accept() => {
                let Some(incoming) = incoming else {
                    break;
                };
                if state.revoked.load(Ordering::Acquire) {
                    break;
                }
                let state = state.clone();
                tokio::spawn(async move {
                    let Ok(accepting) = incoming.accept() else {
                        return;
                    };
                    let Ok(conn) = accepting.await else {
                        return;
                    };
                    handle_sender_connection(conn, state).await;
                });
            }
        }
    }
    let _ = tokio::time::timeout(Duration::from_millis(800), endpoint.close()).await;
    state.engine.chunk_pool.trim_to(16);
    state.engine.finish_send_session(&state.transfer_id);
}

async fn handle_sender_connection(conn: Connection, state: Arc<SendSessionState>) {
    let initial_mode = net_tune::classify_connection_mode(&conn);
    state.link_hints.set_mode(initial_mode);
    let mon_token = state.token.child_token();
    let mon_handle = PathMonitor::spawn(
        state.engine.clone(),
        state.transfer_id.clone(),
        state.endpoint.clone(),
        conn.clone(),
        state.link_hints.clone(),
        mon_token.clone(),
    );
    loop {
        let (send, recv) = tokio::select! {
            _ = state.token.cancelled() => break,
            res = conn.accept_bi() => match res {
                Ok(pair) => pair,
                Err(_) => break,
            }
        };
        let conn_clone = conn.clone();
        let state_clone = state.clone();
        tokio::spawn(async move {
            if let Err(err) = handle_wire_request(conn_clone, send, recv, state_clone).await {
                tracing::debug!("wire request ended: {err}");
            }
        });
    }
    mon_token.cancel();
    let _ = mon_handle.await;
}

async fn handle_wire_request(
    _conn: Connection,
    mut send: SendStream,
    mut recv: RecvStream,
    state: Arc<SendSessionState>,
) -> TossResult<()> {
    let req = read_request(&mut recv).await?;
    let handshake = req.handshake();
    if handshake.protocol_version != PROTOCOL_VERSION {
        write_ack(&mut send, Ack::err(WireStatus::ProtocolMismatch, 1)).await?;
        let _ = send.finish();
        return Ok(());
    }
    if handshake.session_id != state.session_id {
        write_ack(&mut send, Ack::err(WireStatus::InvalidSession, 0)).await?;
        let _ = send.finish();
        return Ok(());
    }
    if state.revoked.load(Ordering::Acquire) {
        write_ack(&mut send, Ack::err(WireStatus::Revoked, 0)).await?;
        let _ = send.finish();
        return Ok(());
    }
    if let Some(ref crypto) = state.crypto {
        if !crypto.verify_auth_proof(&handshake.auth_proof) {
            tokio::time::sleep(Duration::from_secs(1)).await;
            write_ack(&mut send, Ack::err(WireStatus::AuthFailed, 0)).await?;
            let _ = send.finish();
            return Ok(());
        }
    }

    match req {
        WireRequest::GetManifest(_) => {
            write_ack(&mut send, Ack::ok()).await?;
            write_frame(&mut send, &state.manifest_bytes).await?;
            let _ = send.finish();
        }
        WireRequest::VerifyChunk { resume, .. } => {
            let file_index = resume.file_index;
            let chunk_index = resume.verified_chunks;
            let Some(entry) = state.items.get(file_index as usize) else {
                write_ack(&mut send, Ack::err(WireStatus::OutOfRange, 0)).await?;
                let _ = send.finish();
                return Ok(());
            };
            let total_chunks = chunk_count_for_size(entry.size);
            if chunk_index >= total_chunks {
                write_ack(&mut send, Ack::err(WireStatus::OutOfRange, 0)).await?;
                let _ = send.finish();
                return Ok(());
            }
            let path = entry.source_path.clone();
            let size = entry.size;
            let crypto = state.crypto.clone();
            let payload_res = tokio::task::spawn_blocking(move || -> TossResult<Vec<u8>> {
                let offset = chunk_index.saturating_mul(CHUNK_SIZE as u64);
                let len = size.saturating_sub(offset).min(CHUNK_SIZE as u64) as usize;
                let fs_path = to_fs_path(&path);
                let mut file = File::open(&fs_path)?;
                file.seek(SeekFrom::Start(offset))?;
                let mut buf = vec![0u8; len];
                file.read_exact(&mut buf)?;
                let hash = *blake3::hash(&buf).as_bytes();
                if let Some(c) = crypto {
                    Ok(c.encrypt_verify_hash(file_index, chunk_index, &hash)?.to_vec())
                } else {
                    Ok(hash.to_vec())
                }
            })
            .await
            .map_err(TossError::engine)?;

            match payload_res {
                Ok(bytes) => {
                    write_ack(&mut send, Ack::ok()).await?;
                    write_frame(&mut send, &bytes).await?;
                }
                Err(_) => {
                    write_ack(&mut send, Ack::err(WireStatus::IoError, 0)).await?;
                }
            }
            let _ = send.finish();
        }
        WireRequest::GetRange {
            file_index,
            start_chunk,
            end_chunk,
            want_eof_hash,
            ..
        } => {
            let Some(entry) = state.items.get(file_index as usize) else {
                write_ack(&mut send, Ack::err(WireStatus::OutOfRange, 0)).await?;
                let _ = send.finish();
                return Ok(());
            };
            let total_chunks = chunk_count_for_size(entry.size);
            if start_chunk > end_chunk || end_chunk > total_chunks {
                write_ack(&mut send, Ack::err(WireStatus::OutOfRange, 0)).await?;
                let _ = send.finish();
                return Ok(());
            }
            write_ack(&mut send, Ack::ok()).await?;

            if start_chunk < end_chunk {
                struct OutChunk {
                    chunk_idx: u64,
                    plain_hash: [u8; 32],
                    tag_or_hash: [u8; 32],
                    flags: u8,
                    eof_hash: Option<Vec<u8>>,
                    len: usize,
                    buf: PooledBuf,
                }

                let (tx, mut rx) = tokio::sync::mpsc::channel::<TossResult<OutChunk>>(24);
                let path = entry.source_path.clone();
                let size = entry.size;
                let crypto = state.crypto.clone();
                let cancel = state.token.clone();
                let pool = state.engine.chunk_pool.clone();
                let inline_eof = want_eof_hash && start_chunk == 0 && end_chunk == total_chunks;

                let reader_task = tokio::task::spawn_blocking(move || {
                    let fs_path = to_fs_path(&path);
                    let mut file = match File::open(&fs_path) {
                        Ok(f) => f,
                        Err(err) => {
                            let _ = tx.blocking_send(Err(TossError::from(err)));
                            return;
                        }
                    };
                    let start_offset = start_chunk.saturating_mul(CHUNK_SIZE as u64);
                    if let Err(err) = file.seek(SeekFrom::Start(start_offset)) {
                        let _ = tx.blocking_send(Err(TossError::from(err)));
                        return;
                    }
                    let mut whole_hasher = if inline_eof {
                        Some(blake3::Hasher::new())
                    } else {
                        None
                    };
                    for chunk_idx in start_chunk..end_chunk {
                        if cancel.is_cancelled() {
                            return;
                        }
                        let offset = chunk_idx.saturating_mul(CHUNK_SIZE as u64);
                        let len = size.saturating_sub(offset).min(CHUNK_SIZE as u64) as usize;
                        let mut buf = pool.acquire_len(len);
                        if len > 0 {
                            if let Err(err) = file.read_exact(&mut buf[..len]) {
                                let _ = tx.blocking_send(Err(TossError::from(err)));
                                return;
                            }
                        }
                        let plain_hash = *blake3::hash(&buf[..len]).as_bytes();
                        if let Some(ref mut hasher) = whole_hasher {
                            hasher.update(&buf[..len]);
                        }
                        let is_final = chunk_idx + 1 == total_chunks;
                        let mut flags = 0u8;
                        let mut eof_hash = None;
                        if is_final {
                            if let Some(hasher) = whole_hasher.take() {
                                let digest = *hasher.finalize().as_bytes();
                                if let Some(ref c) = crypto {
                                    match c.encrypt_verify_hash(file_index, u64::MAX, &digest) {
                                        Ok(sealed) => {
                                            flags |= FRAME_FLAG_EOF_SEALED;
                                            eof_hash = Some(sealed.to_vec());
                                        }
                                        Err(err) => {
                                            let _ = tx.blocking_send(Err(err));
                                            return;
                                        }
                                    }
                                } else {
                                    flags |= FRAME_FLAG_EOF_PLAIN;
                                    eof_hash = Some(digest.to_vec());
                                }
                            }
                        }

                        let mut tag_or_hash = [0u8; 32];
                        if let Some(ref c) = crypto {
                            match c.encrypt_chunk_in_place(
                                file_index,
                                chunk_idx,
                                is_final,
                                &mut buf[..len],
                            ) {
                                Ok(tag) => tag_or_hash[..16].copy_from_slice(&tag),
                                Err(err) => {
                                    let _ = tx.blocking_send(Err(err));
                                    return;
                                }
                            }
                        } else {
                            tag_or_hash = plain_hash;
                        }

                        if tx
                            .blocking_send(Ok(OutChunk {
                                chunk_idx,
                                plain_hash,
                                tag_or_hash,
                                flags,
                                eof_hash,
                                len,
                                buf,
                            }))
                            .is_err()
                        {
                            return;
                        }
                    }
                });

                while let Some(chunk_res) = rx.recv().await {
                    while state.paused.load(Ordering::Acquire) {
                        if state.token.is_cancelled() || state.revoked.load(Ordering::Acquire) {
                            return Ok(());
                        }
                        tokio::select! {
                            _ = state.paused_notify.notified() => {}
                            _ = state.token.cancelled() => return Ok(()),
                        }
                    }
                    if state.token.is_cancelled() || state.revoked.load(Ordering::Acquire) {
                        break;
                    }
                    let chunk = chunk_res?;
                    if let Ok(mut hashes) = entry.chunk_hashes.lock() {
                        if let Some(slot) = hashes.get_mut(chunk.chunk_idx as usize) {
                            *slot = Some(chunk.plain_hash);
                        }
                    }
                    let payload_len = chunk.len as u64;
                    let frame = ParallelChunkFrame {
                        file_index,
                        chunk_index: chunk.chunk_idx,
                        flags: chunk.flags,
                        chunk_hash_or_tag: chunk.tag_or_hash,
                        eof_hash: chunk.eof_hash,
                    };
                    write_parallel_chunk_frame(&mut send, &frame, &chunk.buf[..chunk.len]).await?;
                    drop(chunk.buf);

                    #[cfg(test)]
                    if let Ok(mut log) = state.served_chunks_log.lock() {
                        log.push((file_index, chunk.chunk_idx));
                    }
                    #[cfg(test)]
                    {
                        let delay_ms = state.test_chunk_delay_ms.load(Ordering::Acquire);
                        if delay_ms > 0 {
                            tokio::select! {
                                _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
                                _ = state.token.cancelled() => break,
                            }
                        }
                    }

                    let mode = state.link_hints.mode();
                    let evt = if let Ok(mut prog) = state.progress.lock() {
                        prog.on_chunk_sent(file_index, payload_len, mode, false)
                    } else {
                        None
                    };
                    if let Some(payload) = evt {
                        state.link_hints.set_speed_bps(payload.speed_bps);
                        state.engine.emit_progress(payload);
                    }
                }
                let _ = reader_task.await;
            }
            let _ = send.finish();
        }
        WireRequest::VerifyFileEof { file_index, .. } => {
            let Some(entry) = state.items.get(file_index as usize) else {
                write_ack(&mut send, Ack::err(WireStatus::OutOfRange, 0)).await?;
                let _ = send.finish();
                return Ok(());
            };
            let total_chunks = chunk_count_for_size(entry.size) as usize;
            let cached = entry
                .chunk_hashes
                .lock()
                .map(|g| g.clone())
                .unwrap_or_else(|_| vec![None; total_chunks]);
            let path = entry.source_path.clone();
            let size = entry.size;
            let crypto = state.crypto.clone();

            let eof_res = tokio::task::spawn_blocking(move || -> TossResult<Vec<u8>> {
                let mut hashes = Vec::with_capacity(total_chunks);
                let mut file_opt: Option<File> = None;
                let mut buf = Vec::new();
                for idx in 0..total_chunks {
                    if let Some(Some(h)) = cached.get(idx) {
                        hashes.push(*h);
                    } else {
                        if file_opt.is_none() {
                            file_opt = Some(File::open(to_fs_path(&path))?);
                        }
                        let file = file_opt.as_mut().expect("opened");
                        let offset = (idx as u64).saturating_mul(CHUNK_SIZE as u64);
                        let len = size.saturating_sub(offset).min(CHUNK_SIZE as u64) as usize;
                        file.seek(SeekFrom::Start(offset))?;
                        buf.resize(len, 0);
                        if len > 0 {
                            file.read_exact(&mut buf[..len])?;
                        }
                        hashes.push(*blake3::hash(&buf[..len]).as_bytes());
                    }
                }
                let digest = compute_chunk_tree_eof(&hashes);
                if let Some(c) = crypto {
                    Ok(c.encrypt_verify_hash(file_index, u64::MAX, &digest)?.to_vec())
                } else {
                    Ok(digest.to_vec())
                }
            })
            .await
            .map_err(TossError::engine)?;

            match eof_res {
                Ok(bytes) => {
                    write_ack(&mut send, Ack::ok()).await?;
                    write_frame(&mut send, &bytes).await?;
                }
                Err(_) => {
                    write_ack(&mut send, Ack::err(WireStatus::IoError, 0)).await?;
                }
            }
            let _ = send.finish();
        }
        WireRequest::PackedStream(_) => {
            write_ack(&mut send, Ack::ok()).await?;
            let tiny_pool = BufferPool::new(TINY_FILE_THRESHOLD as usize, PACKED_READ_WINDOW);
            let mut out_buf = Vec::with_capacity(256 * 1024);
            loop {
                let batch = read_packed_batch_request(&mut recv).await?;
                if batch.file_indices.is_empty() {
                    break;
                }
                while state.paused.load(Ordering::Acquire) {
                    if state.token.is_cancelled() || state.revoked.load(Ordering::Acquire) {
                        return Ok(());
                    }
                    tokio::select! {
                        _ = state.paused_notify.notified() => {}
                        _ = state.token.cancelled() => return Ok(()),
                    }
                }
                if state.token.is_cancelled() || state.revoked.load(Ordering::Acquire) {
                    break;
                }

                struct PackedChunkOut {
                    file_index: u32,
                    status: WireStatus,
                    tag_or_hash: [u8; 32],
                    len: usize,
                    buf: Option<PooledBuf>,
                }

                let (tx, mut rx) = tokio::sync::mpsc::channel::<PackedChunkOut>(64);
                let state_cl = state.clone();
                let pool_cl = tiny_pool.clone();
                let cancel = state.token.clone();
                let batch_indices = batch.file_indices;
                let batch_len = batch_indices.len();

                let reader_task = tokio::task::spawn_blocking(move || {
                    let fail = |file_index: u32, status: WireStatus| PackedChunkOut {
                        file_index,
                        status,
                        tag_or_hash: [0u8; 32],
                        len: 0,
                        buf: None,
                    };
                    // Opening many tiny files one by one is dominated by per-open latency
                    // (antivirus scanning, NTFS metadata), so read a window of files in
                    // parallel and emit them in request order.
                    let read_one = |file_index: u32| -> PackedChunkOut {
                        let Some(entry) = state_cl.items.get(file_index as usize) else {
                            return fail(file_index, WireStatus::OutOfRange);
                        };
                        if entry.size > TINY_FILE_THRESHOLD {
                            return fail(file_index, WireStatus::OutOfRange);
                        }
                        let len = entry.size as usize;
                        let mut buf = pool_cl.acquire_len(len);
                        if len > 0 {
                            let fs_path = to_fs_path(&entry.source_path);
                            let read_res = File::open(&fs_path)
                                .and_then(|mut f| f.read_exact(&mut buf[..len]));
                            if read_res.is_err() {
                                return fail(file_index, WireStatus::IoError);
                            }
                        }
                        let mut tag_or_hash = [0u8; 32];
                        if let Some(ref c) = state_cl.crypto {
                            match c.encrypt_chunk_in_place(file_index, 0, true, &mut buf[..len]) {
                                Ok(tag) => tag_or_hash[..16].copy_from_slice(&tag),
                                Err(_) => return fail(file_index, WireStatus::IoError),
                            }
                        } else {
                            tag_or_hash = *blake3::hash(&buf[..len]).as_bytes();
                        }
                        PackedChunkOut {
                            file_index,
                            status: WireStatus::Ok,
                            tag_or_hash,
                            len,
                            buf: Some(buf),
                        }
                    };
                    for window in batch_indices.chunks(PACKED_READ_WINDOW) {
                        if cancel.is_cancelled() {
                            return;
                        }
                        let outs: Vec<PackedChunkOut> =
                            window.par_iter().map(|&idx| read_one(idx)).collect();
                        for out in outs {
                            if tx.blocking_send(out).is_err() {
                                return;
                            }
                        }
                    }
                });

                let mut sent_progress = Vec::with_capacity(batch_len);
                while let Some(item) = rx.recv().await {
                    if state.token.is_cancelled() || state.revoked.load(Ordering::Acquire) {
                        break;
                    }
                    out_buf.clear();
                    let push_item = |out: &mut Vec<u8>,
                                     prog: &mut Vec<(u32, u64)>,
                                     item: PackedChunkOut|
                     -> TossResult<()> {
                        let slice = item.buf.as_deref().map(|b| &b[..item.len]).unwrap_or(&[]);
                        protocol::append_packed_file_frame(
                            out,
                            item.status,
                            item.file_index,
                            &item.tag_or_hash,
                            slice,
                        )?;
                        if item.status == WireStatus::Ok {
                            prog.push((item.file_index, item.len as u64));
                            #[cfg(test)]
                            if let Ok(mut log) = state.served_chunks_log.lock() {
                                log.push((item.file_index, 0));
                            }
                        }
                        drop(item.buf);
                        Ok(())
                    };
                    push_item(&mut out_buf, &mut sent_progress, item)?;
                    while out_buf.len() < 256 * 1024 {
                        if state.token.is_cancelled() || state.revoked.load(Ordering::Acquire) {
                            break;
                        }
                        match rx.try_recv() {
                            Ok(next) => push_item(&mut out_buf, &mut sent_progress, next)?,
                            Err(_) => break,
                        }
                    }
                    if !out_buf.is_empty() {
                        send.write_all(&out_buf).await.map_err(|e| {
                            TossError::connection_failed(format!("write packed batch: {e}"))
                        })?;
                        out_buf.clear();
                    }
                }
                let _ = reader_task.await;

                if !sent_progress.is_empty() {
                    let mode = state.link_hints.mode();
                    let evt = if let Ok(mut prog) = state.progress.lock() {
                        prog.on_batch_sent(&sent_progress, mode)
                    } else {
                        None
                    };
                    if let Some(payload) = evt {
                        state.link_hints.set_speed_bps(payload.speed_bps);
                        state.engine.emit_progress(payload);
                    }
                }
            }
            let _ = send.finish();
        }
        WireRequest::ConfirmComplete(_) => {
            write_ack(&mut send, Ack::ok()).await?;
            let _ = send.finish();

            if !state.zero_trace {
                let total_bytes = state.items.iter().fold(0u64, |acc, i| acc.saturating_add(i.size));
                let _ = state
                    .engine
                    .db
                    .update_progress(&state.transfer_id, state.items.len(), total_bytes);
                let _ = state.engine.db.update_status(&state.transfer_id, ST_COMPLETED);
                let _ = state.engine.db.delete_send_resume(&state.transfer_id);
                let _ = state
                    .engine
                    .db
                    .set_items_status(&state.transfer_id, IT_COMPLETED);
            }

            let mode = state.link_hints.mode();
            if let Ok(mut prog) = state.progress.lock() {
                prog.sent_bytes = prog.total_bytes;
                prog.current_done = prog.current_size;
                if let Some(evt) = prog.build_event(true, mode, STATE_ACTIVE) {
                    state.engine.emit_progress(evt);
                }
            }

            if state.single_use {
                state.revoked.store(true, Ordering::Release);
                state.token.cancel();
                state.paused_notify.notify_waiters();
                state.engine.emit_done(&state.transfer_id, ST_COMPLETED, None);
            }
        }
    }
    Ok(())
}

/// Fails before any row is written when the disk cannot hold the transfer.
fn ensure_space(dir: &std::path::Path, bytes: u64) -> TossResult<()> {
    let available = fs4::available_space(dir).map_err(TossError::from)?;
    if available < bytes.saturating_add(32 * 1024 * 1024) {
        return Err(TossError::DiskFull);
    }
    Ok(())
}

pub async fn connect_to_peer(
    endpoint: &Endpoint,
    ticket: &TossTicket,
    lan_only: bool,
    force_local_test: bool,
    is_reconnect: bool,
) -> TossResult<Connection> {
    if lan_only && !force_local_test && ticket.addr.ip_addrs().next().is_none() && ticket.addr.relay_urls().next().is_some() {
        return Err(TossError::network_restricted(
            "local-network-only mode cannot connect to a relay-only ticket",
        ));
    }

    let timeout_secs = if force_local_test { 6 } else { 20 };
    let conn_res = tokio::time::timeout(
        Duration::from_secs(timeout_secs),
        endpoint.connect(ticket.addr.clone(), TOSS_ALPN),
    )
    .await;

    match conn_res {
        Ok(Ok(conn)) => Ok(conn),
        Ok(Err(err)) => {
            tracing::warn!("endpoint.connect failed: {err}");
            if is_reconnect {
                Err(TossError::connection_failed(err))
            } else {
                Err(TossError::SenderOffline)
            }
        }
        Err(_) => {
            tracing::warn!("endpoint.connect timed out after {timeout_secs}s");
            if is_reconnect {
                Err(TossError::connection_failed("connect timeout"))
            } else {
                Err(TossError::SenderOffline)
            }
        }
    }
}

async fn derive_session_crypto(
    ticket: &TossTicket,
    password: Option<String>,
) -> TossResult<Option<Arc<SessionCrypto>>> {
    if !ticket.locked {
        return Ok(None);
    }
    let pw = password.ok_or(TossError::PasswordRequired)?;
    let pw_zero = Zeroizing::new(pw);
    let sid = ticket.session_id;
    let salt = ticket.salt;
    let nonce = ticket.base_nonce;
    let derived = tokio::task::spawn_blocking(move || {
        SessionCrypto::derive_from_password(&pw_zero, sid, salt, nonce)
    })
    .await
    .map_err(TossError::engine)??;
    Ok(Some(Arc::new(derived)))
}

fn build_collection_preview(
    ticket_text: &str,
    ticket: &TossTicket,
    manifest: Manifest,
) -> TossResult<CollectionPreview> {
    if manifest.protocol_version != PROTOCOL_VERSION {
        return Err(TossError::protocol_mismatch(format!(
            "manifest version {} != {PROTOCOL_VERSION}",
            manifest.protocol_version
        )));
    }
    if manifest.items.is_empty() || manifest.items.len() > 200_000 {
        return Err(TossError::protocol_mismatch("empty or oversized manifest"));
    }

    let mut items = Vec::with_capacity(manifest.items.len());
    for m in manifest.items {
        security::sanitize_rel(&m.relative_path)?;
        items.push(FileMeta {
            file_index: Some(m.file_index),
            name: display_name(&m.relative_path),
            relative_path: m.relative_path,
            size: m.size,
            fingerprint: m.fingerprint,
        });
    }
    transfer::sort_file_metas(&mut items);

    let rel_refs: Vec<&str> = items.iter().map(|i| i.relative_path.as_str()).collect();
    let (resolved_display_name, resolved_extra_count, is_folder) =
        display::compute_display_from_rels(&rel_refs);

    let total_bytes: u64 = items
        .iter()
        .fold(0u64, |acc, item| acc.saturating_add(item.size));

    Ok(CollectionPreview {
        ticket: ticket_text.trim().to_string(),
        display_name: resolved_display_name,
        extra_count: resolved_extra_count,
        is_folder,
        total_files: items.len(),
        total_bytes,
        items,
        locked: ticket.locked,
        unlocked: true,
    })
}

async fn close_endpoint_cleanly(conn: Option<&Connection>, endpoint: &Endpoint) {
    if let Some(c) = conn {
        c.close(0u32.into(), b"done");
    }
    let _ = tokio::time::timeout(Duration::from_millis(500), endpoint.close()).await;
}

pub async fn preview_ticket(
    engine: &TossEngine,
    ticket_text: &str,
    password: Option<String>,
) -> TossResult<CollectionPreview> {
    let trimmed_ticket = ticket_text.trim().to_string();
    let ticket = TossTicket::decode(&trimmed_ticket)?;
    let trimmed_pw = password
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    if ticket.locked && trimmed_pw.is_none() {
        return Ok(CollectionPreview {
            ticket: trimmed_ticket,
            display_name: String::new(),
            extra_count: 0,
            is_folder: false,
            total_files: 0,
            total_bytes: 0,
            items: Vec::new(),
            locked: true,
            unlocked: false,
        });
    }

    let crypto_opt = derive_session_crypto(&ticket, trimmed_pw).await?;
    let settings = engine.db.settings()?;
    let custom_relay = if settings.custom_relay_url.trim().is_empty() {
        None
    } else {
        Some(settings.custom_relay_url.as_str())
    };
    let endpoint = net_tune::bind_ephemeral_endpoint(
        settings.lan_only,
        custom_relay,
        engine.force_local_test,
        Vec::new(),
    )
    .await?;

    let res = connect_and_fetch_manifest_over_endpoint(
        &endpoint,
        &ticket,
        crypto_opt.as_deref(),
        settings.lan_only,
        engine.force_local_test,
    )
    .await;
    let (conn, manifest) = match res {
        Ok(pair) => pair,
        Err(err) => {
            close_endpoint_cleanly(None, &endpoint).await;
            return Err(err);
        }
    };

    let preview = match build_collection_preview(&trimmed_ticket, &ticket, manifest) {
        Ok(p) => p,
        Err(err) => {
            close_endpoint_cleanly(Some(&conn), &endpoint).await;
            return Err(err);
        }
    };
    engine.cache_preview(
        trimmed_ticket,
        crypto_opt.as_deref().map(SessionCrypto::auth_proof),
        preview.clone(),
        Some((endpoint, conn)),
    );
    Ok(preview)
}

pub async fn fetch_manifest_on_connection(
    conn: &Connection,
    ticket: &TossTicket,
    crypto: Option<&SessionCrypto>,
) -> TossResult<Manifest> {
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| TossError::connection_failed(format!("open manifest bi: {e}")))?;
    let auth_proof = crypto.map(SessionCrypto::auth_proof).unwrap_or([0u8; 32]);
    write_request(
        &mut send,
        &WireRequest::GetManifest(Handshake::new(ticket.session_id, auth_proof, 0)),
    )
    .await?;
    let _ = send.finish();

    let ack = read_ack(&mut recv).await?;
    if ack.status != WireStatus::Ok {
        return Err(ack.status.into_error());
    }
    let raw = protocol::read_frame(&mut recv, MAX_MANIFEST_FRAME_LEN).await?;
    let plain = if let Some(c) = crypto {
        c.decrypt_manifest(&raw)?
    } else {
        raw
    };
    let manifest: Manifest = postcard::from_bytes(&plain)
        .map_err(|e| TossError::protocol_mismatch(format!("manifest decode: {e}")))?;
    Ok(manifest)
}

pub async fn connect_and_fetch_manifest_over_endpoint(
    endpoint: &Endpoint,
    ticket: &TossTicket,
    crypto: Option<&SessionCrypto>,
    lan_only: bool,
    force_local_test: bool,
) -> TossResult<(Connection, Manifest)> {
    let conn = connect_to_peer(endpoint, ticket, lan_only, force_local_test, false).await?;
    match fetch_manifest_on_connection(&conn, ticket, crypto).await {
        Ok(manifest) => Ok((conn, manifest)),
        Err(err) => {
            conn.close(0u32.into(), b"manifest-err");
            Err(err)
        }
    }
}

pub async fn fetch_manifest_over_endpoint(
    endpoint: &Endpoint,
    ticket: &TossTicket,
    crypto: Option<&SessionCrypto>,
    lan_only: bool,
    force_local_test: bool,
) -> TossResult<Manifest> {
    let (conn, manifest) =
        connect_and_fetch_manifest_over_endpoint(endpoint, ticket, crypto, lan_only, force_local_test)
            .await?;
    conn.close(0u32.into(), b"done");
    Ok(manifest)
}

pub async fn start_receive(
    engine: &Arc<TossEngine>,
    ticket_text: String,
    target_dir: String,
    transfer_id: Option<String>,
    password: Option<String>,
) -> TossResult<String> {
    let dir = PathBuf::from(target_dir.trim());
    if !dir.is_dir() || security::is_reparse_or_symlink(&dir) {
        return Err(TossError::UnsafePath);
    }

    let settings = engine.db.settings()?;
    let trimmed_pw = password
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let (id, ticket, items, crypto_opt, initial_conn) = if let Some(existing) = transfer_id {
        if engine.is_receive_active(&existing) {
            return Ok(existing);
        }
        let record = engine.db.transfer(&existing)?.ok_or(TossError::FileNotFound)?;
        if record.direction != DIR_RECEIVE {
            return Err(TossError::UnsafePath);
        }
        if record.status == ST_COMPLETED {
            let _ = engine.db.mark_completed_if_done(&existing);
            return Ok(existing);
        }
        let active_ticket_text = if ticket_text.trim().is_empty() {
            record.ticket.clone()
        } else {
            ticket_text.trim().to_string()
        };
        let ticket = TossTicket::decode(&active_ticket_text)?;
        let items = engine.db.items(&existing)?;
        if items.is_empty() {
            return Err(TossError::FileNotFound);
        }
        let crypto_opt = derive_session_crypto(&ticket, trimmed_pw).await?;

        let pending: u64 = items
            .iter()
            .filter(|item| item.status != IT_COMPLETED)
            .fold(0u64, |acc, item| {
                acc.saturating_add(item.size.saturating_sub(item.verified_bytes))
            });
        ensure_space(&dir, pending)?;
        if !settings.zero_trace {
            engine.db.update_status(&existing, ST_IN_PROGRESS)?;
        }
        (existing, ticket, items, crypto_opt, None)
    } else {
        let trimmed_ticket = ticket_text.trim().to_string();
        let ticket = TossTicket::decode(&trimmed_ticket)?;
        if ticket.locked && trimmed_pw.is_none() {
            return Err(TossError::PasswordRequired);
        }
        let crypto_opt = derive_session_crypto(&ticket, trimmed_pw).await?;
        let auth_proof = crypto_opt.as_deref().map(SessionCrypto::auth_proof);

        let (preview, mut initial_conn) =
            if let Some((cached, cached_conn)) = engine.take_cached_preview(&trimmed_ticket, auth_proof) {
                (cached, cached_conn)
            } else {
                let custom_relay = if settings.custom_relay_url.trim().is_empty() {
                    None
                } else {
                    Some(settings.custom_relay_url.as_str())
                };
                let endpoint = net_tune::bind_ephemeral_endpoint(
                    settings.lan_only,
                    custom_relay,
                    engine.force_local_test,
                    Vec::new(),
                )
                .await?;
                let conn = match connect_to_peer(
                    &endpoint,
                    &ticket,
                    settings.lan_only,
                    engine.force_local_test,
                    false,
                )
                .await
                {
                    Ok(c) => c,
                    Err(err) => {
                        close_endpoint_cleanly(None, &endpoint).await;
                        return Err(err);
                    }
                };
                let manifest =
                    match fetch_manifest_on_connection(&conn, &ticket, crypto_opt.as_deref()).await
                    {
                        Ok(m) => m,
                        Err(err) => {
                            close_endpoint_cleanly(Some(&conn), &endpoint).await;
                            return Err(err);
                        }
                    };
                let preview = match build_collection_preview(&trimmed_ticket, &ticket, manifest) {
                    Ok(p) => p,
                    Err(err) => {
                        close_endpoint_cleanly(Some(&conn), &endpoint).await;
                        return Err(err);
                    }
                };
                (preview, Some((endpoint, conn)))
            };

        if let Err(err) = ensure_space(&dir, preview.total_bytes) {
            if let Some((ep, conn)) = initial_conn.take() {
                close_endpoint_cleanly(Some(&conn), &ep).await;
            }
            return Err(err);
        }
        let id = Uuid::new_v4().to_string();
        let salt_hex = if ticket.locked {
            HEXUPPER.encode(&ticket.salt)
        } else {
            String::new()
        };
        let nonce_hex = if ticket.locked {
            HEXUPPER.encode(&ticket.base_nonce)
        } else {
            String::new()
        };

        let items: Vec<ItemRow> = if !settings.zero_trace {
            let record = TransferRow {
                id: id.clone(),
                direction: DIR_RECEIVE.to_string(),
                status: ST_IN_PROGRESS.to_string(),
                ticket: preview.ticket.clone(),
                display_name: preview.display_name.clone(),
                extra_count: preview.extra_count,
                is_folder: preview.is_folder,
                source_path: Some(dir.to_string_lossy().to_string()),
                created_at: now_secs(),
                total_files: preview.total_files,
                completed_files: 0,
                total_bytes: preview.total_bytes,
                bytes_transferred: 0,
                target_dir: Some(dir.to_string_lossy().to_string()),
                locked: ticket.locked,
                owner_instance: engine.instance_id.clone(),
            };
            let db_res = engine
                .db
                .insert_transfer(&record)
                .and_then(|()| {
                    engine.db.insert_items_full(
                        &id,
                        &preview.items,
                        None,
                        &salt_hex,
                        &nonce_hex,
                        IT_PENDING,
                    )
                })
                .and_then(|()| engine.db.items(&id));
            match db_res {
                Ok(rows) => rows,
                Err(err) => {
                    if let Some((ep, conn)) = initial_conn.take() {
                        close_endpoint_cleanly(Some(&conn), &ep).await;
                    }
                    return Err(err);
                }
            }
        } else {
            preview
                .items
                .iter()
                .enumerate()
                .map(|(idx, m)| ItemRow {
                    file_index: m.file_index.map(i64::from).unwrap_or(idx as i64),
                    file_name: m.name.clone(),
                    relative_path: m.relative_path.clone(),
                    fingerprint: m.fingerprint.clone(),
                    hash: String::new(),
                    size: m.size,
                    verified_bytes: 0,
                    chunk_size: CHUNK_SIZE as u64,
                    last_chunk_hash: String::new(),
                    enc_salt: salt_hex.clone(),
                    enc_base_nonce: nonce_hex.clone(),
                    part_path: String::new(),
                    final_path: String::new(),
                    source_path: String::new(),
                    status: IT_PENDING.to_string(),
                })
                .collect()
        };
        (id, ticket, items, crypto_opt, initial_conn)
    };

    let token = CancellationToken::new();
    let stop_reason = Arc::new(std::sync::atomic::AtomicU8::new(STOP_NONE));
    let engine_clone = engine.clone();
    let id_clone = id.clone();
    let task_token = token.clone();
    let task_reason = stop_reason.clone();
    let task_dir = dir.clone();
    let custom_relay = if settings.custom_relay_url.trim().is_empty() {
        None
    } else {
        Some(settings.custom_relay_url)
    };

    let handle = tokio::spawn(async move {
        transfer::run_receive(
            engine_clone,
            id_clone,
            ticket,
            crypto_opt,
            task_dir,
            items,
            settings.lan_only,
            custom_relay,
            settings.zero_trace,
            initial_conn,
            task_token,
            task_reason,
        )
        .await;
    });
    engine.register_receive_task(id.clone(), token, stop_reason, handle);
    Ok(id)
}

pub async fn pause_transfer(engine: &TossEngine, transfer_id: &str) -> TossResult<()> {
    if engine.stop_receive_task(transfer_id, STOP_PAUSE) {
        return Ok(());
    }

    let paused_evt = {
        let sessions = match engine.send_sessions.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Some(session) = sessions.get(transfer_id) {
            session.paused.store(true, Ordering::Release);
            let evt = session
                .progress
                .lock()
                .ok()
                .and_then(|mut prog| prog.build_event(true, session.link_hints.mode(), STATE_PAUSED));
            Some(evt)
        } else {
            None
        }
    };
    if let Some(maybe_evt) = paused_evt {
        if let Some(evt) = maybe_evt {
            engine.emit_progress(evt);
        }
        return Ok(());
    }

    let record = engine
        .db
        .transfer(transfer_id)?
        .ok_or(TossError::FileNotFound)?;
    if record.direction == DIR_RECEIVE {
        engine.db.mark_interrupted(transfer_id)?;
        engine.db.update_status(transfer_id, ST_PAUSED)?;
    }
    Ok(())
}

pub async fn resume_send(engine: &Arc<TossEngine>, transfer_id: &str) -> TossResult<()> {
    let resumed_evt = {
        let sessions = match engine.send_sessions.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Some(session) = sessions.get(transfer_id) {
            session.paused.store(false, Ordering::Release);
            session.paused_notify.notify_waiters();
            let evt = session
                .progress
                .lock()
                .ok()
                .and_then(|mut prog| prog.build_event(true, session.link_hints.mode(), STATE_ACTIVE));
            Some(evt)
        } else {
            None
        }
    };
    let Some(maybe_evt) = resumed_evt else {
        // The share is not live (the app was closed): bring it back online from disk.
        let row = engine
            .db
            .resumable_sends()?
            .into_iter()
            .find(|r| r.transfer_id == transfer_id)
            .ok_or(TossError::FileNotFound)?;
        return restore_one_send(engine, row).await;
    };
    if let Some(evt) = maybe_evt {
        engine.emit_progress(evt);
    }
    Ok(())
}

pub async fn cancel(engine: &TossEngine, transfer_id: &str) -> TossResult<()> {
    if engine.stop_receive_task(transfer_id, STOP_CANCEL) {
        return Ok(());
    }

    let send_session_ep = {
        let sessions = match engine.send_sessions.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Some(session) = sessions.get(transfer_id) {
            session.revoked.store(true, Ordering::Release);
            session.token.cancel();
            session.paused_notify.notify_waiters();
            Some(session.endpoint.clone())
        } else {
            None
        }
    };
    let _ = engine.db.delete_send_resume(transfer_id);
    if let Some(ep) = send_session_ep {
        let _ = tokio::time::timeout(Duration::from_millis(600), ep.close()).await;
        if let Ok(Some(record)) = engine.db.transfer(transfer_id) {
            if record.status != ST_COMPLETED {
                let _ = engine.db.update_status(transfer_id, ST_CANCELED);
            }
        }
        engine.emit_done(transfer_id, ST_CANCELED, None);
        return Ok(());
    }

    let record = engine
        .db
        .transfer(transfer_id)?
        .ok_or(TossError::FileNotFound)?;
    if record.direction == DIR_SEND {
        if record.status != ST_COMPLETED {
            engine.db.update_status(transfer_id, ST_CANCELED)?;
        }
        engine.emit_done(transfer_id, ST_CANCELED, None);
    } else {
        if let Ok(items) = engine.db.items(transfer_id) {
            for item in items {
                if item.status != IT_COMPLETED && !item.part_path.is_empty() {
                    let _ = tokio::fs::remove_file(to_fs_path(&PathBuf::from(&item.part_path))).await;
                }
            }
        }
        engine.db.mark_interrupted(transfer_id)?;
        engine.db.update_status(transfer_id, ST_CANCELED)?;
        engine.emit_done(transfer_id, ST_CANCELED, record.target_dir);
    }
    Ok(())
}

pub fn get_transfer_preview(
    engine: &TossEngine,
    transfer_id: &str,
) -> TossResult<CollectionPreview> {
    let record = engine
        .db
        .transfer(transfer_id)?
        .ok_or(TossError::FileNotFound)?;
    let items: Vec<FileMeta> = engine
        .db
        .items(transfer_id)?
        .into_iter()
        .map(|row| FileMeta {
            file_index: u32::try_from(row.file_index).ok(),
            name: row.file_name,
            relative_path: row.relative_path,
            size: row.size,
            fingerprint: row.fingerprint,
        })
        .collect();
    let (display_name, extra_count, is_folder) = if !record.display_name.trim().is_empty() {
        (record.display_name, record.extra_count, record.is_folder)
    } else {
        let rels: Vec<&str> = items.iter().map(|i| i.relative_path.as_str()).collect();
        display::compute_display_from_rels(&rels)
    };
    Ok(CollectionPreview {
        ticket: record.ticket,
        display_name,
        extra_count,
        is_folder,
        total_files: record.total_files,
        total_bytes: record.total_bytes,
        items,
        locked: record.locked,
        unlocked: !record.locked,
    })
}

pub fn archive(engine: &TossEngine, query: Option<&str>) -> TossResult<Vec<ArchiveRecord>> {
    engine.db.archive(query)
}
