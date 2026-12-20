use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::core::{
    db::{Db, TransferRow},
    error::{TossError, TossResult},
    sleep_prevent, CollectionPreview, EventSink, FileMeta, FileReadyEvent, ProgressEvent,
    SendSession, DIR_RECEIVE, DIR_SEND, IT_PENDING, STATE_ACTIVE, ST_CANCELED, ST_COMPLETED,
    ST_IN_PROGRESS, ST_PAUSED,
};

const DB_BATCH_FLUSH_INTERVAL: Duration = Duration::from_millis(500);
const DB_BATCH_FLUSH_COUNT: usize = 100;

enum CompletionBatchMsg {
    Item((String, String, u64, String)),
    Flush(oneshot::Sender<()>),
}

/// Batches `mark_items_completed_batch` SQLite WAL updates off the Tokio async thread
/// (every 500ms or 100 items) instead of committing 1 synchronous transaction per file.
#[derive(Clone)]
struct CompletionBatcher {
    tx: mpsc::UnboundedSender<CompletionBatchMsg>,
}

async fn flush_batch(
    db: Arc<Db>,
    tid: String,
    buf: &mut Vec<(String, String, u64, String)>,
) {
    if buf.is_empty() {
        return;
    }
    let batch = std::mem::take(buf);
    let _ = tokio::task::spawn_blocking(move || {
        let _ = db.mark_items_completed_batch(&tid, &batch);
    })
    .await;
}

impl CompletionBatcher {
    fn spawn(db: Arc<Db>, transfer_id: String) -> (Self, tokio::task::JoinHandle<()>) {
        let (tx, mut rx) = mpsc::unbounded_channel::<CompletionBatchMsg>();
        let handle = tokio::spawn(async move {
            let mut pending: Vec<(String, String, u64, String)> =
                Vec::with_capacity(DB_BATCH_FLUSH_COUNT);
            let mut ticker = tokio::time::interval(DB_BATCH_FLUSH_INTERVAL);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                tokio::select! {
                    msg = rx.recv() => {
                        match msg {
                            Some(CompletionBatchMsg::Item(item)) => {
                                pending.push(item);
                                if pending.len() >= DB_BATCH_FLUSH_COUNT {
                                    flush_batch(db.clone(), transfer_id.clone(), &mut pending).await;
                                }
                            }
                            Some(CompletionBatchMsg::Flush(reply)) => {
                                flush_batch(db.clone(), transfer_id.clone(), &mut pending).await;
                                let _ = reply.send(());
                            }
                            None => {
                                flush_batch(db.clone(), transfer_id.clone(), &mut pending).await;
                                break;
                            }
                        }
                    }
                    _ = ticker.tick() => {
                        flush_batch(db.clone(), transfer_id.clone(), &mut pending).await;
                    }
                }
            }
        });
        (Self { tx }, handle)
    }

    fn record(&self, relative_path: String, full_path: String, size: u64) {
        let _ = self
            .tx
            .send(CompletionBatchMsg::Item((relative_path, full_path, size, String::new())));
    }

    async fn flush(&self) {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self.tx.send(CompletionBatchMsg::Flush(reply_tx)).is_ok() {
            let _ = reply_rx.await;
        }
    }
}

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn map_v2_err(err: toss_core::TossError) -> TossError {
    match err {
        toss_core::TossError::InvalidTicket => TossError::InvalidTicket,
        toss_core::TossError::InvalidRelayUrl => TossError::InvalidRelayUrl,
        toss_core::TossError::NoFiles => TossError::NoFiles,
        toss_core::TossError::FileNotFound(_) => TossError::FileNotFound,
        toss_core::TossError::UnsafePath(_) => TossError::UnsafePath,
        toss_core::TossError::PasswordRequired => TossError::PasswordRequired,
        toss_core::TossError::WrongPassword => TossError::WrongPassword,
        toss_core::TossError::ProtocolMismatch(m) => TossError::ProtocolMismatch(m),
        toss_core::TossError::ConnectionFailed(m) => TossError::ConnectionFailed(m),
        toss_core::TossError::SenderOffline => TossError::SenderOffline,
        toss_core::TossError::ChunkCorrupted {
            file_id,
            chunk_index,
        } => TossError::ChunkCorrupted(format!("file {file_id} chunk {chunk_index}")),
        toss_core::TossError::FileCorrupted { file_id } => {
            TossError::ChunkCorrupted(format!("file {file_id}"))
        }
        toss_core::TossError::DiskFull { .. } => TossError::DiskFull,
        toss_core::TossError::Io(e) => TossError::DiskError(e.to_string()),
        toss_core::TossError::Db(e) => TossError::DbError(e.to_string()),
        toss_core::TossError::Codec(m) => TossError::ProtocolMismatch(m),
        toss_core::TossError::Canceled => TossError::Canceled,
        toss_core::TossError::TaskJoin(m) | toss_core::TossError::Engine(m) => {
            TossError::Engine(m)
        }
    }
}

fn map_manifest_items(manifest: &toss_core::Manifest) -> Vec<FileMeta> {
    manifest
        .files
        .iter()
        .map(|f| {
            let name = f
                .relative_path
                .rsplit('/')
                .next()
                .unwrap_or(&f.relative_path)
                .to_string();
            FileMeta {
                file_index: Some(f.file_id),
                name,
                relative_path: f.relative_path.clone(),
                size: f.size,
                fingerprint: String::new(),
            }
        })
        .collect()
}

struct BridgeEventSink {
    sink: Arc<dyn EventSink>,
    completion_batcher: Option<CompletionBatcher>,
    display_name: String,
    /// Root folder of an incoming receive (Android publishes finished files to Downloads).
    #[cfg_attr(not(target_os = "android"), allow(dead_code))]
    receive_root: Option<PathBuf>,
}

impl toss_core::TransferEvents for BridgeEventSink {
    fn on_progress(&self, event: toss_core::ProgressEvent) {
        let is_relay = event.connection_type == "RELAY";
        let mode = match event.connection_type.as_str() {
            "LAN" => "LOCAL",
            "RELAY" => "RELAY",
            _ => "DIRECT",
        };
        let file_percent = if event.total_bytes > 0 {
            ((event.bytes_done as f64 / event.total_bytes as f64) * 100.0).clamp(0.0, 100.0)
        } else {
            100.0
        };
        self.sink.emit_progress(ProgressEvent {
            transfer_id: event.transfer_id,
            current_file: self.display_name.clone(),
            file_index: event.files_done.max(1).min(event.total_files.max(1)),
            total_files: event.total_files,
            file_percent,
            bytes_done: event.bytes_done,
            total_bytes: event.total_bytes,
            speed_bps: event.speed_bps,
            is_relay,
            connection_mode: mode.to_string(),
            state: STATE_ACTIVE.to_string(),
            rtt_ms: event.rtt_ms,
        });
    }

    fn on_file_ready(&self, event: toss_core::FileReadyEvent) {
        let file_name = event
            .relative_path
            .rsplit('/')
            .next()
            .unwrap_or(&event.relative_path)
            .to_string();
        if let Some(ref batcher) = self.completion_batcher {
            batcher.record(event.relative_path.clone(), event.full_path.clone(), event.size);
        }
        #[cfg(target_os = "android")]
        if let Some(ref root) = self.receive_root {
            let root = root.clone();
            let full = PathBuf::from(&event.full_path);
            tokio::task::spawn_blocking(move || {
                crate::mobile::publish_received_file(&root, &full);
            });
        }
        self.sink.emit_file_ready(FileReadyEvent {
            transfer_id: event.transfer_id,
            file_name,
            relative_path: event.relative_path,
            full_path: event.full_path,
            index: event.file_id as usize,
        });
    }
}

struct ManagedSender {
    active: toss_core::ActiveSender,
    // Keeps Windows 1ms timer resolution (timeBeginPeriod(1)) & sleep inhibition active while sending.
    _sleep_guard: sleep_prevent::SleepGuard,
}

struct CachedV2Preview {
    ticket: String,
    password: String,
    manifest: toss_core::Manifest,
    endpoint: iroh::Endpoint,
    connection: iroh::endpoint::Connection,
    cached_at: std::time::Instant,
}

/// Bridge connecting Toss Desktop's Tauri IPC layer to the shared `toss-core` v2 Turbo crate.
pub struct TossV2Bridge {
    archive: toss_core::ArchiveStore,
    senders: Mutex<HashMap<String, ManagedSender>>,
    receivers: Arc<Mutex<HashMap<String, CancellationToken>>>,
    preview_cache: Mutex<Option<CachedV2Preview>>,
}

impl TossV2Bridge {
    pub fn init(data_dir: &std::path::Path) -> TossResult<Self> {
        let archive = toss_core::ArchiveStore::open(&data_dir.join("toss_v2_archive.db"))
            .map_err(map_v2_err)?;
        Ok(Self {
            archive,
            senders: Mutex::new(HashMap::new()),
            receivers: Arc::new(Mutex::new(HashMap::new())),
            preview_cache: Mutex::new(None),
        })
    }

    /// Closes a cached preview connection off the critical path.
    fn discard_cached_preview(&self, entry: Option<CachedV2Preview>) {
        if let Some(old) = entry {
            tokio::spawn(async move {
                old.connection.close(0u32.into(), b"preview-drop");
                old.endpoint.close().await;
            });
        }
    }

    fn close_stale_cached_preview(&self) {
        let stale = {
            let mut g = match self.preview_cache.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            if g.as_ref()
                .is_some_and(|c| c.cached_at.elapsed() >= Duration::from_secs(60))
            {
                g.take()
            } else {
                None
            }
        };
        self.discard_cached_preview(stale);
    }

    fn take_cached_preview(
        &self,
        ticket: &str,
        password: &str,
    ) -> Option<toss_core::PreconnectedReceive> {
        let trimmed = ticket.trim();
        let mut g = match self.preview_cache.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let matches = g.as_ref().is_some_and(|c| {
            c.ticket == trimmed
                && c.password == password
                && c.cached_at.elapsed() < Duration::from_secs(60)
        });
        if !matches {
            return None;
        }
        g.take().map(|c| toss_core::PreconnectedReceive {
            endpoint: c.endpoint,
            connection: c.connection,
            manifest: c.manifest,
        })
    }

    fn net_config(db: &Db, force_local_test: bool) -> toss_core::NetConfig {
        let (lan_only, custom_relay_url) = match db.settings() {
            Ok(s) => {
                let relay = if s.custom_relay_url.trim().is_empty() {
                    None
                } else {
                    Some(s.custom_relay_url)
                };
                (s.lan_only, relay)
            }
            Err(_) => (false, None),
        };
        toss_core::NetConfig {
            lan_only,
            custom_relay_url,
            loopback_only: force_local_test,
        }
    }

    pub async fn start_send(
        &self,
        db: &Arc<Db>,
        sink: &Arc<dyn EventSink>,
        instance_id: &str,
        force_local_test: bool,
        paths: Vec<String>,
        password: Option<String>,
    ) -> TossResult<SendSession> {
        let path_bufs: Vec<PathBuf> = paths
            .iter()
            .map(|p| p.trim())
            .filter(|p| !p.is_empty())
            .map(PathBuf::from)
            .collect();
        if path_bufs.is_empty() {
            return Err(TossError::NoFiles);
        }

        let settings = db.settings()?;
        let net_cfg = Self::net_config(db, force_local_test);
        let initial_name = path_bufs[0]
            .file_name()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_default();
        let locked = password.as_deref().is_some_and(|p| !p.trim().is_empty());

        let events = Arc::new(BridgeEventSink {
            sink: sink.clone(),
            completion_batcher: None,
            display_name: initial_name,
            receive_root: None,
        });

        let sleep_guard = sleep_prevent::engage();
        let active = toss_core::start_send(path_bufs.clone(), password, net_cfg, events)
            .await
            .map_err(map_v2_err)?;

        let transfer_id = active.transfer_id.clone();
        let ticket = active.ticket.clone();
        let manifest = active.manifest.clone();
        let items = map_manifest_items(&manifest);
        let extra_count = if manifest.is_folder {
            0
        } else {
            paths.len().saturating_sub(1)
        };
        let display_name = if manifest.display_name.is_empty() {
            path_bufs
                .first()
                .and_then(|p| p.file_name())
                .map(|s| s.to_string_lossy().to_string())
                .unwrap_or_default()
        } else {
            manifest.display_name.clone()
        };

        if !settings.zero_trace {
            let db_cl = db.clone();
            let row = TransferRow {
                id: transfer_id.clone(),
                direction: DIR_SEND.to_string(),
                status: ST_IN_PROGRESS.to_string(),
                ticket: ticket.clone(),
                display_name: display_name.clone(),
                extra_count,
                is_folder: manifest.is_folder,
                source_path: path_bufs.first().map(|p| p.to_string_lossy().to_string()),
                created_at: now_epoch_ms(),
                total_files: manifest.total_files,
                completed_files: 0,
                total_bytes: manifest.total_bytes,
                bytes_transferred: 0,
                target_dir: None,
                locked,
                owner_instance: instance_id.to_string(),
            };
            let items_cl = items.clone();
            let tid_cl = transfer_id.clone();
            let _ = tokio::task::spawn_blocking(move || {
                let _ = db_cl.insert_transfer(&row);
                let _ = db_cl.insert_items_full(&tid_cl, &items_cl, None, "", "", IT_PENDING);
            })
            .await;
        }

        let managed = ManagedSender {
            active,
            _sleep_guard: sleep_guard,
        };
        if let Ok(mut g) = self.senders.lock() {
            g.insert(transfer_id.clone(), managed);
        } else if let Err(p) = self.senders.lock() {
            p.into_inner().insert(transfer_id.clone(), managed);
        }

        Ok(SendSession {
            transfer_id,
            ticket,
            display_name,
            extra_count,
            is_folder: manifest.is_folder,
            total_files: manifest.total_files,
            total_bytes: manifest.total_bytes,
            items,
            locked,
            lan_only: settings.lan_only,
        })
    }

    pub async fn preview_ticket(
        &self,
        db: &Db,
        force_local_test: bool,
        ticket: &str,
        password: Option<&str>,
    ) -> TossResult<CollectionPreview> {
        let decoded = toss_core::TossTicket::decode(ticket).map_err(map_v2_err)?;
        let net_cfg = Self::net_config(db, force_local_test);
        self.close_stale_cached_preview();
        // Keep the endpoint + connection alive so start_receive reuses it instead of
        // reconnecting (no second bind/handshake/hole-punch wait).
        let manifest = match toss_core::preview_ticket_connection(ticket, password, net_cfg)
            .await
        {
            Ok((manifest, endpoint, connection)) => {
                let entry = CachedV2Preview {
                    ticket: ticket.trim().to_string(),
                    password: password.unwrap_or("").trim().to_string(),
                    manifest: manifest.clone(),
                    endpoint,
                    connection,
                    cached_at: std::time::Instant::now(),
                };
                let prev = {
                    let mut g = match self.preview_cache.lock() {
                        Ok(g) => g,
                        Err(p) => p.into_inner(),
                    };
                    g.replace(entry)
                };
                self.discard_cached_preview(prev);
                manifest
            }
            Err(e) => return Err(map_v2_err(e)),
        };

        let items = map_manifest_items(&manifest);
        Ok(CollectionPreview {
            ticket: ticket.trim().to_string(),
            display_name: manifest.display_name,
            extra_count: 0,
            is_folder: manifest.is_folder,
            total_files: manifest.total_files,
            total_bytes: manifest.total_bytes,
            items,
            locked: decoded.locked,
            unlocked: true,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn start_receive(
        &self,
        db: Arc<Db>,
        sink: Arc<dyn EventSink>,
        instance_id: String,
        force_local_test: bool,
        ticket: String,
        target_dir: String,
        transfer_id: Option<String>,
        password: Option<String>,
    ) -> TossResult<String> {
        let tid = transfer_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let settings = db.settings()?;
        let net_cfg = Self::net_config(&db, force_local_test);
        let decoded = toss_core::TossTicket::decode(&ticket).map_err(map_v2_err)?;
        let pw_key = password.as_deref().unwrap_or("").trim().to_string();
        let preconnected = self.take_cached_preview(&ticket, &pw_key);
        self.close_stale_cached_preview();

        let target_path = PathBuf::from(target_dir.trim());
        std::fs::create_dir_all(&target_path)?;

        let cancel = CancellationToken::new();
        {
            let mut g = match self.receivers.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            g.insert(tid.clone(), cancel.clone());
        }

        if !settings.zero_trace {
            let _ = db.insert_transfer(&TransferRow {
                id: tid.clone(),
                direction: DIR_RECEIVE.to_string(),
                status: ST_IN_PROGRESS.to_string(),
                ticket: ticket.trim().to_string(),
                display_name: String::new(),
                extra_count: 0,
                is_folder: false,
                source_path: None,
                created_at: now_epoch_ms(),
                total_files: 0,
                completed_files: 0,
                total_bytes: 0,
                bytes_transferred: 0,
                target_dir: Some(target_dir.trim().to_string()),
                locked: decoded.locked,
                owner_instance: instance_id,
            });
        }

        let (completion_batcher, batcher_handle) = if !settings.zero_trace {
            let (b, h) = CompletionBatcher::spawn(db.clone(), tid.clone());
            (Some(b), Some(h))
        } else {
            (None, None)
        };

        let events = Arc::new(BridgeEventSink {
            sink: sink.clone(),
            completion_batcher: completion_batcher.clone(),
            display_name: String::new(),
            receive_root: Some(target_path.clone()),
        });
        let archive = self.archive.clone();
        let receivers_map = self.receivers.clone();
        let tid_task = tid.clone();
        let zero_trace = settings.zero_trace;

        #[cfg(target_os = "android")]
        crate::mobile::start_transfer_service();

        tokio::spawn(async move {
            // Keeps Windows 1ms timer resolution (timeBeginPeriod(1)) & sleep inhibition active while receiving.
            let _sleep_guard = sleep_prevent::engage();
            let res = toss_core::receive_ticket_with_preconnected(
                ticket.trim(),
                target_path.clone(),
                Some(tid_task.clone()),
                password.as_deref(),
                net_cfg,
                archive,
                events,
                cancel,
                preconnected,
            )
            .await;

            if let Some(ref b) = completion_batcher {
                b.flush().await;
            }
            drop(completion_batcher);
            if let Some(h) = batcher_handle {
                let _ = h.await;
            }

            if let Ok(mut g) = receivers_map.lock() {
                g.remove(&tid_task);
            } else if let Err(p) = receivers_map.lock() {
                p.into_inner().remove(&tid_task);
            }

            match res {
                Ok(done) => {
                    if !zero_trace {
                        let _ = db.update_status(&tid_task, ST_COMPLETED);
                        let _ = db.update_progress(
                            &tid_task,
                            done.files_completed,
                            done.manifest.total_bytes,
                        );
                    }
                    sink.emit_done(crate::core::TransferDoneEvent {
                        transfer_id: tid_task,
                        status: ST_COMPLETED.to_string(),
                        target_dir: Some(target_path.to_string_lossy().to_string()),
                    });
                }
                Err(toss_core::TossError::Canceled) => {
                    if !zero_trace {
                        let _ = db.update_status(&tid_task, ST_PAUSED);
                    }
                    sink.emit_done(crate::core::TransferDoneEvent {
                        transfer_id: tid_task,
                        status: ST_PAUSED.to_string(),
                        target_dir: Some(target_path.to_string_lossy().to_string()),
                    });
                }
                Err(e) => {
                    let mapped = map_v2_err(e);
                    if !zero_trace {
                        let _ = db.update_status(&tid_task, ST_CANCELED);
                    }
                    sink.emit_error(crate::core::TransferErrorEvent {
                        transfer_id: tid_task,
                        code: mapped.code().to_string(),
                        params: None,
                    });
                }
            }
            #[cfg(target_os = "android")]
            crate::mobile::stop_transfer_service();
        });

        Ok(tid)
    }

    pub async fn cancel(&self, db: &Db, transfer_id: &str) -> bool {
        let sender = {
            let mut g = match self.senders.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            g.remove(transfer_id)
        };
        if let Some(s) = sender {
            s.active.shutdown().await;
            let _ = db.update_status(transfer_id, ST_CANCELED);
            return true;
        }
        let recv_tok = {
            let mut g = match self.receivers.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            g.remove(transfer_id)
        };
        if let Some(tok) = recv_tok {
            tok.cancel();
            return true;
        }
        false
    }

    pub fn remove_receiver(&self, transfer_id: &str) {
        if let Ok(mut g) = self.receivers.lock() {
            g.remove(transfer_id);
        }
    }

    pub fn has_active(&self) -> bool {
        let s_active = match self.senders.lock() {
            Ok(g) => !g.is_empty(),
            Err(p) => !p.into_inner().is_empty(),
        };
        let r_active = match self.receivers.lock() {
            Ok(g) => !g.is_empty(),
            Err(p) => !p.into_inner().is_empty(),
        };
        s_active || r_active
    }

    pub async fn shutdown(&self) {
        let senders: Vec<ManagedSender> = {
            let mut g = match self.senders.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            g.drain().map(|(_, s)| s).collect()
        };
        for s in senders {
            s.active.shutdown().await;
        }
        let receivers: Vec<CancellationToken> = {
            let mut g = match self.receivers.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            g.drain().map(|(_, t)| t).collect()
        };
        for tok in receivers {
            tok.cancel();
        }
    }
}
