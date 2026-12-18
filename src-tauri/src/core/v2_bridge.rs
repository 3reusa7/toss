use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};

use tokio_util::sync::CancellationToken;

use crate::core::{
    db::{Db, TransferRow},
    error::{TossError, TossResult},
    CollectionPreview, EventSink, FileMeta, FileReadyEvent, ProgressEvent, SendSession,
    DIR_RECEIVE, DIR_SEND, IT_PENDING, STATE_ACTIVE, ST_CANCELED, ST_COMPLETED, ST_IN_PROGRESS,
    ST_PAUSED,
};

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
    db: Arc<Db>,
    zero_trace: bool,
    display_name: String,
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
        if !self.zero_trace {
            let _ = self.db.mark_item_completed(
                &event.transfer_id,
                &event.relative_path,
                &event.full_path,
                event.size,
                "",
            );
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

/// Bridge connecting Toss Desktop's Tauri IPC layer to the shared `toss-core` v2 Turbo crate.
pub struct TossV2Bridge {
    archive: toss_core::ArchiveStore,
    senders: Mutex<HashMap<String, toss_core::ActiveSender>>,
    receivers: Arc<Mutex<HashMap<String, CancellationToken>>>,
}

impl TossV2Bridge {
    pub fn init(data_dir: &std::path::Path) -> TossResult<Self> {
        let archive = toss_core::ArchiveStore::open(&data_dir.join("toss_v2_archive.db"))
            .map_err(map_v2_err)?;
        Ok(Self {
            archive,
            senders: Mutex::new(HashMap::new()),
            receivers: Arc::new(Mutex::new(HashMap::new())),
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
            db: db.clone(),
            zero_trace: settings.zero_trace,
            display_name: initial_name,
        });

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
            let source_path = path_bufs.first().map(|p| p.to_string_lossy().to_string());
            let _ = db.insert_transfer(&TransferRow {
                id: transfer_id.clone(),
                direction: DIR_SEND.to_string(),
                status: ST_IN_PROGRESS.to_string(),
                ticket: ticket.clone(),
                display_name: display_name.clone(),
                extra_count,
                is_folder: manifest.is_folder,
                source_path,
                created_at: now_epoch_ms(),
                total_files: manifest.total_files,
                completed_files: 0,
                total_bytes: manifest.total_bytes,
                bytes_transferred: 0,
                target_dir: None,
                locked,
                owner_instance: instance_id.to_string(),
            });
            let _ = db.insert_items_full(&transfer_id, &items, None, "", "", IT_PENDING);
        }

        if let Ok(mut g) = self.senders.lock() {
            g.insert(transfer_id.clone(), active);
        } else if let Err(p) = self.senders.lock() {
            p.into_inner().insert(transfer_id.clone(), active);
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
        let manifest = toss_core::preview_ticket(ticket, password, net_cfg)
            .await
            .map_err(map_v2_err)?;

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

        let events = Arc::new(BridgeEventSink {
            sink: sink.clone(),
            db: db.clone(),
            zero_trace: settings.zero_trace,
            display_name: String::new(),
        });
        let archive = self.archive.clone();
        let receivers_map = self.receivers.clone();
        let tid_task = tid.clone();
        let zero_trace = settings.zero_trace;

        tokio::spawn(async move {
            let res = toss_core::receive_ticket(
                ticket.trim(),
                target_path.clone(),
                Some(tid_task.clone()),
                password.as_deref(),
                net_cfg,
                archive,
                events,
                cancel,
            )
            .await;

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
            s.shutdown().await;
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
        let senders: Vec<toss_core::ActiveSender> = {
            let mut g = match self.senders.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            g.drain().map(|(_, s)| s).collect()
        };
        for s in senders {
            s.shutdown().await;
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
