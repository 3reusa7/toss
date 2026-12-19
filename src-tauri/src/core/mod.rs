use std::{
    collections::{HashMap, HashSet},
    fs::{File, OpenOptions},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU8, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use iroh::Endpoint;
use serde::{Deserialize, Serialize};
use tokio::{sync::Notify, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub mod adaptive_cc;
pub mod buf_pool;
pub mod db;
pub mod display;
pub mod error;
pub mod log;
pub mod net_diag;
pub mod net_tune;
pub mod protocol;
pub mod security;
pub mod session;
pub mod sleep_prevent;
pub mod transfer;
pub mod v2_bridge;

#[cfg(test)]
mod tests;

use crate::core::{
    db::Db,
    error::TossResult,
    net_tune::ConnectionMode,
};

pub const EVENT_PROGRESS: &str = "toss://progress";
pub const EVENT_SEND_PREP: &str = "toss://send-prep";
pub const EVENT_STAGING_PROGRESS: &str = "toss://staging-progress";
pub const EVENT_FILE_READY: &str = "toss://file-ready";
pub const EVENT_DONE: &str = "toss://transfer-done";
pub const EVENT_ERROR: &str = "toss://transfer-error";
pub const EVENT_NET_DIAGNOSTICS: &str = "toss://net-diagnostics";

pub const DIR_SEND: &str = "SEND";
pub const DIR_RECEIVE: &str = "RECEIVE";

pub const ST_COMPLETED: &str = "COMPLETED";
pub const ST_IN_PROGRESS: &str = "IN_PROGRESS";
pub const ST_PAUSED: &str = "PAUSED";
pub const ST_CANCELED: &str = "CANCELED";

pub const IT_PENDING: &str = "PENDING";
pub const IT_DOWNLOADING: &str = "DOWNLOADING";
pub const IT_COMPLETED: &str = "COMPLETED";
pub const IT_FAILED: &str = "FAILED";

pub const STATE_ACTIVE: &str = "ACTIVE";
pub const STATE_RECONNECTING: &str = "RECONNECTING";
pub const STATE_PAUSED: &str = "PAUSED";

pub const STOP_NONE: u8 = 0;
pub const STOP_PAUSE: u8 = 1;
pub const STOP_CANCEL: u8 = 2;
pub const STOP_SHUTDOWN: u8 = 3;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileMeta {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_index: Option<u32>,
    pub name: String,
    pub relative_path: String,
    pub size: u64,
    pub fingerprint: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SendSession {
    pub transfer_id: String,
    pub ticket: String,
    pub display_name: String,
    #[serde(default)]
    pub extra_count: usize,
    pub is_folder: bool,
    pub total_files: usize,
    pub total_bytes: u64,
    pub items: Vec<FileMeta>,
    pub locked: bool,
    pub lan_only: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CollectionPreview {
    pub ticket: String,
    pub display_name: String,
    #[serde(default)]
    pub extra_count: usize,
    pub is_folder: bool,
    pub total_files: usize,
    pub total_bytes: u64,
    pub items: Vec<FileMeta>,
    pub locked: bool,
    pub unlocked: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SendPrepEvent {
    pub display_name: String,
    #[serde(default)]
    pub extra_count: usize,
    pub is_folder: bool,
    pub total_files: usize,
    pub total_bytes: u64,
    pub index: usize,
    pub name: String,
    pub bytes_done: u64,
    pub speed_bps: f64,
    pub files_per_sec: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProgressEvent {
    pub transfer_id: String,
    pub current_file: String,
    pub file_index: usize,
    pub total_files: usize,
    pub file_percent: f64,
    pub bytes_done: u64,
    pub total_bytes: u64,
    pub speed_bps: f64,
    pub is_relay: bool,
    pub connection_mode: String,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rtt_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileReadyEvent {
    pub transfer_id: String,
    pub file_name: String,
    pub relative_path: String,
    pub full_path: String,
    pub index: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferDoneEvent {
    pub transfer_id: String,
    pub status: String,
    pub target_dir: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferErrorEvent {
    pub transfer_id: String,
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<HashMap<String, String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArchiveRecord {
    pub id: String,
    pub direction: String,
    pub status: String,
    pub ticket: String,
    pub display_name: String,
    #[serde(default)]
    pub extra_count: usize,
    pub is_folder: bool,
    pub source_path: Option<String>,
    pub created_at: i64,
    pub total_files: usize,
    pub completed_files: usize,
    pub total_bytes: u64,
    pub bytes_transferred: u64,
    pub target_dir: Option<String>,
    pub locked: bool,
    pub files: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppSettings {
    pub download_dir: String,
    #[serde(default)]
    pub auto_open_folder: bool,
    #[serde(default = "default_true")]
    pub single_use_ticket: bool,
    #[serde(default)]
    pub lan_only: bool,
    #[serde(default)]
    pub zero_trace: bool,
    #[serde(default = "default_language")]
    pub language: String,
    #[serde(default)]
    pub custom_relay_url: String,
}

fn default_true() -> bool {
    true
}

fn default_language() -> String {
    "auto".to_string()
}

pub trait EventSink: Send + Sync {
    fn emit_progress(&self, payload: ProgressEvent);
    fn emit_send_prep(&self, payload: SendPrepEvent);
    fn emit_file_ready(&self, payload: FileReadyEvent);
    fn emit_done(&self, payload: TransferDoneEvent);
    fn emit_error(&self, payload: TransferErrorEvent);
    fn emit_net_diagnostics(&self, _payload: net_diag::NetDiagnosticsSnapshot) {}
}

pub struct ActiveReceiveTask {
    pub token: CancellationToken,
    pub stop_reason: Arc<AtomicU8>,
    pub handle: JoinHandle<()>,
}

pub struct ActiveSendHandle {
    pub token: CancellationToken,
    pub paused: Arc<AtomicBool>,
    pub paused_notify: Arc<Notify>,
    pub revoked: Arc<AtomicBool>,
    pub endpoint: Endpoint,
    pub link_hints: Arc<net_diag::AdaptiveLinkHints>,
    pub progress: Arc<Mutex<ActiveSendProgress>>,
    #[cfg(test)]
    pub served_chunks_log: Arc<Mutex<Vec<(u32, u64)>>>,
    #[cfg(test)]
    pub test_chunk_delay_ms: Arc<std::sync::atomic::AtomicU64>,
    pub handle: JoinHandle<()>,
}

pub struct ActiveSendProgress {
    pub transfer_id: String,
    pub total_files: usize,
    pub total_bytes: u64,
    pub file_names: Vec<String>,
    pub file_sizes: Vec<u64>,
    pub sent_bytes: u64,
    pub completed_files: HashSet<u32>,
    pub current_file: String,
    pub current_index: usize,
    pub current_size: u64,
    pub current_done: u64,
    pub per_file_bytes: Vec<u64>,
    pub last_emit: Instant,
    pub last_bytes: u64,
    pub last_time: Instant,
    pub speed: f64,
}

impl ActiveSendProgress {
    pub fn new(transfer_id: String, items: &[FileMeta]) -> Self {
        let now = Instant::now();
        let total_bytes = items
            .iter()
            .fold(0u64, |acc, item| acc.saturating_add(item.size));
        let first_name = items.first().map(|item| item.name.clone()).unwrap_or_default();
        let first_size = items.first().map(|item| item.size).unwrap_or(0);
        let file_names = items.iter().map(|i| i.name.clone()).collect();
        let file_sizes = items.iter().map(|i| i.size).collect();
        let per_file_bytes = vec![0u64; items.len()];

        Self {
            transfer_id,
            total_files: items.len(),
            total_bytes,
            file_names,
            file_sizes,
            sent_bytes: 0,
            completed_files: HashSet::new(),
            current_file: first_name,
            current_index: usize::from(!items.is_empty()),
            current_size: first_size,
            current_done: 0,
            per_file_bytes,
            last_emit: now - Duration::from_millis(200),
            last_bytes: 0,
            last_time: now,
            speed: 0.0,
        }
    }

    pub fn on_chunk_sent(
        &mut self,
        file_index: u32,
        chunk_bytes: u64,
        mode: ConnectionMode,
        force: bool,
    ) -> Option<ProgressEvent> {
        let idx = file_index as usize;
        if let Some(name) = self.file_names.get(idx) {
            self.current_file = name.clone();
            self.current_index = idx + 1;
            let size = self.file_sizes.get(idx).copied().unwrap_or(0);
            self.current_size = size;
            if let Some(done_ref) = self.per_file_bytes.get_mut(idx) {
                let next_file_done = done_ref.saturating_add(chunk_bytes).min(size);
                let delta = next_file_done.saturating_sub(*done_ref);
                *done_ref = next_file_done;
                self.current_done = next_file_done;
                self.sent_bytes = self.sent_bytes.saturating_add(delta).min(self.total_bytes);
                if next_file_done >= size {
                    self.completed_files.insert(file_index);
                }
            }
        }
        self.build_event(force, mode, STATE_ACTIVE)
    }

    pub fn on_batch_sent(
        &mut self,
        files: &[(u32, u64)],
        mode: ConnectionMode,
    ) -> Option<ProgressEvent> {
        for &(file_index, bytes) in files {
            let idx = file_index as usize;
            if let Some(name) = self.file_names.get(idx) {
                self.current_file = name.clone();
                self.current_index = idx + 1;
                let size = self.file_sizes.get(idx).copied().unwrap_or(0);
                self.current_size = size;
                if let Some(done_ref) = self.per_file_bytes.get_mut(idx) {
                    let next_file_done = done_ref.saturating_add(bytes).min(size);
                    let delta = next_file_done.saturating_sub(*done_ref);
                    *done_ref = next_file_done;
                    self.current_done = next_file_done;
                    self.sent_bytes = self.sent_bytes.saturating_add(delta).min(self.total_bytes);
                    if next_file_done >= size {
                        self.completed_files.insert(file_index);
                    }
                }
            }
        }
        self.build_event(false, mode, STATE_ACTIVE)
    }

    pub fn build_event(
        &mut self,
        force: bool,
        mode: ConnectionMode,
        state: &str,
    ) -> Option<ProgressEvent> {
        let now = Instant::now();
        if !force && now.duration_since(self.last_emit) < Duration::from_millis(120) {
            return None;
        }
        let elapsed = now.duration_since(self.last_time).as_secs_f64().max(0.001);
        let (bytes_done, file_percent, speed_bps) =
            if force && state == STATE_ACTIVE && elapsed < 0.12 && self.speed > 0.0 {
                transfer::sanitize_progress(
                    self.sent_bytes,
                    self.last_bytes,
                    self.total_bytes,
                    self.current_done,
                    self.current_size,
                    self.speed,
                )
            } else {
                let instant = self.sent_bytes.saturating_sub(self.last_bytes) as f64 / elapsed;
                let raw_speed = if state != STATE_ACTIVE {
                    0.0
                } else if self.speed <= 0.0 {
                    instant
                } else {
                    self.speed * 0.65 + instant * 0.35
                };
                let sanitized = transfer::sanitize_progress(
                    self.sent_bytes,
                    self.last_bytes,
                    self.total_bytes,
                    self.current_done,
                    self.current_size,
                    raw_speed,
                );
                self.last_time = now;
                self.last_bytes = sanitized.0;
                sanitized
            };
        self.speed = speed_bps;
        self.last_emit = now;
        let resolved_mode = if state == STATE_RECONNECTING {
            ConnectionMode::Reconnecting
        } else {
            mode
        };
        Some(ProgressEvent {
            transfer_id: self.transfer_id.clone(),
            current_file: self.current_file.clone(),
            file_index: self.current_index,
            total_files: self.total_files,
            file_percent,
            bytes_done,
            total_bytes: self.total_bytes,
            speed_bps,
            is_relay: resolved_mode.is_relay(),
            connection_mode: resolved_mode.as_str().to_string(),
            state: state.to_string(),
            rtt_ms: None,
        })
    }
}

struct InstanceLockGuard {
    _file: File,
    path: PathBuf,
}

impl Drop for InstanceLockGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

fn is_instance_lock_alive(locks_dir: &Path, instance_id: &str) -> bool {
    let path = locks_dir.join(format!("{instance_id}.lock"));
    let Ok(file) = OpenOptions::new().read(true).write(true).open(&path) else {
        return false;
    };
    match file.try_lock() {
        Ok(()) => {
            let _ = file.unlock();
            drop(file);
            let _ = std::fs::remove_file(&path);
            false
        }
        Err(_) => true,
    }
}

struct CachedPreview {
    ticket: String,
    auth_proof: Option<[u8; 32]>,
    cached_at: Instant,
    preview: CollectionPreview,
    conn: Option<(Endpoint, iroh::endpoint::Connection)>,
}

fn close_preview_conn_bg(conn: Option<(Endpoint, iroh::endpoint::Connection)>) {
    let Some((ep, c)) = conn else {
        return;
    };
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(async move {
            c.close(0u32.into(), b"preview-closed");
            let _ = tokio::time::timeout(Duration::from_millis(800), ep.close()).await;
        });
    } else {
        c.close(0u32.into(), b"preview-closed");
    }
}

pub struct TossEngine {
    pub instance_id: String,
    pub sink: Arc<dyn EventSink>,
    pub db: Arc<Db>,
    pub app_data_dir: PathBuf,
    pub chunk_pool: buf_pool::BufferPool,
    pub write_pool: buf_pool::BufferPool,
    pub receive_tasks: Mutex<HashMap<String, ActiveReceiveTask>>,
    pub send_sessions: Mutex<HashMap<String, ActiveSendHandle>>,
    preview_cache: Mutex<Option<CachedPreview>>,
    pub net_diagnostics: Mutex<HashMap<String, net_diag::NetDiagnosticsSnapshot>>,
    pub v2: v2_bridge::TossV2Bridge,
    pub force_local_test: bool,
    _instance_lock: Mutex<Option<InstanceLockGuard>>,
}

pub type Engine = TossEngine;

impl TossEngine {
    pub fn init(data_dir: PathBuf, sink: Arc<dyn EventSink>, force_local_test: bool) -> TossResult<Self> {
        std::fs::create_dir_all(&data_dir)?;
        let locks_dir = data_dir.join("locks");
        std::fs::create_dir_all(&locks_dir)?;

        let instance_id = Uuid::new_v4().to_string();
        let lock_path = locks_dir.join(format!("{instance_id}.lock"));
        let lock_file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(&lock_path)?;
        let _ = lock_file.try_lock();

        let db = Db::open(&data_dir.join("toss_archive.db"))?;
        let locks_dir_check = locks_dir.clone();
        db.recover_stale_transfers_with_live_check(|inst| {
            inst == instance_id || is_instance_lock_alive(&locks_dir_check, inst)
        })?;

        let legacy_blobs = data_dir.join("blobs");
        if legacy_blobs.exists() {
            std::thread::spawn(move || {
                let _ = std::fs::remove_dir_all(&legacy_blobs);
            });
        }

        #[cfg(target_os = "android")]
        {
            if let Ok(mut s) = db.settings() {
                let cur = PathBuf::from(s.download_dir.trim());
                let cur_bad = s.download_dir.trim().is_empty()
                    || s.download_dir.trim() == "."
                    || std::fs::create_dir_all(&cur).is_err();
                if cur_bad {
                    let safe = data_dir.join("Downloads");
                    let _ = std::fs::create_dir_all(&safe);
                    s.download_dir = safe.to_string_lossy().to_string();
                    let _ = db.update_settings(&s);
                }
            }
        }

        if !force_local_test {
            net_tune::probe_udp_socket_buffers();
        }

        let v2 = v2_bridge::TossV2Bridge::init(&data_dir)?;

        Ok(Self {
            instance_id,
            sink,
            db: Arc::new(db),
            app_data_dir: data_dir,
            chunk_pool: buf_pool::BufferPool::new(protocol::CHUNK_SIZE, 96),
            write_pool: buf_pool::BufferPool::new(4 * 1024 * 1024, 4),
            receive_tasks: Mutex::new(HashMap::new()),
            send_sessions: Mutex::new(HashMap::new()),
            preview_cache: Mutex::new(None),
            net_diagnostics: Mutex::new(HashMap::new()),
            v2,
            force_local_test,
            _instance_lock: Mutex::new(Some(InstanceLockGuard {
                _file: lock_file,
                path: lock_path,
            })),
        })
    }

    pub fn cache_preview(
        &self,
        ticket: String,
        auth_proof: Option<[u8; 32]>,
        preview: CollectionPreview,
        conn: Option<(Endpoint, iroh::endpoint::Connection)>,
    ) {
        let prev = {
            let mut guard = match self.preview_cache.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            guard.replace(CachedPreview {
                ticket,
                auth_proof,
                cached_at: Instant::now(),
                preview,
                conn,
            })
        };
        if let Some(old) = prev {
            close_preview_conn_bg(old.conn);
        }
    }

    pub fn take_cached_preview(
        &self,
        ticket: &str,
        auth_proof: Option<[u8; 32]>,
    ) -> Option<(
        CollectionPreview,
        Option<(Endpoint, iroh::endpoint::Connection)>,
    )> {
        let mut stale = None;
        let out = {
            let mut guard = match self.preview_cache.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            let matches = guard.as_ref().is_some_and(|entry| {
                entry.ticket == ticket
                    && entry.auth_proof == auth_proof
                    && entry.cached_at.elapsed() < Duration::from_secs(60)
            });
            if matches {
                guard.take().map(|entry| (entry.preview, entry.conn))
            } else {
                if guard
                    .as_ref()
                    .is_some_and(|entry| entry.cached_at.elapsed() >= Duration::from_secs(60))
                {
                    stale = guard.take().and_then(|e| e.conn);
                }
                None
            }
        };
        close_preview_conn_bg(stale);
        out
    }

    pub fn record_net_diagnostics(&self, snap: net_diag::NetDiagnosticsSnapshot) {
        {
            let mut guard = match self.net_diagnostics.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            guard.insert(snap.transfer_id.clone(), snap.clone());
        }
        self.sink.emit_net_diagnostics(snap);
    }

    pub fn get_net_diagnostics(
        &self,
        transfer_id: Option<&str>,
    ) -> Vec<net_diag::NetDiagnosticsSnapshot> {
        let guard = match self.net_diagnostics.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        match transfer_id {
            Some(id) => guard.get(id).cloned().into_iter().collect(),
            None => guard.values().cloned().collect(),
        }
    }

    pub fn emit_progress(&self, payload: ProgressEvent) {
        self.sink.emit_progress(payload);
    }

    pub fn emit_send_prep(&self, payload: SendPrepEvent) {
        self.sink.emit_send_prep(payload);
    }

    pub fn emit_file_ready(&self, payload: FileReadyEvent) {
        self.sink.emit_file_ready(payload);
    }

    pub fn emit_done(&self, transfer_id: &str, status: &str, target_dir: Option<String>) {
        self.sink.emit_done(TransferDoneEvent {
            transfer_id: transfer_id.to_string(),
            status: status.to_string(),
            target_dir,
        });
    }

    pub fn emit_error(&self, transfer_id: &str, code: &str) {
        self.sink.emit_error(TransferErrorEvent {
            transfer_id: transfer_id.to_string(),
            code: code.to_string(),
            params: None,
        });
    }

    pub fn register_receive_task(
        &self,
        id: String,
        token: CancellationToken,
        stop_reason: Arc<AtomicU8>,
        handle: JoinHandle<()>,
    ) {
        let mut tasks = match self.receive_tasks.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        tasks.insert(
            id,
            ActiveReceiveTask {
                token,
                stop_reason,
                handle,
            },
        );
    }

    pub fn finish_receive_task(&self, id: &str) {
        let mut tasks = match self.receive_tasks.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        tasks.remove(id);
        if let Ok(mut diag) = self.net_diagnostics.lock() {
            diag.remove(id);
        }
    }

    pub fn is_receive_active(&self, id: &str) -> bool {
        let tasks = match self.receive_tasks.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        tasks.contains_key(id)
    }

    pub fn stop_receive_task(&self, id: &str, reason: u8) -> bool {
        let tasks = match self.receive_tasks.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Some(task) = tasks.get(id) {
            task.stop_reason.store(reason, Ordering::Release);
            task.token.cancel();
            true
        } else {
            false
        }
    }

    pub fn register_send_session(&self, id: String, handle: ActiveSendHandle) {
        let mut sessions = match self.send_sessions.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        sessions.insert(id, handle);
    }

    pub fn has_send_session(&self, id: &str) -> bool {
        match self.send_sessions.lock() {
            Ok(guard) => guard.contains_key(id),
            Err(poisoned) => poisoned.into_inner().contains_key(id),
        }
    }

    /// True while any share is being served or any download is running; closing the
    /// window then hides Toss to the tray instead of quitting.
    pub fn has_active_transfers(&self) -> bool {
        let sends = {
            let guard = match self.send_sessions.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            guard.values().any(|s| {
                s.progress
                    .lock()
                    .map(|p| p.sent_bytes < p.total_bytes)
                    .unwrap_or(true)
            })
        };
        let recvs = match self.receive_tasks.lock() {
            Ok(guard) => !guard.is_empty(),
            Err(poisoned) => !poisoned.into_inner().is_empty(),
        };
        sends || recvs || self.v2.has_active()
    }

    pub fn finish_send_session(&self, id: &str) {
        let mut sessions = match self.send_sessions.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        sessions.remove(id);
        if let Ok(mut diag) = self.net_diagnostics.lock() {
            diag.remove(id);
        }
    }

    pub async fn shutdown(&self) {
        self.v2.shutdown().await;
        let recv_drained: Vec<ActiveReceiveTask> = {
            let mut tasks = match self.receive_tasks.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            tasks.drain().map(|(_, t)| t).collect()
        };
        for task in &recv_drained {
            task.stop_reason.store(STOP_SHUTDOWN, Ordering::Release);
            task.token.cancel();
        }

        let send_drained: Vec<ActiveSendHandle> = {
            let mut sessions = match self.send_sessions.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            sessions.drain().map(|(_, s)| s).collect()
        };
        for session in &send_drained {
            session.revoked.store(true, Ordering::Release);
            session.token.cancel();
            session.paused_notify.notify_waiters();
        }

        let mut real_handles: Vec<JoinHandle<()>> =
            recv_drained.into_iter().map(|t| t.handle).collect();
        for s in send_drained {
            let ep = s.endpoint;
            real_handles.push(s.handle);
            tokio::spawn(async move {
                let _ = tokio::time::timeout(Duration::from_millis(800), ep.close()).await;
            });
        }

        let wait_all = async {
            for handle in &mut real_handles {
                let _ = handle.await;
            }
        };
        if tokio::time::timeout(Duration::from_millis(2500), wait_all)
            .await
            .is_err()
        {
            for handle in real_handles {
                handle.abort();
            }
        }

        let my_id = self.instance_id.clone();
        let _ = self
            .db
            .recover_stale_transfers_with_live_check(|inst| inst != my_id);
        let prev_cached = if let Ok(mut guard) = self.preview_cache.lock() {
            guard.take()
        } else {
            None
        };
        if let Some(prev) = prev_cached {
            if let Some((ep, conn)) = prev.conn {
                conn.close(0u32.into(), b"shutdown");
                let _ = tokio::time::timeout(Duration::from_millis(800), ep.close()).await;
            }
        }
        if let Ok(mut guard) = self.net_diagnostics.lock() {
            guard.clear();
        }
        if let Ok(mut guard) = self._instance_lock.lock() {
            guard.take();
        }
    }
}

/// Default save folder, used when the user has not chosen one yet.
pub fn default_download_dir() -> PathBuf {
    #[cfg(target_os = "android")]
    {
        let pub_toss = PathBuf::from("/storage/emulated/0/Download/Toss");
        if std::fs::create_dir_all(&pub_toss).is_ok() {
            let probe = pub_toss.join(".toss_probe");
            if std::fs::write(&probe, b"").is_ok() {
                let _ = std::fs::remove_file(&probe);
                return pub_toss;
            }
        }
    }
    dirs::download_dir()
        .or_else(dirs::home_dir)
        .unwrap_or_else(|| PathBuf::from("."))
}
