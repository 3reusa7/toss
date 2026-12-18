use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};

use crate::error::{TossError, TossResult};

pub const BATCH_FLUSH_INTERVAL: Duration = Duration::from_millis(500);
pub const BATCH_FLUSH_COUNT: usize = 100;

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS transfers (
    id TEXT PRIMARY KEY,
    direction TEXT NOT NULL,
    status TEXT NOT NULL,
    ticket TEXT NOT NULL,
    display_name TEXT NOT NULL DEFAULT '',
    is_folder INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    total_files INTEGER NOT NULL,
    completed_files INTEGER NOT NULL DEFAULT 0,
    total_bytes INTEGER NOT NULL,
    bytes_transferred INTEGER NOT NULL DEFAULT 0,
    target_dir TEXT,
    locked INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS transfer_items (
    transfer_id TEXT NOT NULL,
    file_id INTEGER NOT NULL,
    relative_path TEXT NOT NULL,
    file_size INTEGER NOT NULL,
    status TEXT NOT NULL,
    blake3_hex TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (transfer_id, file_id)
);
CREATE TABLE IF NOT EXISTS chunk_bitsets (
    transfer_id TEXT NOT NULL,
    file_id INTEGER NOT NULL,
    total_chunks INTEGER NOT NULL,
    bitset BLOB NOT NULL,
    PRIMARY KEY (transfer_id, file_id)
);
CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"#;

/// Compact 1-bit-per-chunk completion bitset persisted in SQLite for exact 4 MiB chunk resume.
#[derive(Debug, Clone)]
pub struct ChunkBitset {
    total_chunks: u64,
    bits: Vec<u8>,
}

impl ChunkBitset {
    pub fn new(total_chunks: u64) -> Self {
        let bytes = (total_chunks as usize).div_ceil(8);
        Self {
            total_chunks,
            bits: vec![0u8; bytes],
        }
    }

    pub fn from_bytes(total_chunks: u64, raw: &[u8]) -> Self {
        let expected = (total_chunks as usize).div_ceil(8);
        let mut bits = vec![0u8; expected];
        let copy_len = raw.len().min(expected);
        bits[..copy_len].copy_from_slice(&raw[..copy_len]);
        Self { total_chunks, bits }
    }

    pub fn set(&mut self, chunk_index: u64) {
        if chunk_index < self.total_chunks {
            let idx = chunk_index as usize;
            self.bits[idx / 8] |= 1u8 << (idx % 8);
        }
    }

    pub fn is_set(&self, chunk_index: u64) -> bool {
        if chunk_index >= self.total_chunks {
            return false;
        }
        let idx = chunk_index as usize;
        (self.bits[idx / 8] & (1u8 << (idx % 8))) != 0
    }

    pub fn completed_count(&self) -> u64 {
        let mut count = 0u64;
        for c in 0..self.total_chunks {
            if self.is_set(c) {
                count += 1;
            }
        }
        count
    }

    pub fn is_complete(&self) -> bool {
        self.completed_count() == self.total_chunks
    }

    pub fn missing_indices(&self) -> Vec<u64> {
        let mut missing = Vec::new();
        for c in 0..self.total_chunks {
            if !self.is_set(c) {
                missing.push(c);
            }
        }
        missing
    }

    pub fn total_chunks(&self) -> u64 {
        self.total_chunks
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bits
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArchiveTransferRow {
    pub id: String,
    pub direction: String,
    pub status: String,
    pub ticket: String,
    pub display_name: String,
    pub is_folder: bool,
    pub created_at: i64,
    pub total_files: usize,
    pub completed_files: usize,
    pub total_bytes: u64,
    pub bytes_transferred: u64,
    pub target_dir: Option<String>,
    pub locked: bool,
}

#[derive(Debug, Clone)]
pub struct ItemCompletion {
    pub transfer_id: String,
    pub file_id: u32,
    pub relative_path: String,
    pub file_size: u64,
    pub blake3_hex: String,
}

#[derive(Debug, Clone)]
pub struct ChunkBitsetUpdate {
    pub transfer_id: String,
    pub file_id: u32,
    pub total_chunks: u64,
    pub chunk_index: u64,
}

/// Thread-safe SQLite WAL archive store for Toss v2 Turbo.
#[derive(Clone)]
pub struct ArchiveStore {
    conn: Arc<Mutex<Connection>>,
}

impl ArchiveStore {
    pub fn open(path: &Path) -> TossResult<Self> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let conn = Connection::open(path)?;
        conn.pragma_update(None, "busy_timeout", 5000)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "temp_store", "MEMORY")?;
        conn.pragma_update(None, "cache_size", -16384i64)?;
        conn.execute_batch(SCHEMA)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Connection> {
        match self.conn.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    pub fn upsert_transfer(&self, row: &ArchiveTransferRow) -> TossResult<()> {
        let conn = self.lock();
        let total_files = i64::try_from(row.total_files)
            .map_err(|_| TossError::Engine("total_files overflow".into()))?;
        let completed_files = i64::try_from(row.completed_files)
            .map_err(|_| TossError::Engine("completed_files overflow".into()))?;
        let total_bytes = i64::try_from(row.total_bytes)
            .map_err(|_| TossError::Engine("total_bytes overflow".into()))?;
        let bytes_transferred = i64::try_from(row.bytes_transferred)
            .map_err(|_| TossError::Engine("bytes_transferred overflow".into()))?;
        conn.execute(
            "INSERT INTO transfers (id, direction, status, ticket, display_name, is_folder, created_at,
                                    total_files, completed_files, total_bytes, bytes_transferred, target_dir, locked)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
             ON CONFLICT(id) DO UPDATE SET
                status = excluded.status,
                ticket = excluded.ticket,
                completed_files = excluded.completed_files,
                bytes_transferred = excluded.bytes_transferred,
                target_dir = COALESCE(excluded.target_dir, transfers.target_dir)",
            params![
                row.id,
                row.direction,
                row.status,
                row.ticket,
                row.display_name,
                i64::from(row.is_folder),
                row.created_at,
                total_files,
                completed_files,
                total_bytes,
                bytes_transferred,
                row.target_dir,
                i64::from(row.locked),
            ],
        )?;
        Ok(())
    }

    pub fn update_transfer_status(
        &self,
        transfer_id: &str,
        status: &str,
        completed_files: usize,
        bytes_transferred: u64,
    ) -> TossResult<()> {
        let conn = self.lock();
        let cf = i64::try_from(completed_files)
            .map_err(|_| TossError::Engine("completed_files overflow".into()))?;
        let bt = i64::try_from(bytes_transferred)
            .map_err(|_| TossError::Engine("bytes_transferred overflow".into()))?;
        conn.execute(
            "UPDATE transfers SET status = ?2, completed_files = ?3, bytes_transferred = ?4 WHERE id = ?1",
            params![transfer_id, status, cf, bt],
        )?;
        Ok(())
    }

    pub fn load_completed_file_ids(&self, transfer_id: &str) -> TossResult<HashSet<u32>> {
        let conn = self.lock();
        let mut stmt = conn.prepare(
            "SELECT file_id FROM transfer_items WHERE transfer_id = ?1 AND status = 'COMPLETED'",
        )?;
        let rows = stmt.query_map(params![transfer_id], |r| r.get::<_, i64>(0))?;
        let mut out = HashSet::new();
        for row in rows {
            if let Ok(id) = u32::try_from(row?) {
                out.insert(id);
            }
        }
        Ok(out)
    }

    pub fn load_chunk_bitset(
        &self,
        transfer_id: &str,
        file_id: u32,
        total_chunks: u64,
    ) -> TossResult<ChunkBitset> {
        let conn = self.lock();
        let raw: Option<Vec<u8>> = conn
            .query_row(
                "SELECT bitset FROM chunk_bitsets WHERE transfer_id = ?1 AND file_id = ?2",
                params![transfer_id, i64::from(file_id)],
                |r| r.get(0),
            )
            .optional()?;
        Ok(match raw {
            Some(bytes) => ChunkBitset::from_bytes(total_chunks, &bytes),
            None => ChunkBitset::new(total_chunks),
        })
    }

    pub fn delete_chunk_bitset(&self, transfer_id: &str, file_id: u32) -> TossResult<()> {
        let conn = self.lock();
        conn.execute(
            "DELETE FROM chunk_bitsets WHERE transfer_id = ?1 AND file_id = ?2",
            params![transfer_id, i64::from(file_id)],
        )?;
        Ok(())
    }

    pub fn list_transfers(&self) -> TossResult<Vec<ArchiveTransferRow>> {
        let conn = self.lock();
        let mut stmt = conn.prepare(
            "SELECT id, direction, status, ticket, display_name, is_folder, created_at,
                    total_files, completed_files, total_bytes, bytes_transferred, target_dir, locked
             FROM transfers ORDER BY created_at DESC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(ArchiveTransferRow {
                id: r.get(0)?,
                direction: r.get(1)?,
                status: r.get(2)?,
                ticket: r.get(3)?,
                display_name: r.get(4)?,
                is_folder: r.get::<_, i64>(5)? != 0,
                created_at: r.get(6)?,
                total_files: r.get::<_, i64>(7)?.max(0) as usize,
                completed_files: r.get::<_, i64>(8)?.max(0) as usize,
                total_bytes: r.get::<_, i64>(9)?.max(0) as u64,
                bytes_transferred: r.get::<_, i64>(10)?.max(0) as u64,
                target_dir: r.get(11)?,
                locked: r.get::<_, i64>(12)? != 0,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn get_setting(&self, key: &str) -> TossResult<Option<String>> {
        let conn = self.lock();
        let v = conn
            .query_row("SELECT value FROM settings WHERE key = ?1", params![key], |r| {
                r.get(0)
            })
            .optional()?;
        Ok(v)
    }

    pub fn set_setting(&self, key: &str, value: &str) -> TossResult<()> {
        let conn = self.lock();
        conn.execute(
            "INSERT INTO settings (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )?;
        Ok(())
    }

    /// Applies a batch of item completions and chunk-bitset updates in a single SQLite transaction.
    pub fn commit_batch(
        &self,
        items: &[ItemCompletion],
        bitsets: &HashMap<(String, u32), ChunkBitset>,
        deleted_bitsets: &[(String, u32)],
    ) -> TossResult<()> {
        if items.is_empty() && bitsets.is_empty() && deleted_bitsets.is_empty() {
            return Ok(());
        }
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if !items.is_empty() {
            let mut stmt = tx.prepare_cached(
                "INSERT INTO transfer_items (transfer_id, file_id, relative_path, file_size, status, blake3_hex)
                 VALUES (?1, ?2, ?3, ?4, 'COMPLETED', ?5)
                 ON CONFLICT(transfer_id, file_id) DO UPDATE SET
                    status = 'COMPLETED',
                    blake3_hex = excluded.blake3_hex",
            )?;
            for item in items {
                let sz = i64::try_from(item.file_size)
                    .map_err(|_| TossError::Engine("file_size overflow".into()))?;
                stmt.execute(params![
                    item.transfer_id,
                    i64::from(item.file_id),
                    item.relative_path,
                    sz,
                    item.blake3_hex,
                ])?;
            }
        }
        if !bitsets.is_empty() {
            let mut stmt = tx.prepare_cached(
                "INSERT INTO chunk_bitsets (transfer_id, file_id, total_chunks, bitset)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(transfer_id, file_id) DO UPDATE SET
                    total_chunks = excluded.total_chunks,
                    bitset = excluded.bitset",
            )?;
            for ((tid, fid), bs) in bitsets {
                let tc = i64::try_from(bs.total_chunks())
                    .map_err(|_| TossError::Engine("total_chunks overflow".into()))?;
                stmt.execute(params![tid, i64::from(*fid), tc, bs.as_bytes()])?;
            }
        }
        if !deleted_bitsets.is_empty() {
            let mut stmt = tx.prepare_cached(
                "DELETE FROM chunk_bitsets WHERE transfer_id = ?1 AND file_id = ?2",
            )?;
            for (tid, fid) in deleted_bitsets {
                stmt.execute(params![tid, i64::from(*fid)])?;
            }
        }
        tx.commit()?;
        Ok(())
    }
}

enum BatchMsg {
    CompleteItem(ItemCompletion),
    MarkChunk(ChunkBitsetUpdate),
    ClearBitset { transfer_id: String, file_id: u32 },
    Flush(oneshot::Sender<TossResult<()>>),
}

/// Buffers item completions and chunk-bitset updates in memory and commits them to SQLite WAL
/// in a single transaction every **500ms or 100 items** (never 1 transaction per file).
#[derive(Clone)]
pub struct ArchiveBatcher {
    tx: mpsc::UnboundedSender<BatchMsg>,
}

impl ArchiveBatcher {
    pub fn spawn(
        store: ArchiveStore,
        initial_bitsets: HashMap<(String, u32), ChunkBitset>,
    ) -> (Self, tokio::task::JoinHandle<()>) {
        let (tx, mut rx) = mpsc::unbounded_channel::<BatchMsg>();
        let handle = tokio::spawn(async move {
            let mut items: Vec<ItemCompletion> = Vec::with_capacity(BATCH_FLUSH_COUNT);
            let mut bitsets_cache = initial_bitsets;
            let mut dirty_bitsets: HashSet<(String, u32)> = HashSet::new();
            let mut deleted_bitsets: Vec<(String, u32)> = Vec::new();
            let mut pending_ops = 0usize;

            let mut ticker = tokio::time::interval(BATCH_FLUSH_INTERVAL);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            let flush_now = |items: &mut Vec<ItemCompletion>,
                             cache: &HashMap<(String, u32), ChunkBitset>,
                             dirty: &mut HashSet<(String, u32)>,
                             deleted: &mut Vec<(String, u32)>,
                             ops: &mut usize|
             -> TossResult<()> {
                if items.is_empty() && dirty.is_empty() && deleted.is_empty() {
                    *ops = 0;
                    return Ok(());
                }
                let mut to_write = HashMap::with_capacity(dirty.len());
                for key in dirty.drain() {
                    if let Some(bs) = cache.get(&key) {
                        to_write.insert(key, bs.clone());
                    }
                }
                let res = store.commit_batch(items, &to_write, deleted);
                items.clear();
                deleted.clear();
                *ops = 0;
                res
            };

            loop {
                tokio::select! {
                    msg = rx.recv() => {
                        match msg {
                            Some(BatchMsg::CompleteItem(item)) => {
                                items.push(item);
                                pending_ops += 1;
                                if pending_ops >= BATCH_FLUSH_COUNT {
                                    if let Err(e) = flush_now(&mut items, &bitsets_cache, &mut dirty_bitsets, &mut deleted_bitsets, &mut pending_ops) {
                                        tracing::warn!("archive batch commit failed: {e}");
                                    }
                                }
                            }
                            Some(BatchMsg::MarkChunk(upd)) => {
                                let key = (upd.transfer_id, upd.file_id);
                                let entry = bitsets_cache
                                    .entry(key.clone())
                                    .or_insert_with(|| ChunkBitset::new(upd.total_chunks));
                                entry.set(upd.chunk_index);
                                dirty_bitsets.insert(key);
                                pending_ops += 1;
                                if pending_ops >= BATCH_FLUSH_COUNT {
                                    if let Err(e) = flush_now(&mut items, &bitsets_cache, &mut dirty_bitsets, &mut deleted_bitsets, &mut pending_ops) {
                                        tracing::warn!("archive batch commit failed: {e}");
                                    }
                                }
                            }
                            Some(BatchMsg::ClearBitset { transfer_id, file_id }) => {
                                let key = (transfer_id, file_id);
                                bitsets_cache.remove(&key);
                                dirty_bitsets.remove(&key);
                                deleted_bitsets.push(key);
                                pending_ops += 1;
                            }
                            Some(BatchMsg::Flush(reply)) => {
                                let res = flush_now(&mut items, &bitsets_cache, &mut dirty_bitsets, &mut deleted_bitsets, &mut pending_ops);
                                let _ = reply.send(res);
                            }
                            None => {
                                if let Err(e) = flush_now(&mut items, &bitsets_cache, &mut dirty_bitsets, &mut deleted_bitsets, &mut pending_ops) {
                                    tracing::warn!("final archive batch flush failed: {e}");
                                }
                                break;
                            }
                        }
                    }
                    _ = ticker.tick() => {
                        if pending_ops > 0 {
                            if let Err(e) = flush_now(&mut items, &bitsets_cache, &mut dirty_bitsets, &mut deleted_bitsets, &mut pending_ops) {
                                tracing::warn!("periodic archive batch commit failed: {e}");
                            }
                        }
                    }
                }
            }
        });
        (Self { tx }, handle)
    }

    pub fn complete_item(&self, item: ItemCompletion) {
        let _ = self.tx.send(BatchMsg::CompleteItem(item));
    }

    pub fn mark_chunk(&self, update: ChunkBitsetUpdate) {
        let _ = self.tx.send(BatchMsg::MarkChunk(update));
    }

    pub fn clear_bitset(&self, transfer_id: String, file_id: u32) {
        let _ = self.tx.send(BatchMsg::ClearBitset { transfer_id, file_id });
    }

    pub async fn flush(&self) -> TossResult<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self.tx.send(BatchMsg::Flush(reply_tx)).is_err() {
            return Ok(());
        }
        reply_rx
            .await
            .map_err(|_| TossError::Engine("archive batcher exited".into()))?
    }
}
