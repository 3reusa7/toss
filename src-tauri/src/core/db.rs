use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::Mutex,
};

use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

use crate::core::{
    default_download_dir, display,
    error::{TossError, TossResult},
    AppSettings, ArchiveRecord, FileMeta, DIR_RECEIVE, DIR_SEND, IT_COMPLETED, ST_COMPLETED,
    ST_IN_PROGRESS, ST_PAUSED,
};

const DEFAULT_CHUNK_SIZE: u64 = 1024 * 1024;

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS transfers (
    id TEXT PRIMARY KEY,
    direction TEXT NOT NULL,
    status TEXT NOT NULL,
    ticket TEXT NOT NULL,
    display_name TEXT NOT NULL DEFAULT '',
    extra_count INTEGER NOT NULL DEFAULT 0,
    is_folder INTEGER NOT NULL DEFAULT 0,
    source_path TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    total_files INTEGER NOT NULL,
    completed_files INTEGER NOT NULL DEFAULT 0,
    total_bytes INTEGER NOT NULL,
    bytes_transferred INTEGER NOT NULL DEFAULT 0,
    target_dir TEXT,
    locked INTEGER NOT NULL DEFAULT 0,
    owner_instance TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS transfer_items (
    transfer_id TEXT NOT NULL,
    file_index INTEGER NOT NULL DEFAULT -1,
    file_name TEXT NOT NULL,
    relative_path TEXT NOT NULL,
    file_fingerprint TEXT NOT NULL DEFAULT '',
    blake3_hash TEXT NOT NULL DEFAULT '',
    file_size INTEGER NOT NULL,
    verified_bytes INTEGER NOT NULL DEFAULT 0,
    chunk_size INTEGER NOT NULL DEFAULT 1048576,
    last_chunk_hash TEXT NOT NULL DEFAULT '',
    enc_salt TEXT NOT NULL DEFAULT '',
    enc_base_nonce TEXT NOT NULL DEFAULT '',
    part_path TEXT NOT NULL DEFAULT '',
    final_path TEXT NOT NULL DEFAULT '',
    source_path TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL,
    PRIMARY KEY (transfer_id, relative_path)
);
CREATE INDEX IF NOT EXISTS idx_items_transfer ON transfer_items(transfer_id);
CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS send_resume (
    transfer_id TEXT PRIMARY KEY,
    endpoint_secret BLOB NOT NULL,
    session_id BLOB NOT NULL,
    master_key BLOB,
    created_at INTEGER NOT NULL
);
"#;

/// Local secrets needed to bring a send share back online with the same ticket.
pub struct SendResumeRow {
    pub transfer_id: String,
    pub endpoint_secret: [u8; 32],
    pub session_id: [u8; 16],
    pub master_key: Option<[u8; 32]>,
    pub created_at: i64,
}

#[derive(Debug, Clone)]
pub struct TransferRow {
    pub id: String,
    pub direction: String,
    pub status: String,
    pub ticket: String,
    pub display_name: String,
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
    pub owner_instance: String,
}

#[derive(Debug, Clone)]
pub struct ItemRow {
    pub file_index: i64,
    pub file_name: String,
    pub relative_path: String,
    pub fingerprint: String,
    #[allow(dead_code)]
    pub hash: String,
    pub size: u64,
    pub verified_bytes: u64,
    #[allow(dead_code)]
    pub chunk_size: u64,
    pub last_chunk_hash: String,
    #[allow(dead_code)]
    pub enc_salt: String,
    #[allow(dead_code)]
    pub enc_base_nonce: String,
    pub part_path: String,
    pub final_path: String,
    pub source_path: String,
    pub status: String,
}

pub fn to_i64(value: u64) -> TossResult<i64> {
    i64::try_from(value).map_err(|_| TossError::Engine("64-bit integer overflow".to_string()))
}

pub fn to_u64(value: i64) -> u64 {
    u64::try_from(value).unwrap_or(0)
}

pub fn to_usize(value: i64) -> usize {
    usize::try_from(value).unwrap_or(0)
}

pub struct Db {
    conn: Mutex<Connection>,
}

impl Db {
    pub fn open(path: &Path) -> TossResult<Self> {
        let conn = Connection::open(path)?;
        conn.pragma_update(None, "busy_timeout", 5000)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "temp_store", "MEMORY")?;
        conn.pragma_update(None, "cache_size", -16384i64)?;
        conn.pragma_update(None, "foreign_keys", "ON")?;

        let mut last_err = None;
        for attempt in 0..5 {
            match conn.execute_batch(SCHEMA).and_then(|_| migrate_schema_inner(&conn)) {
                Ok(()) => {
                    last_err = None;
                    break;
                }
                Err(err) => {
                    last_err = Some(err);
                    if attempt < 4 {
                        std::thread::sleep(std::time::Duration::from_millis(50 * (attempt + 1)));
                    }
                }
            }
        }
        if let Some(err) = last_err {
            return Err(TossError::from(err));
        }

        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Connection> {
        match self.conn.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    pub fn insert_transfer(&self, row: &TransferRow) -> TossResult<()> {
        let conn = self.lock();
        let total_files = to_i64(row.total_files as u64)?;
        let completed_files = to_i64(row.completed_files as u64)?;
        let total_bytes = to_i64(row.total_bytes)?;
        let bytes_transferred = to_i64(row.bytes_transferred)?;
        let extra_count = to_i64(row.extra_count as u64)?;
        let source_path = row.source_path.as_deref().unwrap_or("");
        conn.execute(
            "INSERT INTO transfers
             (id, direction, status, ticket, display_name, extra_count, is_folder, source_path, created_at,
              total_files, completed_files, total_bytes, bytes_transferred, target_dir, locked, owner_instance)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)
             ON CONFLICT(id) DO UPDATE SET
                status = excluded.status,
                ticket = excluded.ticket,
                display_name = CASE WHEN excluded.display_name <> '' THEN excluded.display_name ELSE transfers.display_name END,
                extra_count = CASE WHEN excluded.display_name <> '' THEN excluded.extra_count ELSE transfers.extra_count END,
                is_folder = excluded.is_folder,
                source_path = CASE WHEN excluded.source_path <> '' THEN excluded.source_path ELSE transfers.source_path END,
                total_files = excluded.total_files,
                total_bytes = excluded.total_bytes,
                target_dir = excluded.target_dir,
                locked = excluded.locked,
                owner_instance = excluded.owner_instance",
            params![
                row.id,
                row.direction,
                row.status,
                row.ticket,
                row.display_name,
                extra_count,
                i64::from(row.is_folder),
                source_path,
                row.created_at,
                total_files,
                completed_files,
                total_bytes,
                bytes_transferred,
                row.target_dir,
                i64::from(row.locked),
                row.owner_instance,
            ],
        )?;
        Ok(())
    }

    pub fn update_status(&self, id: &str, status: &str) -> TossResult<()> {
        let conn = self.lock();
        conn.execute(
            "UPDATE transfers SET status = ?1 WHERE id = ?2",
            params![status, id],
        )?;
        Ok(())
    }

    pub fn update_progress(&self, id: &str, completed: usize, bytes: u64) -> TossResult<()> {
        let conn = self.lock();
        let completed_i64 = to_i64(completed as u64)?;
        let bytes_i64 = to_i64(bytes)?;
        conn.execute(
            "UPDATE transfers SET completed_files = ?1, bytes_transferred = ?2 WHERE id = ?3",
            params![completed_i64, bytes_i64, id],
        )?;
        Ok(())
    }

    /// Inserts transfer header + all items inside ONE BEGIN IMMEDIATE transaction.
    pub fn insert_transfer_and_items(
        &self,
        row: &TransferRow,
        items: &[FileMeta],
        source_paths: Option<&[String]>,
        enc_salt: &str,
        enc_base_nonce: &str,
        item_status: &str,
    ) -> TossResult<()> {
        let mut conn = self.lock();
        let total_files = to_i64(row.total_files as u64)?;
        let completed_files = to_i64(row.completed_files as u64)?;
        let total_bytes = to_i64(row.total_bytes)?;
        let bytes_transferred = to_i64(row.bytes_transferred)?;
        let extra_count = to_i64(row.extra_count as u64)?;
        let source_path = row.source_path.as_deref().unwrap_or("");
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        {
            tx.execute(
                "INSERT INTO transfers
                 (id, direction, status, ticket, display_name, extra_count, is_folder, source_path, created_at,
                  total_files, completed_files, total_bytes, bytes_transferred, target_dir, locked, owner_instance)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)
                 ON CONFLICT(id) DO UPDATE SET
                    status = excluded.status,
                    ticket = excluded.ticket,
                    display_name = CASE WHEN excluded.display_name <> '' THEN excluded.display_name ELSE transfers.display_name END,
                    extra_count = CASE WHEN excluded.display_name <> '' THEN excluded.extra_count ELSE transfers.extra_count END,
                    is_folder = excluded.is_folder,
                    source_path = CASE WHEN excluded.source_path <> '' THEN excluded.source_path ELSE transfers.source_path END,
                    total_files = excluded.total_files,
                    total_bytes = excluded.total_bytes,
                    target_dir = excluded.target_dir,
                    locked = excluded.locked,
                    owner_instance = excluded.owner_instance",
                params![
                    row.id,
                    row.direction,
                    row.status,
                    row.ticket,
                    row.display_name,
                    extra_count,
                    i64::from(row.is_folder),
                    source_path,
                    row.created_at,
                    total_files,
                    completed_files,
                    total_bytes,
                    bytes_transferred,
                    row.target_dir,
                    i64::from(row.locked),
                    row.owner_instance,
                ],
            )?;
            let mut stmt = tx.prepare_cached(
                "INSERT INTO transfer_items
                 (transfer_id, file_index, file_name, relative_path, file_fingerprint, blake3_hash, file_size,
                  verified_bytes, chunk_size, last_chunk_hash, enc_salt, enc_base_nonce,
                  part_path, final_path, source_path, status)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, '', ?10, ?11, '', '', ?12, ?13)
                 ON CONFLICT(transfer_id, relative_path) DO UPDATE SET
                    file_index = excluded.file_index,
                    file_name = excluded.file_name,
                    file_fingerprint = excluded.file_fingerprint,
                    file_size = excluded.file_size,
                    enc_salt = excluded.enc_salt,
                    enc_base_nonce = excluded.enc_base_nonce,
                    source_path = CASE WHEN excluded.source_path <> '' THEN excluded.source_path ELSE transfer_items.source_path END",
            )?;
            for (idx, item) in items.iter().enumerate() {
                let size_i64 = to_i64(item.size)?;
                let verified_i64 = if item_status == IT_COMPLETED { size_i64 } else { 0 };
                let source = source_paths
                    .and_then(|paths| paths.get(idx))
                    .map(String::as_str)
                    .unwrap_or("");
                let fidx = to_i64(item.file_index.map(u64::from).unwrap_or(idx as u64))?;
                stmt.execute(params![
                    row.id,
                    fidx,
                    item.name,
                    item.relative_path,
                    item.fingerprint,
                    "",
                    size_i64,
                    verified_i64,
                    DEFAULT_CHUNK_SIZE as i64,
                    enc_salt,
                    enc_base_nonce,
                    source,
                    item_status,
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Inserts every item in one transaction.
    pub fn insert_items_full(
        &self,
        transfer_id: &str,
        items: &[FileMeta],
        source_paths: Option<&[String]>,
        enc_salt: &str,
        enc_base_nonce: &str,
        status: &str,
    ) -> TossResult<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        {
            let mut stmt = tx.prepare_cached(
                "INSERT INTO transfer_items
                 (transfer_id, file_index, file_name, relative_path, file_fingerprint, blake3_hash, file_size,
                  verified_bytes, chunk_size, last_chunk_hash, enc_salt, enc_base_nonce,
                  part_path, final_path, source_path, status)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, '', ?10, ?11, '', '', ?12, ?13)
                 ON CONFLICT(transfer_id, relative_path) DO UPDATE SET
                    file_index = excluded.file_index,
                    file_name = excluded.file_name,
                    file_fingerprint = excluded.file_fingerprint,
                    file_size = excluded.file_size,
                    enc_salt = excluded.enc_salt,
                    enc_base_nonce = excluded.enc_base_nonce,
                    source_path = CASE WHEN excluded.source_path <> '' THEN excluded.source_path ELSE transfer_items.source_path END",
            )?;
            for (idx, item) in items.iter().enumerate() {
                let size_i64 = to_i64(item.size)?;
                let verified_i64 = if status == IT_COMPLETED { size_i64 } else { 0 };
                let source = source_paths
                    .and_then(|paths| paths.get(idx))
                    .map(String::as_str)
                    .unwrap_or("");
                let fidx = to_i64(item.file_index.map(u64::from).unwrap_or(idx as u64))?;
                stmt.execute(params![
                    transfer_id,
                    fidx,
                    item.name,
                    item.relative_path,
                    item.fingerprint,
                    "",
                    size_i64,
                    verified_i64,
                    DEFAULT_CHUNK_SIZE as i64,
                    enc_salt,
                    enc_base_nonce,
                    source,
                    status,
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn update_item_checkpoint(
        &self,
        transfer_id: &str,
        relative_path: &str,
        verified_bytes: u64,
        last_chunk_hash: &str,
        part_path: &str,
        status: &str,
    ) -> TossResult<()> {
        let conn = self.lock();
        let verified_i64 = to_i64(verified_bytes)?;
        conn.execute(
            "UPDATE transfer_items
             SET verified_bytes = ?1, last_chunk_hash = ?2, part_path = ?3, status = ?4
             WHERE transfer_id = ?5 AND relative_path = ?6",
            params![
                verified_i64,
                last_chunk_hash,
                part_path,
                status,
                transfer_id,
                relative_path
            ],
        )?;
        Ok(())
    }

    pub fn mark_item_completed(
        &self,
        transfer_id: &str,
        relative_path: &str,
        final_path: &str,
        total_size: u64,
        last_chunk_hash: &str,
    ) -> TossResult<()> {
        let conn = self.lock();
        let size_i64 = to_i64(total_size)?;
        conn.execute(
            "UPDATE transfer_items
             SET status = 'COMPLETED', verified_bytes = ?1, final_path = ?2, part_path = '', last_chunk_hash = ?3
             WHERE transfer_id = ?4 AND relative_path = ?5",
            params![size_i64, final_path, last_chunk_hash, transfer_id, relative_path],
        )?;
        Ok(())
    }

    /// Marks a batch of finished items as COMPLETED in ONE BEGIN IMMEDIATE transaction.
    pub fn mark_items_completed_batch(
        &self,
        transfer_id: &str,
        completed: &[(String, String, u64, String)],
    ) -> TossResult<()> {
        if completed.is_empty() {
            return Ok(());
        }
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        {
            let mut stmt = tx.prepare_cached(
                "UPDATE transfer_items
                 SET status = 'COMPLETED', verified_bytes = ?1, final_path = ?2, part_path = '', last_chunk_hash = ?3
                 WHERE transfer_id = ?4 AND relative_path = ?5",
            )?;
            for (relative_path, final_path, total_size, last_chunk_hash) in completed {
                let size_i64 = to_i64(*total_size)?;
                stmt.execute(params![
                    size_i64,
                    final_path,
                    last_chunk_hash,
                    transfer_id,
                    relative_path
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn set_items_pending(&self, transfer_id: &str, relative_paths: &[String]) -> TossResult<()> {
        if relative_paths.is_empty() {
            return Ok(());
        }
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        {
            let mut stmt = tx.prepare_cached(
                "UPDATE transfer_items SET status = 'PENDING', verified_bytes = 0, last_chunk_hash = '', part_path = '', final_path = ''
                 WHERE transfer_id = ?1 AND relative_path = ?2",
            )?;
            for path in relative_paths {
                stmt.execute(params![transfer_id, path])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn set_items_status(&self, transfer_id: &str, status: &str) -> TossResult<()> {
        let conn = self.lock();
        conn.execute(
            "UPDATE transfer_items SET status = ?1
             WHERE transfer_id = ?2 AND status <> 'COMPLETED'",
            params![status, transfer_id],
        )?;
        Ok(())
    }

    /// Fetches all resumable incomplete items for `target_dir` in ONE query for cross-ticket resume.
    pub fn find_resumable_items_in_dir(
        &self,
        exclude_transfer_id: &str,
        target_dir: &str,
    ) -> TossResult<HashMap<(String, String, u64), ItemRow>> {
        let conn = self.lock();
        let mut stmt = conn.prepare(
            "SELECT i.file_index, i.file_name, i.relative_path, i.file_fingerprint, i.blake3_hash, i.file_size,
                    i.verified_bytes, i.chunk_size, i.last_chunk_hash, i.enc_salt, i.enc_base_nonce,
                    i.part_path, i.final_path, i.source_path, i.status
             FROM transfer_items i
             JOIN transfers t ON t.id = i.transfer_id
             WHERE i.transfer_id <> ?1
               AND t.direction = 'RECEIVE'
               AND t.target_dir = ?2
               AND i.status <> 'COMPLETED'
               AND i.verified_bytes > 0
               AND i.part_path <> ''
               AND i.file_fingerprint <> ''
               AND i.file_size > 0
             ORDER BY i.verified_bytes DESC, t.created_at DESC",
        )?;
        let rows = stmt.query_map(params![exclude_transfer_id, target_dir], map_item_row)?;
        let mut out = HashMap::new();
        for row in rows {
            let item = row?;
            let key = (
                item.relative_path.clone(),
                item.fingerprint.clone(),
                item.size,
            );
            out.entry(key).or_insert(item);
        }
        Ok(out)
    }

    #[allow(dead_code)]
    pub fn find_resumable_item(
        &self,
        exclude_transfer_id: &str,
        target_dir: &str,
        relative_path: &str,
        fingerprint: &str,
        file_size: u64,
    ) -> TossResult<Option<ItemRow>> {
        if fingerprint.is_empty() || file_size == 0 {
            return Ok(None);
        }
        let conn = self.lock();
        let size_i64 = to_i64(file_size)?;
        let row = conn
            .query_row(
                "SELECT i.file_index, i.file_name, i.relative_path, i.file_fingerprint, i.blake3_hash, i.file_size,
                        i.verified_bytes, i.chunk_size, i.last_chunk_hash, i.enc_salt, i.enc_base_nonce,
                        i.part_path, i.final_path, i.source_path, i.status
                 FROM transfer_items i
                 JOIN transfers t ON t.id = i.transfer_id
                 WHERE i.transfer_id <> ?1
                   AND t.direction = 'RECEIVE'
                   AND t.target_dir = ?2
                   AND i.relative_path = ?3
                   AND i.file_fingerprint = ?4
                   AND i.file_size = ?5
                   AND i.status <> 'COMPLETED'
                   AND i.verified_bytes > 0
                   AND i.part_path <> ''
                 ORDER BY i.verified_bytes DESC, t.created_at DESC
                 LIMIT 1",
                params![
                    exclude_transfer_id,
                    target_dir,
                    relative_path,
                    fingerprint,
                    size_i64
                ],
                map_item_row,
            )
            .optional()?;
        Ok(row)
    }

    pub fn items(&self, transfer_id: &str) -> TossResult<Vec<ItemRow>> {
        let conn = self.lock();
        let mut stmt = conn.prepare(
            "SELECT file_index, file_name, relative_path, file_fingerprint, blake3_hash, file_size,
                    verified_bytes, chunk_size, last_chunk_hash, enc_salt, enc_base_nonce,
                    part_path, final_path, source_path, status
             FROM transfer_items
             WHERE transfer_id = ?1
             ORDER BY CASE WHEN file_index >= 0 THEN file_index ELSE 9223372036854775807 END ASC,
                      file_size ASC,
                      relative_path ASC",
        )?;
        let rows = stmt.query_map(params![transfer_id], map_item_row)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn transfer(&self, id: &str) -> TossResult<Option<TransferRow>> {
        let conn = self.lock();
        let row = conn
            .query_row(
                "SELECT id, direction, status, ticket, display_name, extra_count, is_folder, source_path,
                        created_at, total_files, completed_files, total_bytes, bytes_transferred,
                        target_dir, locked, owner_instance
                 FROM transfers WHERE id = ?1",
                params![id],
                |row| {
                    let src: String = row.get(7)?;
                    Ok(TransferRow {
                        id: row.get(0)?,
                        direction: row.get(1)?,
                        status: row.get(2)?,
                        ticket: row.get(3)?,
                        display_name: row.get(4)?,
                        extra_count: to_usize(row.get(5)?),
                        is_folder: row.get::<_, i64>(6)? != 0,
                        source_path: if src.is_empty() { None } else { Some(src) },
                        created_at: row.get(8)?,
                        total_files: to_usize(row.get(9)?),
                        completed_files: to_usize(row.get(10)?),
                        total_bytes: to_u64(row.get(11)?),
                        bytes_transferred: to_u64(row.get(12)?),
                        target_dir: row.get(13)?,
                        locked: row.get::<_, i64>(14)? != 0,
                        owner_instance: row.get(15)?,
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    /// Resolves the target file/folder path to open directly from an archive record.
    pub fn resolve_open_path(&self, transfer_id: &str) -> TossResult<PathBuf> {
        let record = self.transfer(transfer_id)?.ok_or(TossError::FileNotFound)?;
        let items = self.items(transfer_id)?;

        if record.direction == DIR_SEND {
            if let Some(ref src) = record.source_path {
                let p = PathBuf::from(src);
                if !src.trim().is_empty() {
                    return Ok(p);
                }
            }
            if items.is_empty() {
                return Err(TossError::FileNotFound);
            }
            if items.len() == 1 && !record.is_folder {
                let src = items[0].source_path.trim();
                if src.is_empty() {
                    return Err(TossError::FileNotFound);
                }
                return Ok(PathBuf::from(src));
            }
            let sources: Vec<String> = items
                .iter()
                .map(|i| i.source_path.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            if sources.is_empty() {
                return Err(TossError::FileNotFound);
            }
            let parent = display::common_parent_dir(&sources).ok_or(TossError::FileNotFound)?;
            return Ok(PathBuf::from(parent));
        }

        if record.direction == DIR_RECEIVE {
            let target_dir = record
                .target_dir
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or(TossError::FileNotFound)?;
            return Ok(display::resolve_receive_open_path(
                Path::new(target_dir),
                &items,
                record.is_folder,
            ));
        }

        Err(TossError::FileNotFound)
    }

    pub fn archive(&self, query: Option<&str>) -> TossResult<Vec<ArchiveRecord>> {
        let conn = self.lock();
        let pattern = query
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .map(|text| {
                let escaped = text
                    .replace('\\', "\\\\")
                    .replace('%', "\\%")
                    .replace('_', "\\_");
                format!("%{escaped}%")
            });
        let mut stmt = conn.prepare(
            "SELECT id, direction, status, ticket, display_name, extra_count, is_folder, source_path,
                    created_at, total_files, completed_files, total_bytes, bytes_transferred,
                    target_dir, locked
             FROM transfers
             WHERE ?1 IS NULL
                OR display_name LIKE ?1 ESCAPE '\\'
                OR EXISTS (
                    SELECT 1 FROM transfer_items item
                    WHERE item.transfer_id = transfers.id
                      AND (item.file_name LIKE ?1 ESCAPE '\\'
                           OR item.relative_path LIKE ?1 ESCAPE '\\')
                )
             ORDER BY created_at DESC",
        )?;
        let rows = stmt.query_map(params![pattern], |row| {
            let src: String = row.get(7)?;
            Ok(ArchiveRecord {
                id: row.get(0)?,
                direction: row.get(1)?,
                status: row.get(2)?,
                ticket: row.get(3)?,
                display_name: row.get(4)?,
                extra_count: to_usize(row.get(5)?),
                is_folder: row.get::<_, i64>(6)? != 0,
                source_path: if src.is_empty() { None } else { Some(src) },
                created_at: row.get(8)?,
                total_files: to_usize(row.get(9)?),
                completed_files: to_usize(row.get(10)?),
                total_bytes: to_u64(row.get(11)?),
                bytes_transferred: to_u64(row.get(12)?),
                target_dir: row.get(13)?,
                locked: row.get::<_, i64>(14)? != 0,
                files: Vec::new(),
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }

        let mut names: HashMap<String, Vec<String>> = HashMap::new();
        let mut name_stmt = conn.prepare(
            "SELECT transfer_id, file_name FROM (
                 SELECT transfer_id, file_name,
                        ROW_NUMBER() OVER (
                            PARTITION BY transfer_id
                            ORDER BY MIN(relative_path LIKE '%/.%') ASC,
                                     MAX(file_size = 0) ASC,
                                     MAX(file_size) DESC,
                                     file_name ASC
                        ) AS rank
                 FROM transfer_items
                 GROUP BY transfer_id, file_name
             ) WHERE rank <= 3",
        )?;
        let name_rows = name_stmt
            .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?;
        for row in name_rows {
            let (id, name) = row?;
            names.entry(id).or_default().push(name);
        }
        for record in &mut out {
            record.files = names.remove(&record.id).unwrap_or_default();
            if record.display_name.trim().is_empty() {
                record.display_name = record.files.first().cloned().unwrap_or_default();
            }
        }
        Ok(out)
    }

    pub fn save_send_resume(&self, row: &SendResumeRow) -> TossResult<()> {
        let conn = self.lock();
        conn.execute(
            "INSERT OR REPLACE INTO send_resume
             (transfer_id, endpoint_secret, session_id, master_key, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                row.transfer_id,
                &row.endpoint_secret[..],
                &row.session_id[..],
                row.master_key.as_ref().map(|k| k.to_vec()),
                row.created_at
            ],
        )?;
        Ok(())
    }

    pub fn delete_send_resume(&self, transfer_id: &str) -> TossResult<()> {
        let conn = self.lock();
        conn.execute(
            "DELETE FROM send_resume WHERE transfer_id = ?1",
            params![transfer_id],
        )?;
        Ok(())
    }

    /// Paused send shares (sender app was closed mid-transfer) that can be brought back online.
    pub fn resumable_sends(&self) -> TossResult<Vec<SendResumeRow>> {
        let conn = self.lock();
        let mut stmt = conn.prepare(
            "SELECT r.transfer_id, r.endpoint_secret, r.session_id, r.master_key, r.created_at
             FROM send_resume r JOIN transfers t ON t.id = r.transfer_id
             WHERE t.direction = ?1 AND t.status = ?2
             ORDER BY r.created_at",
        )?;
        let rows = stmt.query_map(params![DIR_SEND, ST_PAUSED], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Vec<u8>>(1)?,
                row.get::<_, Vec<u8>>(2)?,
                row.get::<_, Option<Vec<u8>>>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (transfer_id, secret, sid, master, created_at) = row?;
            let (Ok(endpoint_secret), Ok(session_id)) =
                (<[u8; 32]>::try_from(secret.as_slice()), <[u8; 16]>::try_from(sid.as_slice()))
            else {
                continue;
            };
            let master_key = match master {
                Some(m) => match <[u8; 32]>::try_from(m.as_slice()) {
                    Ok(k) => Some(k),
                    Err(_) => continue,
                },
                None => None,
            };
            out.push(SendResumeRow {
                transfer_id,
                endpoint_secret,
                session_id,
                master_key,
                created_at,
            });
        }
        Ok(out)
    }

    /// Claims a restored send for this app instance.
    pub fn claim_send(&self, transfer_id: &str, owner_instance: &str) -> TossResult<()> {
        let conn = self.lock();
        conn.execute(
            "UPDATE transfers SET status = ?1, owner_instance = ?2 WHERE id = ?3",
            params![ST_IN_PROGRESS, owner_instance, transfer_id],
        )?;
        Ok(())
    }

    pub fn clear(&self) -> TossResult<()> {
        let conn = self.lock();
        conn.execute(
            "DELETE FROM transfer_items WHERE transfer_id IN
             (SELECT id FROM transfers WHERE status <> ?1)",
            params![ST_IN_PROGRESS],
        )?;
        conn.execute(
            "DELETE FROM transfers WHERE status <> ?1",
            params![ST_IN_PROGRESS],
        )?;
        conn.execute(
            "DELETE FROM send_resume WHERE transfer_id NOT IN (SELECT id FROM transfers)",
            [],
        )?;
        Ok(())
    }

    pub fn settings(&self) -> TossResult<AppSettings> {
        let conn = self.lock();
        let mut map = HashMap::<String, String>::new();
        let mut stmt = conn.prepare("SELECT key, value FROM settings")?;
        let rows = stmt.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?;
        for row in rows {
            let (k, v) = row?;
            map.insert(k, v);
        }
        let fallback = default_download_dir();
        let dir = map
            .get("download_dir")
            .cloned()
            .unwrap_or_else(|| fallback.to_string_lossy().to_string());
        let parse_bool = |key: &str, default: bool| -> bool {
            match map.get(key).map(String::as_str) {
                Some("1" | "true" | "TRUE") => true,
                Some("0" | "false" | "FALSE") => false,
                _ => default,
            }
        };
        let language = map
            .get("language")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "auto".to_string());
        let custom_relay_url = map
            .get("custom_relay_url")
            .map(|s| s.trim().to_string())
            .unwrap_or_default();
        Ok(AppSettings {
            download_dir: dir,
            auto_open_folder: parse_bool("auto_open_folder", false),
            single_use_ticket: parse_bool("single_use_ticket", true),
            lan_only: parse_bool("lan_only", false),
            zero_trace: parse_bool("zero_trace", false),
            language,
            custom_relay_url,
        })
    }

    pub fn update_settings(&self, settings: &AppSettings) -> TossResult<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let pairs: [(&str, String); 7] = [
            ("download_dir", settings.download_dir.clone()),
            ("auto_open_folder", bool_str(settings.auto_open_folder)),
            ("single_use_ticket", bool_str(settings.single_use_ticket)),
            ("lan_only", bool_str(settings.lan_only)),
            ("zero_trace", bool_str(settings.zero_trace)),
            ("language", settings.language.clone()),
            ("custom_relay_url", settings.custom_relay_url.trim().to_string()),
        ];
        {
            let mut stmt = tx.prepare_cached(
                "INSERT INTO settings (key, value) VALUES (?1, ?2)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            )?;
            for (k, v) in pairs {
                stmt.execute(params![k, v])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Recovers transfers left IN_PROGRESS after an abrupt exit or crash without touching
    /// transfers actively owned by another live Toss window sharing `toss_archive.db`.
    pub fn recover_stale_transfers_with_live_check(
        &self,
        is_instance_alive: impl Fn(&str) -> bool,
    ) -> TossResult<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut active_rows = Vec::<(String, String, String)>::new();
        {
            let mut stmt = tx.prepare(
                "SELECT id, direction, owner_instance FROM transfers WHERE status = 'IN_PROGRESS'",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })?;
            for row in rows {
                active_rows.push(row?);
            }
        }
        for (id, direction, owner) in active_rows {
            if !owner.is_empty() && is_instance_alive(&owner) {
                continue;
            }
            tx.execute(
                "UPDATE transfer_items SET status = 'PENDING'
                 WHERE transfer_id = ?1 AND status = 'DOWNLOADING'",
                params![id],
            )?;
            // A send whose identity was persisted stays resumable: the next launch brings
            // it back online under the same ticket so the receiver can continue.
            let resumable_send = direction == DIR_SEND
                && tx
                    .query_row(
                        "SELECT 1 FROM send_resume WHERE transfer_id = ?1",
                        params![id],
                        |_| Ok(()),
                    )
                    .optional()?
                    .is_some();
            let next_status = if direction == DIR_SEND && !resumable_send {
                "CANCELED"
            } else {
                "PAUSED"
            };
            tx.execute(
                "UPDATE transfers SET status = ?1 WHERE id = ?2",
                params![next_status, id],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn recover_stale_transfers(&self) -> TossResult<()> {
        self.recover_stale_transfers_with_live_check(|_| false)
    }

    pub fn mark_interrupted(&self, id: &str) -> TossResult<()> {
        let conn = self.lock();
        conn.execute(
            "UPDATE transfer_items SET status = CASE WHEN status = 'DOWNLOADING' THEN 'PENDING' ELSE status END
             WHERE transfer_id = ?1",
            params![id],
        )?;
        Ok(())
    }

    pub fn mark_completed_if_done(&self, id: &str) -> TossResult<bool> {
        let items = self.items(id)?;
        let done = items.iter().all(|item| item.status == IT_COMPLETED);
        if done {
            self.update_status(id, ST_COMPLETED)?;
        }
        Ok(done)
    }
}

fn bool_str(value: bool) -> String {
    if value { "1" } else { "0" }.to_string()
}

fn map_item_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ItemRow> {
    Ok(ItemRow {
        file_index: row.get(0)?,
        file_name: row.get(1)?,
        relative_path: row.get(2)?,
        fingerprint: row.get(3)?,
        hash: row.get(4)?,
        size: to_u64(row.get(5)?),
        verified_bytes: to_u64(row.get(6)?),
        chunk_size: to_u64(row.get(7)?).max(DEFAULT_CHUNK_SIZE),
        last_chunk_hash: row.get(8)?,
        enc_salt: row.get(9)?,
        enc_base_nonce: row.get(10)?,
        part_path: row.get(11)?,
        final_path: row.get(12)?,
        source_path: row.get(13)?,
        status: row.get(14)?,
    })
}

fn table_columns(conn: &Connection, table: &str) -> rusqlite::Result<HashSet<String>> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let rows = stmt.query_map([], |row| row.get::<_, String>(1))?;
    let mut cols = HashSet::new();
    for col in rows {
        cols.insert(col?);
    }
    Ok(cols)
}

fn migrate_schema_inner(conn: &Connection) -> rusqlite::Result<()> {
    let t_cols = table_columns(conn, "transfers")?;
    let t_additions = [
        ("locked", "INTEGER NOT NULL DEFAULT 0"),
        ("display_name", "TEXT NOT NULL DEFAULT ''"),
        ("extra_count", "INTEGER NOT NULL DEFAULT 0"),
        ("is_folder", "INTEGER NOT NULL DEFAULT 0"),
        ("source_path", "TEXT NOT NULL DEFAULT ''"),
        ("owner_instance", "TEXT NOT NULL DEFAULT ''"),
    ];
    for (col, def) in t_additions {
        if !t_cols.contains(col) {
            conn.execute(&format!("ALTER TABLE transfers ADD COLUMN {col} {def}"), [])?;
        }
    }
    let i_cols = table_columns(conn, "transfer_items")?;
    let additions = [
        ("file_index", "INTEGER NOT NULL DEFAULT -1"),
        ("file_fingerprint", "TEXT NOT NULL DEFAULT ''"),
        ("blake3_hash", "TEXT NOT NULL DEFAULT ''"),
        ("verified_bytes", "INTEGER NOT NULL DEFAULT 0"),
        ("chunk_size", "INTEGER NOT NULL DEFAULT 1048576"),
        ("last_chunk_hash", "TEXT NOT NULL DEFAULT ''"),
        ("enc_salt", "TEXT NOT NULL DEFAULT ''"),
        ("enc_base_nonce", "TEXT NOT NULL DEFAULT ''"),
        ("part_path", "TEXT NOT NULL DEFAULT ''"),
        ("final_path", "TEXT NOT NULL DEFAULT ''"),
        ("source_path", "TEXT NOT NULL DEFAULT ''"),
    ];
    for (col, def) in additions {
        if !i_cols.contains(col) {
            conn.execute(
                &format!("ALTER TABLE transfer_items ADD COLUMN {col} {def}"),
                [],
            )?;
        }
    }
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_items_fingerprint ON transfer_items(file_fingerprint, file_size)",
        [],
    )?;

    let mut missing_ids = Vec::<(String, String, Option<String>)>::new();
    {
        let mut stmt = conn.prepare(
            "SELECT id, direction, target_dir FROM transfers WHERE display_name = ''",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })?;
        for row in rows {
            missing_ids.push(row?);
        }
    }
    if !missing_ids.is_empty() {
        let mut item_stmt = conn.prepare(
            "SELECT relative_path, source_path FROM transfer_items WHERE transfer_id = ?1",
        )?;
        for (id, direction, target_dir) in missing_ids {
            let mut rels = Vec::<String>::new();
            let mut sources = Vec::<String>::new();
            let rows = item_stmt.query_map(params![id], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            for row in rows {
                let (rel, src) = row?;
                rels.push(rel);
                if !src.is_empty() {
                    sources.push(src);
                }
            }
            let rel_refs: Vec<&str> = rels.iter().map(String::as_str).collect();
            let (disp, extra_count, is_folder) = display::compute_display_from_rels(&rel_refs);
            let derived_src = if direction == DIR_SEND {
                if sources.len() == 1 && !is_folder {
                    sources[0].clone()
                } else if !sources.is_empty() {
                    display::common_parent_dir(&sources).unwrap_or_default()
                } else {
                    String::new()
                }
            } else {
                target_dir.unwrap_or_default()
            };
            conn.execute(
                "UPDATE transfers
                 SET display_name = ?1,
                     extra_count = ?2,
                     is_folder = ?3,
                     source_path = CASE WHEN source_path = '' THEN ?4 ELSE source_path END
                 WHERE id = ?5",
                params![
                    disp,
                    i64::try_from(extra_count).unwrap_or(0),
                    i64::from(is_folder),
                    derived_src,
                    id
                ],
            )?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::{DIR_RECEIVE, DIR_SEND, IT_DOWNLOADING, IT_PENDING, ST_CANCELED, ST_PAUSED};

    fn temp_db_path(name: &str) -> std::path::PathBuf {
        let dir =
            std::env::temp_dir().join(format!("toss-db-test-{}-{}", name, uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("toss_archive.db")
    }

    #[test]
    fn wal_mode_persistence_and_1tb_checked_64bit_roundtrip() {
        let path = temp_db_path("persist");
        let dir = path.parent().unwrap().to_path_buf();
        let big_size: u64 = 2_500_000_000_000;

        {
            let db = Db::open(&path).unwrap();
            let mode: String = db
                .lock()
                .pragma_query_value(None, "journal_mode", |row| row.get(0))
                .unwrap();
            assert_eq!(mode.to_lowercase(), "wal");

            let busy: i64 = db
                .lock()
                .pragma_query_value(None, "busy_timeout", |row| row.get(0))
                .unwrap();
            assert_eq!(busy, 5000);

            db.update_settings(&AppSettings {
                download_dir: "C:\\Downloads\\Toss".to_string(),
                auto_open_folder: true,
                single_use_ticket: false,
                lan_only: true,
                zero_trace: true,
                language: "en".to_string(),
                custom_relay_url: "https://relay.example.org/".to_string(),
            })
            .unwrap();

            db.insert_transfer(&TransferRow {
                id: "tx-1".to_string(),
                direction: DIR_RECEIVE.to_string(),
                status: ST_IN_PROGRESS.to_string(),
                ticket: "TOSS-test1".to_string(),
                display_name: "مجلد".to_string(),
                extra_count: 0,
                is_folder: true,
                source_path: Some("C:\\Downloads\\Toss".to_string()),
                created_at: 1700000000,
                total_files: 2,
                completed_files: 1,
                total_bytes: big_size + 100,
                bytes_transferred: 1_200_000_000_000,
                target_dir: Some("C:\\Downloads\\Toss".to_string()),
                locked: true,
                owner_instance: "inst-1".to_string(),
            })
            .unwrap();

            db.insert_items_full(
                "tx-1",
                &[
                    FileMeta {
                        file_index: Some(0),
                        name: "صغير.txt".to_string(),
                        relative_path: "مجلد/صغير.txt".to_string(),
                        size: 100,
                        fingerprint: "fp1".to_string(),
                    },
                    FileMeta {
                        file_index: Some(1),
                        name: "كبير.bin".to_string(),
                        relative_path: "مجلد/كبير.bin".to_string(),
                        size: big_size,
                        fingerprint: "fp2".to_string(),
                    },
                ],
                None,
                "salt",
                "nonce",
                IT_PENDING,
            )
            .unwrap();
            db.mark_item_completed(
                "tx-1",
                "مجلد/صغير.txt",
                "C:\\Downloads\\Toss\\مجلد\\صغير.txt",
                100,
                "lh1",
            )
            .unwrap();
            db.update_item_checkpoint(
                "tx-1",
                "مجلد/كبير.bin",
                1_200_000_000_000,
                "lh2",
                "C:\\Downloads\\Toss\\مجلد\\كبير.bin.part",
                IT_DOWNLOADING,
            )
            .unwrap();
        }

        let db2 = Db::open(&path).unwrap();
        db2.recover_stale_transfers().unwrap();

        let settings = db2.settings().unwrap();
        assert_eq!(settings.download_dir, "C:\\Downloads\\Toss");
        assert!(settings.auto_open_folder);
        assert!(!settings.single_use_ticket);
        assert!(settings.lan_only);
        assert!(settings.zero_trace);
        assert_eq!(settings.language, "en");
        assert_eq!(settings.custom_relay_url, "https://relay.example.org/");

        let transfer = db2.transfer("tx-1").unwrap().unwrap();
        assert_eq!(transfer.status, ST_PAUSED);
        assert_eq!(transfer.total_bytes, big_size + 100);
        assert_eq!(transfer.bytes_transferred, 1_200_000_000_000);
        assert!(transfer.locked);

        let items = db2.items("tx-1").unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].status, IT_COMPLETED);
        assert_eq!(items[1].size, big_size);
        assert_eq!(items[1].verified_bytes, 1_200_000_000_000);
        assert_eq!(items[1].status, IT_PENDING);

        let found = db2
            .find_resumable_item(
                "tx-other",
                "C:\\Downloads\\Toss",
                "مجلد/كبير.bin",
                "fp2",
                big_size,
            )
            .unwrap()
            .unwrap();
        assert_eq!(found.verified_bytes, 1_200_000_000_000);

        db2.insert_transfer(&TransferRow {
            id: "tx-send".to_string(),
            direction: DIR_SEND.to_string(),
            status: ST_IN_PROGRESS.to_string(),
            ticket: "TOSS-test2".to_string(),
            display_name: "ملف.txt".to_string(),
            extra_count: 0,
            is_folder: false,
            source_path: Some("C:\\Src\\ملف.txt".to_string()),
            created_at: 1700000001,
            total_files: 1,
            completed_files: 1,
            total_bytes: 10,
            bytes_transferred: 10,
            target_dir: None,
            locked: false,
            owner_instance: "inst-live".to_string(),
        })
        .unwrap();
        // Live instance row stays IN_PROGRESS
        db2.recover_stale_transfers_with_live_check(|inst| inst == "inst-live")
            .unwrap();
        assert_eq!(db2.transfer("tx-send").unwrap().unwrap().status, ST_IN_PROGRESS);
        // Dead instance row recovers to CANCELED
        db2.recover_stale_transfers().unwrap();
        assert_eq!(db2.transfer("tx-send").unwrap().unwrap().status, ST_CANCELED);

        drop(db2);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn archive_migration_backfills_display_name_and_source_path_and_detects_missing() {
        let path = temp_db_path("migrate");
        let dir = path.parent().unwrap().to_path_buf();
        let src_dir = dir.join("yt-short");
        std::fs::create_dir_all(src_dir.join("nested")).unwrap();
        let f1 = src_dir.join("nested").join("clip.mp4");
        std::fs::write(&f1, b"video").unwrap();

        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE transfers (
                    id TEXT PRIMARY KEY,
                    direction TEXT NOT NULL,
                    status TEXT NOT NULL,
                    ticket TEXT NOT NULL,
                    created_at INTEGER NOT NULL,
                    total_files INTEGER NOT NULL,
                    completed_files INTEGER NOT NULL DEFAULT 0,
                    total_bytes INTEGER NOT NULL,
                    bytes_transferred INTEGER NOT NULL DEFAULT 0,
                    target_dir TEXT,
                    locked INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE transfer_items (
                    transfer_id TEXT NOT NULL,
                    file_name TEXT NOT NULL,
                    relative_path TEXT NOT NULL,
                    file_size INTEGER NOT NULL,
                    source_path TEXT NOT NULL DEFAULT '',
                    status TEXT NOT NULL,
                    PRIMARY KEY (transfer_id, relative_path)
                );",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO transfers (id, direction, status, ticket, created_at, total_files, completed_files, total_bytes, bytes_transferred, target_dir, locked)
                 VALUES ('legacy-1', 'SEND', 'COMPLETED', 'toss1old', 1700000002, 1, 1, 5, 5, NULL, 0)",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO transfer_items (transfer_id, file_name, relative_path, file_size, source_path, status)
                 VALUES ('legacy-1', 'clip.mp4', 'yt-short/nested/clip.mp4', 5, ?1, 'COMPLETED')",
                params![f1.to_string_lossy().to_string()],
            )
            .unwrap();
        }

        let db = Db::open(&path).unwrap();
        let rows = db.archive(None).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].display_name, "yt-short");
        assert!(rows[0].is_folder);

        let resolved = db.resolve_open_path("legacy-1").unwrap();
        assert!(resolved.exists());

        std::fs::remove_dir_all(&src_dir).unwrap();
        let missing_resolved = db.resolve_open_path("legacy-1").unwrap();
        assert!(!missing_resolved.exists());
        assert_eq!(TossError::FileNotFound.code(), "FILE_NOT_FOUND");

        let err = db.resolve_open_path("does-not-exist").unwrap_err();
        assert!(matches!(err, TossError::FileNotFound));

        drop(db);
        let _ = std::fs::remove_dir_all(dir);
    }
}
