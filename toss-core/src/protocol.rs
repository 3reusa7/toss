use std::{
    collections::HashSet,
    path::{Path, PathBuf},
};

use iroh::endpoint::{RecvStream, SendStream};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use crate::error::{TossError, TossResult};

pub const PROTOCOL_VERSION: u16 = 2;

/// Files strictly larger than 16 MiB use IDM-style multi-stream 4 MiB chunk slicing.
pub const LARGE_FILE_THRESHOLD: u64 = 16 * 1024 * 1024;
pub const LARGE_CHUNK_SIZE: usize = 4 * 1024 * 1024;

/// Parallel stream counts per workload & path type.
pub const DIRECT_LARGE_STREAMS: usize = 6;
pub const WAN_DIRECT_LARGE_STREAMS: usize = 4;
pub const RELAY_LARGE_STREAMS: usize = 2;
pub const DIRECT_SMALL_STREAMS: usize = 8;
pub const RELAY_SMALL_STREAMS: usize = 4;

/// Tiny files (<= 256 KiB) are read in parallel windows and coalesced into `COALESCE_BUF_SIZE`.
/// Medium files (256 KiB ..= 16 MiB) open their handle once and stream `MEDIUM_READ_CHUNK` blocks.
pub const TINY_READ_THRESHOLD: u64 = 256 * 1024;
pub const MEDIUM_READ_CHUNK: usize = 1024 * 1024;
pub const COALESCE_BUF_SIZE: usize = 512 * 1024;

/// Receiver `BufWriter` size for small-file pipelined streaming.
pub const SMALL_BUF_WRITER_SIZE: usize = 4 * 1024 * 1024;

/// Progress event throttle interval (150ms).
pub const PROGRESS_THROTTLE_MS: u64 = 150;

/// Maximum serialized control frame payload (64 MiB — comfortably fits 30,000+ file manifests).
pub const MAX_CONTROL_FRAME_LEN: usize = 64 * 1024 * 1024;

/// Safety margin required above total bytes during pre-flight disk check (16 MiB).
pub const DISK_SPACE_MARGIN_BYTES: u64 = 16 * 1024 * 1024;

const WINDOWS_RESERVED: [&str; 22] = [
    "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
    "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestFile {
    pub file_id: u32,
    pub relative_path: String,
    pub size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub display_name: String,
    pub is_folder: bool,
    pub total_files: usize,
    pub total_bytes: u64,
    pub files: Vec<ManifestFile>,
}

/// First frame sent by the receiver on every opened bidirectional stream.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum StreamHello {
    Control {
        version: u16,
        session_id: [u8; 16],
    },
    /// Request a single 4 MiB chunk of a large file (`size > 16 MiB`).
    LargeChunk {
        session_id: [u8; 16],
        file_id: u32,
        chunk_index: u64,
    },
    /// Request a persistent back-to-back stream of small files (`size <= 16 MiB`).
    SmallBatch {
        session_id: [u8; 16],
        file_ids: Vec<u32>,
    },
    /// Request a contiguous range `[start_chunk..end_chunk)` of 4 MiB chunks streamed back-to-back
    /// over a single persistent stream with zero per-chunk RTT stalls.
    LargeRange {
        session_id: [u8; 16],
        file_id: u32,
        start_chunk: u64,
        end_chunk: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerChallenge {
    pub ok: bool,
    pub locked: bool,
    pub nonce: [u8; 32],
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientAuth {
    pub mac: [u8; 32],
    pub preview_only: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthResult {
    pub ok: bool,
    pub manifest: Option<Manifest>,
    pub error: Option<String>,
}

/// Generates a 32-byte cryptographically secure random nonce via OS CSPRNG.
pub fn random_nonce_32() -> TossResult<[u8; 32]> {
    let mut out = [0u8; 32];
    getrandom::fill(&mut out).map_err(|e| TossError::Engine(format!("csprng failed: {e}")))?;
    Ok(out)
}

/// Generates a 16-byte cryptographically secure random session identifier.
pub fn random_session_id() -> TossResult<[u8; 16]> {
    let mut out = [0u8; 16];
    getrandom::fill(&mut out).map_err(|e| TossError::Engine(format!("csprng failed: {e}")))?;
    Ok(out)
}

/// Derives a 32-byte domain-separated BLAKE3 authentication key from an optional password.
/// Zero cleartext password ever crosses the wire.
pub fn derive_password_key(password: &str) -> Zeroizing<[u8; 32]> {
    Zeroizing::new(blake3::derive_key("toss-v2-password-auth-key", password.as_bytes()))
}

/// Computes the challenge-response BLAKE3 keyed MAC over `session_id || nonce`.
pub fn compute_auth_mac(key: &[u8; 32], session_id: &[u8; 16], nonce: &[u8; 32]) -> [u8; 32] {
    let mut msg = [0u8; 48];
    msg[..16].copy_from_slice(session_id);
    msg[16..].copy_from_slice(nonce);
    *blake3::keyed_hash(key, &msg).as_bytes()
}

/// Constant-time 32-byte equality comparison.
pub fn ct_eq_32(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

pub fn chunk_count_for_size(size: u64) -> u64 {
    if size == 0 {
        return 0;
    }
    size.div_ceil(LARGE_CHUNK_SIZE as u64)
}

pub fn chunk_len_for_index(file_size: u64, chunk_index: u64) -> Option<usize> {
    let offset = chunk_index.checked_mul(LARGE_CHUNK_SIZE as u64)?;
    if offset >= file_size {
        return None;
    }
    let remaining = file_size - offset;
    Some(remaining.min(LARGE_CHUNK_SIZE as u64) as usize)
}

pub async fn write_postcard_frame<T: Serialize>(send: &mut SendStream, value: &T) -> TossResult<()> {
    let payload = postcard::to_stdvec(value).map_err(|e| TossError::Codec(e.to_string()))?;
    if payload.len() > MAX_CONTROL_FRAME_LEN {
        return Err(TossError::ProtocolMismatch("control frame exceeds limit".into()));
    }
    let len = u32::try_from(payload.len())
        .map_err(|_| TossError::ProtocolMismatch("control frame too large".into()))?;
    send.write_all(&len.to_le_bytes())
        .await
        .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;
    send.write_all(&payload)
        .await
        .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;
    Ok(())
}

pub async fn read_postcard_frame<T: for<'de> Deserialize<'de>>(
    recv: &mut RecvStream,
) -> TossResult<T> {
    let mut len_buf = [0u8; 4];
    recv.read_exact(&mut len_buf)
        .await
        .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;
    let len = u32::from_le_bytes(len_buf) as usize;
    if len == 0 || len > MAX_CONTROL_FRAME_LEN {
        return Err(TossError::ProtocolMismatch(format!("invalid frame length {len}")));
    }
    let mut buf = vec![0u8; len];
    recv.read_exact(&mut buf)
        .await
        .map_err(|e| TossError::ConnectionFailed(e.to_string()))?;
    postcard::from_bytes(&buf).map_err(|e| TossError::Codec(e.to_string()))
}

/// Strictly sanitizes a relative path against traversal, absolute/UNC/drive paths,
/// null bytes, ADS (`:`), control/invalid characters, and Windows reserved filenames.
pub fn sanitize_rel_path(relative: &str) -> TossResult<PathBuf> {
    if relative.is_empty()
        || relative.contains('\0')
        || relative.starts_with('/')
        || relative.starts_with('\\')
    {
        return Err(TossError::UnsafePath(relative.to_string()));
    }
    let normalized = relative.replace('\\', "/");
    let mut out = PathBuf::new();
    for part in normalized.split('/') {
        if part.is_empty() || part == "." || part == ".." {
            return Err(TossError::UnsafePath(relative.to_string()));
        }
        if part.encode_utf16().count() > 255 {
            return Err(TossError::UnsafePath(relative.to_string()));
        }
        if part.ends_with('.') || part.ends_with(' ') {
            return Err(TossError::UnsafePath(relative.to_string()));
        }
        if part
            .chars()
            .any(|c| c.is_control() || matches!(c, '<' | '>' | ':' | '"' | '|' | '?' | '*'))
        {
            return Err(TossError::UnsafePath(relative.to_string()));
        }
        let stem = part
            .split('.')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_uppercase();
        if WINDOWS_RESERVED.contains(&stem.as_str()) {
            return Err(TossError::UnsafePath(relative.to_string()));
        }
        out.push(part);
    }
    if out.as_os_str().is_empty() {
        return Err(TossError::UnsafePath(relative.to_string()));
    }
    Ok(out)
}

/// Checks symlink / Windows reparse point directly from already-fetched metadata.
pub fn is_meta_reparse_or_symlink(meta: &std::fs::Metadata) -> bool {
    if meta.file_type().is_symlink() {
        return true;
    }
    #[cfg(target_os = "windows")]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        if (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            return true;
        }
    }
    false
}

/// Returns true if `path` is a symlink or Windows reparse point.
pub fn is_reparse_or_symlink(path: &Path) -> bool {
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return false;
    };
    is_meta_reparse_or_symlink(&meta)
}

/// Pre-flight check ensuring `target_dir` has enough free disk space for `needed_bytes`.
pub fn check_disk_space(target_dir: &Path, needed_bytes: u64) -> TossResult<()> {
    let probe = if target_dir.exists() {
        target_dir.to_path_buf()
    } else {
        target_dir
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| target_dir.to_path_buf())
    };
    if let Ok(available) = fs4::available_space(&probe) {
        let required = needed_bytes.saturating_add(DISK_SPACE_MARGIN_BYTES);
        if available < required {
            return Err(TossError::DiskFull {
                needed: needed_bytes,
                available,
            });
        }
    }
    Ok(())
}

/// Verifies every directory component under `root` is real (not a symlink/reparse point) and exists.
pub fn ensure_safe_parent_dir(root: &Path, rel: &Path) -> TossResult<PathBuf> {
    let mut cache = HashSet::new();
    ensure_safe_parent_dir_cached(root, rel, &mut cache)
}

/// Cached variant avoiding repeated NTFS/POSIX stat syscalls across thousands of files sharing folders.
pub fn ensure_safe_parent_dir_cached(
    root: &Path,
    rel: &Path,
    verified_dirs: &mut HashSet<PathBuf>,
) -> TossResult<PathBuf> {
    if !verified_dirs.contains(root) {
        if is_reparse_or_symlink(root) {
            return Err(TossError::UnsafePath(root.to_string_lossy().to_string()));
        }
        verified_dirs.insert(root.to_path_buf());
    }
    let mut cur = root.to_path_buf();
    if let Some(parent) = rel.parent() {
        for comp in parent.components() {
            cur.push(comp);
            if verified_dirs.contains(&cur) {
                continue;
            }
            if cur.exists() {
                if is_reparse_or_symlink(&cur) || !cur.is_dir() {
                    return Err(TossError::UnsafePath(cur.to_string_lossy().to_string()));
                }
            } else {
                std::fs::create_dir(&cur)?;
            }
            verified_dirs.insert(cur.clone());
        }
    }
    Ok(cur.join(
        rel.file_name()
            .ok_or_else(|| TossError::UnsafePath(rel.to_string_lossy().to_string()))?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_rejects_traversal_and_reserved() {
        assert!(sanitize_rel_path("../secret.txt").is_err());
        assert!(sanitize_rel_path("a/../../b").is_err());
        assert!(sanitize_rel_path("/abs/path").is_err());
        assert!(sanitize_rel_path("C:\\Windows\\system32").is_err());
        assert!(sanitize_rel_path("CON.txt").is_err());
        assert!(sanitize_rel_path("dir/nul").is_err());
        assert!(sanitize_rel_path("dir/lpt9.dat").is_err());
        assert!(sanitize_rel_path("dir/file:ads").is_err());
        assert!(sanitize_rel_path("dir/good_file.png").is_ok());
        assert!(sanitize_rel_path("مجلد/صورة.jpg").is_ok());
    }

    #[test]
    fn password_challenge_response_mac() {
        let key = derive_password_key("super-secret");
        let wrong_key = derive_password_key("wrong");
        let sid = [1u8; 16];
        let nonce = [2u8; 32];
        let mac = compute_auth_mac(&key, &sid, &nonce);
        let wrong_mac = compute_auth_mac(&wrong_key, &sid, &nonce);
        assert!(ct_eq_32(&mac, &compute_auth_mac(&key, &sid, &nonce)));
        assert!(!ct_eq_32(&mac, &wrong_mac));
    }
}
