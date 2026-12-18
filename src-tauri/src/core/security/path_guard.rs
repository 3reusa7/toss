use std::{
    collections::{BTreeSet, HashSet},
    path::{Path, PathBuf},
};

#[cfg(target_os = "windows")]
use std::{ffi::OsString, fs::OpenOptions, io::Write};

use crate::core::error::{TossError, TossResult};

const RESERVED: [&str; 22] = [
    "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
    "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
];

const HIGH_RISK_EXTS: [&str; 19] = [
    "exe", "msi", "bat", "cmd", "ps1", "vbs", "vbe", "js", "jse", "wsf", "wsh", "scr", "lnk",
    "dll", "cpl", "msc", "hta", "com", "pif",
];

pub fn is_high_risk_executable(path: &Path) -> bool {
    let Some(ext) = path.extension().and_then(|e| e.to_str()) else {
        return false;
    };
    let lower = ext.to_ascii_lowercase();
    HIGH_RISK_EXTS.contains(&lower.as_str())
}

/// Converts a Windows path into an extended-length (`\\?\`) path when needed (> 200 UTF-16 chars)
/// so deep folder trees beyond `MAX_PATH` (260) never fail on Win32 file/directory syscalls.
pub fn to_fs_path(path: &Path) -> PathBuf {
    #[cfg(target_os = "windows")]
    {
        let raw = path.to_string_lossy();
        if raw.starts_with(r"\\?\") || raw.len() < 200 {
            return path.to_path_buf();
        }
        let abs = if path.is_absolute() {
            path.to_path_buf()
        } else if let Ok(cwd) = std::env::current_dir() {
            cwd.join(path)
        } else {
            return path.to_path_buf();
        };
        let abs_str = abs.to_string_lossy().replace('/', "\\");
        if abs_str.starts_with(r"\\?\") {
            PathBuf::from(abs_str)
        } else if let Some(unc) = abs_str.strip_prefix(r"\\") {
            PathBuf::from(format!(r"\\?\UNC\{unc}"))
        } else {
            PathBuf::from(format!(r"\\?\{abs_str}"))
        }
    }
    #[cfg(not(target_os = "windows"))]
    {
        path.to_path_buf()
    }
}

/// Checks symlink / Windows reparse point directly from already-fetched `Metadata` (zero extra syscalls).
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

pub fn is_reparse_or_symlink(path: &Path) -> bool {
    let fs_path = to_fs_path(path);
    let Ok(meta) = std::fs::symlink_metadata(&fs_path) else {
        return false;
    };
    is_meta_reparse_or_symlink(&meta)
}

/// Writes Windows Mark-of-the-Web NTFS Alternate Data Stream (`ZoneId=3`).
pub fn write_motw(path: &Path) {
    #[cfg(target_os = "windows")]
    {
        let fs_path = to_fs_path(path);
        let mut ads = OsString::from(fs_path.as_os_str());
        ads.push(":Zone.Identifier");
        let ads_path = PathBuf::from(ads);
        if let Ok(mut f) = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&ads_path)
        {
            let _ = f.write_all(b"[ZoneTransfer]\r\nZoneId=3\r\n");
        }
    }
    #[cfg(not(target_os = "windows"))]
    let _ = path;
}

/// Rejects traversal, absolute/UNC/drive paths, ADS (`:`), null bytes, reserved device names, and invalid chars.
pub fn sanitize_rel(relative: &str) -> TossResult<PathBuf> {
    if relative.contains('\0') || relative.starts_with('/') || relative.starts_with('\\') {
        return Err(TossError::UnsafePath);
    }
    let normalized = relative.replace('\\', "/");
    if normalized.trim().is_empty() {
        return Err(TossError::UnsafePath);
    }
    let mut out = PathBuf::new();
    for part in normalized.split('/') {
        if part.is_empty() || part == "." || part == ".." {
            return Err(TossError::UnsafePath);
        }
        if part.encode_utf16().count() > 255 {
            return Err(TossError::UnsafePath);
        }
        if part.ends_with('.') || part.ends_with(' ') {
            return Err(TossError::UnsafePath);
        }
        if part
            .chars()
            .any(|c| c.is_control() || matches!(c, '<' | '>' | ':' | '"' | '|' | '?' | '*'))
        {
            return Err(TossError::UnsafePath);
        }
        let stem = part
            .split('.')
            .next()
            .unwrap_or("")
            .trim()
            .to_uppercase();
        if RESERVED.contains(&stem.as_str()) {
            return Err(TossError::UnsafePath);
        }
        out.push(part);
    }
    if out.as_os_str().is_empty() {
        return Err(TossError::UnsafePath);
    }
    Ok(out)
}

/// Pre-creates the unique set of sanitized parent directories ONCE upfront,
/// refusing symlinks or NTFS junctions along every ancestor segment.
pub fn precreate_unique_parent_dirs(target_dir: &Path, sanitized_rels: &[PathBuf]) -> TossResult<()> {
    if is_reparse_or_symlink(target_dir) {
        return Err(TossError::UnsafePath);
    }
    let mut unique_parents = BTreeSet::<PathBuf>::new();
    for rel in sanitized_rels {
        if let Some(parent) = rel.parent() {
            if !parent.as_os_str().is_empty() {
                unique_parents.insert(parent.to_path_buf());
            }
        }
    }
    let mut verified_dirs = HashSet::<PathBuf>::with_capacity(unique_parents.len());
    for parent_rel in unique_parents {
        let mut cur = target_dir.to_path_buf();
        for comp in parent_rel.components() {
            cur.push(comp);
            if verified_dirs.contains(&cur) {
                continue;
            }
            let fs_cur = to_fs_path(&cur);
            if fs_cur.exists() {
                if is_reparse_or_symlink(&fs_cur) || !fs_cur.is_dir() {
                    return Err(TossError::UnsafePath);
                }
            } else {
                std::fs::create_dir(&fs_cur)?;
            }
            verified_dirs.insert(cur.clone());
        }
    }
    Ok(())
}
