use std::{
    collections::HashSet,
    path::{Path, PathBuf},
};

use crate::core::{db::ItemRow, security};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DisplayInfo {
    pub display_name: String,
    pub extra_count: usize,
    pub is_folder: bool,
    pub source_path: Option<String>,
}

fn path_leaf_name(path: &Path) -> String {
    path.file_name()
        .map(|name| name.to_string_lossy().to_string())
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| path.to_string_lossy().trim_end_matches(['\\', '/']).to_string())
}

/// Computes the deepest common parent directory for multiple paths.
pub fn common_parent_dir(paths: &[String]) -> Option<String> {
    let mut parents: Vec<Vec<std::path::Component<'_>>> = Vec::new();
    let mut parsed_paths: Vec<PathBuf> = Vec::new();
    for raw in paths {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let p = PathBuf::from(trimmed);
        let parent = p.parent().unwrap_or(p.as_path()).to_path_buf();
        parsed_paths.push(parent);
    }
    if parsed_paths.is_empty() {
        return None;
    }
    for p in &parsed_paths {
        parents.push(p.components().collect());
    }
    let first = parents.first()?;
    let mut common_len = first.len();
    for comps in parents.iter().skip(1) {
        let mut shared = 0usize;
        for (a, b) in first.iter().zip(comps.iter()) {
            if a == b {
                shared += 1;
            } else {
                break;
            }
        }
        common_len = common_len.min(shared);
    }
    if common_len == 0 {
        return parsed_paths
            .first()
            .map(|p| p.to_string_lossy().to_string());
    }
    let mut out = PathBuf::new();
    for comp in &first[..common_len] {
        out.push(comp.as_os_str());
    }
    if out.as_os_str().is_empty() {
        None
    } else {
        Some(out.to_string_lossy().to_string())
    }
}

/// Computes `display_name`, `is_folder`, and `source_path` from user-selected send inputs.
pub fn compute_send_display_info(inputs: &[String]) -> DisplayInfo {
    let mut valid: Vec<(String, String, bool)> = Vec::new();
    for raw in inputs {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let p = Path::new(trimmed);
        let fs_p = security::to_fs_path(p);
        if let Ok(meta) = std::fs::symlink_metadata(&fs_p) {
            if security::is_meta_reparse_or_symlink(&meta) {
                continue;
            }
            valid.push((trimmed.to_string(), path_leaf_name(p), meta.is_dir()));
        } else {
            let is_dir = trimmed.ends_with('/') || trimmed.ends_with('\\');
            valid.push((trimmed.to_string(), path_leaf_name(p), is_dir));
        }
    }

    if valid.is_empty() {
        return DisplayInfo {
            display_name: String::new(),
            extra_count: 0,
            is_folder: false,
            source_path: None,
        };
    }

    if valid.len() == 1 {
        let (path, name, is_dir) = &valid[0];
        return DisplayInfo {
            display_name: name.clone(),
            extra_count: 0,
            is_folder: *is_dir,
            source_path: Some(path.clone()),
        };
    }

    let (_, first_name, first_is_dir) = &valid[0];
    let raw_paths: Vec<String> = valid.iter().map(|(p, _, _)| p.clone()).collect();
    let source_path = common_parent_dir(&raw_paths).or_else(|| raw_paths.first().cloned());
    DisplayInfo {
        display_name: first_name.clone(),
        extra_count: valid.len() - 1,
        is_folder: *first_is_dir,
        source_path,
    }
}

/// Computes `(display_name, extra_count, is_folder)` from normalized relative paths.
pub fn compute_display_from_rels(rels: &[&str]) -> (String, usize, bool) {
    let mut roots: Vec<(String, bool)> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    for rel in rels {
        let normalized = rel.trim().replace('\\', "/");
        if normalized.is_empty() {
            continue;
        }
        let has_slash = normalized.contains('/');
        let top = normalized
            .split('/')
            .next()
            .unwrap_or(&normalized)
            .trim()
            .to_string();
        if top.is_empty() {
            continue;
        }
        if seen.insert(top.clone()) {
            roots.push((top, has_slash));
        }
    }

    if roots.is_empty() {
        return (String::new(), 0, false);
    }
    if roots.len() == 1 {
        let (name, is_folder) = roots.into_iter().next().unwrap_or_default();
        return (name, 0, is_folder);
    }

    roots.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    let (first_name, first_is_folder) = roots[0].clone();
    (first_name, roots.len() - 1, first_is_folder)
}

/// Resolves the exact target path to open for a received transfer.
pub fn resolve_receive_open_path(target_dir: &Path, items: &[ItemRow], is_folder: bool) -> PathBuf {
    if items.len() == 1 && !is_folder {
        let item = &items[0];
        if !item.final_path.is_empty() {
            return PathBuf::from(&item.final_path);
        }
        if let Ok(rel) = security::sanitize_rel(&item.relative_path) {
            return target_dir.join(rel);
        }
        return target_dir.to_path_buf();
    }

    let mut top_segments: HashSet<String> = HashSet::new();
    for item in items {
        if !item.final_path.is_empty() {
            if let Ok(rel_actual) = Path::new(&item.final_path).strip_prefix(target_dir) {
                if let Some(first) = rel_actual.components().next() {
                    let s = first.as_os_str().to_string_lossy().to_string();
                    if !s.is_empty() {
                        top_segments.insert(s);
                        if top_segments.len() > 1 {
                            break;
                        }
                        continue;
                    }
                }
            }
        }
        let normalized = item.relative_path.replace('\\', "/");
        if let Some(top) = normalized.split('/').next() {
            if !top.is_empty() {
                top_segments.insert(top.to_string());
            }
        }
        if top_segments.len() > 1 {
            break;
        }
    }

    if is_folder && top_segments.len() == 1 {
        if let Some(root) = top_segments.into_iter().next() {
            if let Ok(rel_root) = security::sanitize_rel(&root) {
                return target_dir.join(rel_root);
            }
        }
    }

    target_dir.to_path_buf()
}
