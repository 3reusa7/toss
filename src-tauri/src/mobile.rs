//! Android bridge (`TossPlugin` Kotlin plugin): publishes received files into the phone's
//! public Downloads folder so Files/Gallery can open them, opens them with the right app,
//! and runs the foreground transfer service while receiving.
#![cfg(target_os = "android")]

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Mutex, OnceLock};

use serde::{Deserialize, Serialize};
use tauri::plugin::{Builder, PluginHandle, TauriPlugin};
use tauri::Wry;

static HANDLE: OnceLock<PluginHandle<Wry>> = OnceLock::new();
static PUBLISHED: OnceLock<Mutex<HashMap<String, String>>> = OnceLock::new();

fn published() -> &'static Mutex<HashMap<String, String>> {
    PUBLISHED.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn init() -> TauriPlugin<Wry> {
    Builder::new("toss-mobile")
        .setup(|_app, api| {
            let handle = api.register_android_plugin("app.toss.desktop", "TossPlugin")?;
            let _ = HANDLE.set(handle);
            Ok(())
        })
        .build()
}

fn handle() -> Option<&'static PluginHandle<Wry>> {
    HANDLE.get()
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PublishArgs<'a> {
    path: &'a str,
    relative_path: &'a str,
    display_name: &'a str,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct PublishResult {
    #[serde(default)]
    uri: String,
    #[serde(default)]
    saved_path: String,
    #[serde(default)]
    copied: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OpenArgs<'a> {
    path: &'a str,
    uri: Option<&'a str>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ServiceArgs<'a> {
    title: &'a str,
    text: &'a str,
}

/// Copies a finished received file into the public `Download/Toss/...` folder through
/// MediaStore so every app on the phone can see and open it. Deletes the private copy
/// only after the public copy succeeded.
pub fn publish_received_file(target_root: &Path, full_path: &Path) {
    let Some(handle) = handle() else {
        return;
    };
    let Some(rel) = full_path.strip_prefix(target_root).ok() else {
        return;
    };
    let rel = rel.to_string_lossy().replace('\\', "/");
    if rel.is_empty() {
        return;
    }
    let display_name = full_path
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_default();
    if display_name.is_empty() {
        return;
    }
    let parent = Path::new(&rel)
        .parent()
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_default();
    let relative_dir = if parent.is_empty() {
        "Toss".to_string()
    } else {
        format!("Toss/{parent}")
    };
    let full = full_path.to_string_lossy().to_string();
    let args = PublishArgs {
        path: &full,
        relative_path: &relative_dir,
        display_name: &display_name,
    };
    let res: Result<PublishResult, _> = handle.run_mobile_plugin("publishToDownloads", args);
    match res {
        Ok(r) => {
            tracing::info!(
                "received file published to {} (copied={})",
                r.saved_path,
                r.copied
            );
            if !r.uri.is_empty() {
                if let Ok(mut g) = published().lock() {
                    g.insert(full, r.uri);
                }
            }
            if r.copied {
                if let Err(e) = std::fs::remove_file(full_path) {
                    tracing::warn!("could not remove private copy {}: {e}", full_path.display());
                }
            }
        }
        Err(e) => tracing::warn!("publish received file failed for {full}: {e}"),
    }
}

/// Opens a received file (or folder) with the phone's viewer.
pub fn open_path(path: &Path) -> Result<(), String> {
    let Some(handle) = handle() else {
        return Err("mobile bridge not ready".into());
    };
    let full = path.to_string_lossy().to_string();
    let uri = published()
        .lock()
        .ok()
        .and_then(|g| g.get(&full).cloned());
    let args = OpenArgs {
        path: &full,
        uri: uri.as_deref(),
    };
    handle
        .run_mobile_plugin::<()>("openPath", args)
        .map(|_| ())
        .map_err(|e| e.to_string())
}

pub fn start_transfer_service() {
    if let Some(handle) = handle() {
        let args = ServiceArgs {
            title: "Toss",
            text: "Receiving files…",
        };
        if let Err(e) = handle.run_mobile_plugin::<()>("startTransferService", args)
        {
            tracing::warn!("start transfer service failed: {e}");
        }
    }
}

pub fn stop_transfer_service() {
    if let Some(handle) = handle() {
        if let Err(e) = handle.run_mobile_plugin::<()>("stopTransferService", ()) {
            tracing::warn!("stop transfer service failed: {e}");
        }
    }
}
