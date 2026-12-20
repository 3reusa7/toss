use std::path::PathBuf;
use std::sync::Arc;

use tauri::State;

use crate::{
    core::{
        net_tune, security, session, AppSettings, ArchiveRecord, CollectionPreview, SendSession,
        TossEngine,
    },
    error::{AppError, AppResult},
};

type EngineState<'a> = State<'a, Arc<TossEngine>>;

#[tauri::command]
pub async fn start_send(
    state: EngineState<'_>,
    paths: Vec<String>,
    password: Option<String>,
) -> AppResult<SendSession> {
    let engine = state.inner().clone();
    engine
        .v2
        .start_send(
            &engine.db,
            &engine.sink,
            &engine.instance_id,
            engine.force_local_test,
            paths,
            password,
        )
        .await
}

#[tauri::command]
pub async fn pause_transfer(state: EngineState<'_>, transfer_id: String) -> AppResult<()> {
    let engine = state.inner().clone();
    session::pause_transfer(engine.as_ref(), &transfer_id).await
}

#[tauri::command]
pub async fn resume_send(state: EngineState<'_>, transfer_id: String) -> AppResult<()> {
    let engine = state.inner().clone();
    session::resume_send(&engine, &transfer_id).await
}

#[tauri::command]
pub async fn cancel_transfer(state: EngineState<'_>, transfer_id: String) -> AppResult<()> {
    let engine = state.inner().clone();
    if engine.v2.cancel(&engine.db, &transfer_id).await {
        return Ok(());
    }
    session::cancel(engine.as_ref(), &transfer_id).await
}

#[tauri::command]
pub async fn preview_ticket(
    state: EngineState<'_>,
    ticket: String,
    password: Option<String>,
) -> AppResult<CollectionPreview> {
    let engine = state.inner().clone();
    engine
        .v2
        .preview_ticket(&engine.db, engine.force_local_test, &ticket, password.as_deref())
        .await
}

#[tauri::command]
pub async fn start_receive(
    state: EngineState<'_>,
    ticket: String,
    target_dir: String,
    transfer_id: Option<String>,
    password: Option<String>,
) -> AppResult<String> {
    let engine = state.inner().clone();
    engine
        .v2
        .start_receive(
            engine.db.clone(),
            engine.sink.clone(),
            engine.instance_id.clone(),
            engine.force_local_test,
            ticket,
            target_dir,
            transfer_id,
            password,
        )
        .await
}

#[tauri::command]
pub async fn get_transfer_preview(
    state: EngineState<'_>,
    transfer_id: String,
) -> AppResult<CollectionPreview> {
    session::get_transfer_preview(state.inner().as_ref(), &transfer_id)
}

#[cfg(target_os = "windows")]
fn reveal_in_explorer(target: &std::path::Path) -> AppResult<()> {
    use std::os::windows::process::CommandExt;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    let path_str = target.to_string_lossy().replace('/', "\\");
    std::process::Command::new("explorer.exe")
        .creation_flags(CREATE_NO_WINDOW)
        .raw_arg(format!("/select,\"{path_str}\""))
        .spawn()
        .map_err(AppError::from)?;
    Ok(())
}

async fn open_path_inner(target: PathBuf) -> AppResult<()> {
    let fs_target = security::to_fs_path(&target);
    #[cfg(target_os = "android")]
    {
        tokio::task::spawn_blocking(move || {
            crate::mobile::open_path(&fs_target).map_err(AppError::engine)
        })
        .await
        .map_err(AppError::engine)?
    }
    #[cfg(not(target_os = "android"))]
    {
        open_desktop_or_ios(fs_target, target).await
    }
}

#[cfg(not(target_os = "android"))]
async fn open_desktop_or_ios(fs_target: PathBuf, target: PathBuf) -> AppResult<()> {
    if !fs_target.exists() {
        return Err(AppError::FileNotFound);
    }
    #[cfg(target_os = "ios")]
    {
        tracing::info!("open_path requested on mobile for {}", fs_target.display());
        Ok(())
    }
    #[cfg(not(target_os = "ios"))]
    {
        tokio::task::spawn_blocking(move || -> AppResult<()> {
            #[cfg(target_os = "windows")]
            if fs_target.is_file() && security::is_high_risk_executable(&fs_target) {
                return reveal_in_explorer(&target);
            }

            if let Err(first_err) = opener::open(&fs_target) {
                #[cfg(target_os = "windows")]
                if fs_target.is_file() {
                    return reveal_in_explorer(&target);
                }
                return Err(AppError::engine(first_err));
            }
            Ok(())
        })
        .await
        .map_err(AppError::engine)?
    }
}

#[tauri::command]
pub async fn open_path(path: String) -> AppResult<()> {
    let trimmed = path.trim();
    if trimmed.is_empty() {
        return Err(AppError::FileNotFound);
    }
    open_path_inner(PathBuf::from(trimmed)).await
}

#[tauri::command]
pub async fn open_archive_transfer(state: EngineState<'_>, transfer_id: String) -> AppResult<()> {
    let target = state.db.resolve_open_path(&transfer_id)?;
    open_path_inner(target).await
}

#[tauri::command]
pub async fn get_archive(
    state: EngineState<'_>,
    query: Option<String>,
) -> AppResult<Vec<ArchiveRecord>> {
    session::archive(state.inner().as_ref(), query.as_deref())
}

#[tauri::command]
pub async fn clear_archive(state: EngineState<'_>) -> AppResult<()> {
    let engine = state.inner().clone();
    engine.db.clear()
}

#[tauri::command]
pub async fn get_settings(state: EngineState<'_>) -> AppResult<AppSettings> {
    let engine = state.inner().clone();
    engine.db.settings()
}

#[tauri::command]
pub async fn update_settings(state: EngineState<'_>, settings: AppSettings) -> AppResult<()> {
    let engine = state.inner().clone();
    let dir = PathBuf::from(settings.download_dir.trim());
    if dir.as_os_str().is_empty() || security::is_reparse_or_symlink(&dir) {
        return Err(AppError::UnsafePath);
    }
    std::fs::create_dir_all(security::to_fs_path(&dir))?;

    let validated_relay = net_tune::parse_custom_relay_url(&settings.custom_relay_url)?
        .map(|u| u.to_string())
        .unwrap_or_default();

    let raw_lang = settings.language.trim().to_ascii_lowercase();
    let language = if raw_lang.is_empty()
        || raw_lang.len() > 16
        || !raw_lang
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
    {
        "auto".to_string()
    } else {
        raw_lang
    };
    let normalized = AppSettings {
        download_dir: dir.to_string_lossy().to_string(),
        auto_open_folder: settings.auto_open_folder,
        single_use_ticket: settings.single_use_ticket,
        lan_only: settings.lan_only,
        zero_trace: settings.zero_trace,
        language,
        custom_relay_url: validated_relay,
    };
    engine.db.update_settings(&normalized)?;
    if normalized.zero_trace {
        let blobs = engine.app_data_dir.join("blobs");
        if blobs.exists() {
            let _ = std::fs::remove_dir_all(&blobs);
        }
    }
    Ok(())
}

#[tauri::command]
pub async fn get_net_diagnostics(
    state: EngineState<'_>,
    transfer_id: Option<String>,
) -> AppResult<Vec<crate::core::net_diag::NetDiagnosticsSnapshot>> {
    let engine = state.inner().clone();
    Ok(engine.get_net_diagnostics(transfer_id.as_deref()))
}
