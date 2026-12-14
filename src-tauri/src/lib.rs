pub mod commands;
pub mod core;
pub mod error;

use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

use tauri::{AppHandle, Emitter, Manager, WebviewUrl, WebviewWindowBuilder, WindowEvent};

use crate::core::{
    EventSink, FileReadyEvent, ProgressEvent, SendPrepEvent, TossEngine, TransferDoneEvent,
    TransferErrorEvent, EVENT_DONE, EVENT_ERROR, EVENT_FILE_READY, EVENT_PROGRESS,
    EVENT_SEND_PREP, EVENT_STAGING_PROGRESS,
};

struct TauriEventSink {
    app: AppHandle,
}

impl TauriEventSink {
    fn new(app: AppHandle) -> Self {
        Self { app }
    }
}

impl EventSink for TauriEventSink {
    fn emit_progress(&self, payload: ProgressEvent) {
        if let Err(err) = self.app.emit(EVENT_PROGRESS, payload) {
            tracing::warn!("progress emit failed: {err}");
        }
    }

    fn emit_send_prep(&self, payload: SendPrepEvent) {
        if let Err(err) = self.app.emit(EVENT_SEND_PREP, &payload) {
            tracing::warn!("send-prep emit failed: {err}");
        }
        if let Err(err) = self.app.emit(EVENT_STAGING_PROGRESS, &payload) {
            tracing::warn!("staging-progress emit failed: {err}");
        }
    }

    fn emit_file_ready(&self, payload: FileReadyEvent) {
        if let Err(err) = self.app.emit(EVENT_FILE_READY, payload) {
            tracing::warn!("file-ready emit failed: {err}");
        }
    }

    fn emit_done(&self, payload: TransferDoneEvent) {
        if let Err(err) = self.app.emit(EVENT_DONE, payload) {
            tracing::warn!("done emit failed: {err}");
        }
    }

    fn emit_error(&self, payload: TransferErrorEvent) {
        if let Err(err) = self.app.emit(EVENT_ERROR, payload) {
            tracing::warn!("error emit failed: {err}");
        }
    }
}

pub fn run() {
    core::log::init_logging();
    tracing::info!("Toss starting up");

    let closing = Arc::new(AtomicBool::new(false));

    let builder = tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_clipboard_manager::init())
        .setup(|app| {
            let handle = app.handle().clone();
            let data_dir = app
                .path()
                .app_data_dir()
                .map_err(crate::error::TossError::engine)?;
            let engine = TossEngine::init(data_dir, Arc::new(TauriEventSink::new(handle)), false)?;
            app.manage(Arc::new(engine));

            if let Some(cfg) = app.config().app.windows.first().cloned() {
                WebviewWindowBuilder::from_config(app, &cfg)?.build()?;
            } else {
                WebviewWindowBuilder::new(app, "main", WebviewUrl::default())
                    .title("Toss")
                    .inner_size(880.0, 620.0)
                    .min_inner_size(740.0, 540.0)
                    .decorations(false)
                    .shadow(true)
                    .resizable(true)
                    .center()
                    .build()?;
            }
            Ok(())
        })
        .on_window_event(move |window, event| {
            if let WindowEvent::CloseRequested { api, .. } = event {
                if !closing.swap(true, Ordering::SeqCst) {
                    api.prevent_close();
                    let engine = window.state::<Arc<TossEngine>>().inner().clone();
                    let app_handle = window.app_handle().clone();
                    tauri::async_runtime::spawn(async move {
                        engine.shutdown().await;
                        app_handle.exit(0);
                    });
                }
            }
        })
        .invoke_handler(tauri::generate_handler![
            commands::start_send,
            commands::pause_transfer,
            commands::resume_send,
            commands::preview_ticket,
            commands::start_receive,
            commands::cancel_transfer,
            commands::get_transfer_preview,
            commands::open_path,
            commands::open_archive_transfer,
            commands::get_archive,
            commands::clear_archive,
            commands::get_settings,
            commands::update_settings,
        ]);

    if let Err(err) = builder.run(tauri::generate_context!()) {
        tracing::error!("Toss failed to start: {err}");
        eprintln!("Toss failed to start: {err}");
    }
}
