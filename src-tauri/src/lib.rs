pub mod commands;
pub mod core;
pub mod error;
#[cfg(target_os = "android")]
pub mod mobile;

#[cfg(desktop)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use tauri::{AppHandle, Emitter, Manager};

#[cfg(desktop)]
use tauri::{
    menu::{Menu, MenuItem},
    tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent},
    WebviewUrl, WebviewWindowBuilder, WindowEvent,
};

use crate::core::{
    net_diag::NetDiagnosticsSnapshot, EventSink, FileReadyEvent, ProgressEvent, SendPrepEvent,
    TossEngine, TransferDoneEvent, TransferErrorEvent, EVENT_DONE, EVENT_ERROR, EVENT_FILE_READY,
    EVENT_NET_DIAGNOSTICS, EVENT_PROGRESS, EVENT_SEND_PREP, EVENT_STAGING_PROGRESS,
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

    fn emit_net_diagnostics(&self, payload: NetDiagnosticsSnapshot) {
        if let Err(err) = self.app.emit(EVENT_NET_DIAGNOSTICS, payload) {
            tracing::warn!("net-diagnostics emit failed: {err}");
        }
    }
}

#[cfg(desktop)]
fn show_main_window(app: &AppHandle) {
    if let Some(win) = app.get_webview_window("main") {
        let _ = win.unminimize();
        let _ = win.show();
        let _ = win.set_focus();
    }
}

/// Stops every transfer cleanly and exits. Unfinished sends are kept resumable and come
/// back online, under the same ticket, the next time Toss starts.
#[cfg(desktop)]
fn quit_app(app: &AppHandle, closing: &AtomicBool) {
    if closing.swap(true, Ordering::SeqCst) {
        return;
    }
    let engine = app.state::<Arc<TossEngine>>().inner().clone();
    let app_handle = app.clone();
    tauri::async_runtime::spawn(async move {
        engine.shutdown().await;
        app_handle.exit(0);
    });
}

#[cfg(desktop)]
fn tray_labels(language: &str) -> (&'static str, &'static str) {
    if language.starts_with("ar") {
        ("فتح Toss", "إنهاء Toss")
    } else {
        ("Open Toss", "Quit Toss")
    }
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    core::log::init_logging();
    tracing::info!("Toss starting up");

    #[cfg(desktop)]
    let closing = Arc::new(AtomicBool::new(false));
    #[cfg(desktop)]
    let closing_tray = closing.clone();

    let builder = tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_clipboard_manager::init());
    #[cfg(target_os = "android")]
    let builder = builder.plugin(mobile::init());
    let builder = builder
        .setup(move |app| {
            let handle = app.handle().clone();
            let data_dir = app
                .path()
                .app_data_dir()
                .map_err(crate::error::TossError::engine)?;
            let engine = Arc::new(TossEngine::init(
                data_dir,
                Arc::new(TauriEventSink::new(handle)),
                false,
            )?);
            app.manage(engine.clone());

            #[cfg(mobile)]
            {
                tauri::WebviewWindowBuilder::new(app, "main", tauri::WebviewUrl::default())
                    .build()?;
            }

            #[cfg(desktop)]
            {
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

                let language = engine
                    .db
                    .settings()
                    .map(|s| s.language)
                    .unwrap_or_default();
                let (open_label, quit_label) = tray_labels(&language);
                let open_item = MenuItem::with_id(app, "open", open_label, true, None::<&str>)?;
                let quit_item = MenuItem::with_id(app, "quit", quit_label, true, None::<&str>)?;
                let menu = Menu::with_items(app, &[&open_item, &quit_item])?;
                let mut tray = TrayIconBuilder::with_id("toss-tray")
                    .tooltip("Toss")
                    .menu(&menu)
                    .show_menu_on_left_click(false)
                    .on_menu_event(move |app, event| match event.id().as_ref() {
                        "open" => show_main_window(app),
                        "quit" => quit_app(app, &closing_tray),
                        _ => {}
                    })
                    .on_tray_icon_event(|tray, event| {
                        if let TrayIconEvent::Click {
                            button: MouseButton::Left,
                            button_state: MouseButtonState::Up,
                            ..
                        } = event
                        {
                            show_main_window(tray.app_handle());
                        }
                    });
                if let Some(icon) = app.default_window_icon().cloned() {
                    tray = tray.icon(icon);
                }
                tray.build(app)?;
            }

            // Bring unfinished shares from the last run back online so receivers can resume.
            tauri::async_runtime::spawn(async move {
                let restored = core::session::restore_send_sessions(&engine).await;
                if !restored.is_empty() {
                    tracing::info!("restored {} send share(s)", restored.len());
                }
            });
            Ok(())
        });

    #[cfg(desktop)]
    let builder = builder.on_window_event(move |window, event| {
        if let WindowEvent::CloseRequested { api, .. } = event {
            let engine = window.state::<Arc<TossEngine>>().inner().clone();
            if engine.has_active_transfers() && !closing.load(Ordering::SeqCst) {
                api.prevent_close();
                let _ = window.hide();
                return;
            }
            if !closing.load(Ordering::SeqCst) {
                api.prevent_close();
                quit_app(window.app_handle(), &closing);
            }
        }
    });

    let builder = builder.invoke_handler(tauri::generate_handler![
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
            commands::get_net_diagnostics,
        ]);

    if let Err(err) = builder.run(tauri::generate_context!()) {
        tracing::error!("Toss failed to start: {err}");
        eprintln!("Toss failed to start: {err}");
    }
}
