# Toss Backend (`src-tauri/src`)

## Overview
Implements the Tauri desktop application entrypoint, IPC command handlers, and IPC-safe structured error types integrating the `db` persistence layer and `engine` P2P transfer core.

## Interface
- `[commands.rs:start_send]`: Tauri command starting a P2P send session for selected paths.
- `[commands.rs:preview_ticket]`: Tauri command fetching remote collection metadata for a ticket.
- `[commands.rs:start_receive]`: Tauri command starting or resuming a P2P receive session.
- `[commands.rs:cancel_transfer]`: Tauri command canceling an active or pending transfer.
- `[commands.rs:resend_transfer]`: Tauri command refreshing and returning a send ticket.
- `[commands.rs:open_path]`: Tauri command opening a local file or folder with the OS default handler.
- `[commands.rs:get_archive]`: Tauri command returning transfer history records.
- `[commands.rs:clear_archive]`: Tauri command clearing non-active archive records.
- `[commands.rs:get_settings]`: Tauri command reading persisted `AppSettings`.
- `[commands.rs:update_settings]`: Tauri command validating, creating, and persisting `download_dir`.
- `[error.rs:AppError]`: Application error enum serializing into IPC-safe structured `{ code, params }` payloads.
- `[error.rs:AppError::engine]`: Logs internal engine errors via `tracing::warn!` and maps to `AppError::Engine`.
- `[error.rs:AppResult]`: Result type alias `Result<T, AppError>`.
- `[main.rs:main]`: Application entrypoint configuring tracing, Tauri plugins, window setup, and managed `Arc<Engine>` state.
- `./db/README.md`: SQLite persistence layer for transfers, items, file cache, and settings.
- `./engine/README.md`: Core P2P transfer engine built on `iroh` and `iroh-blobs`.

## Invariants
- `[error.rs:AppError]` ensures all errors crossing the Tauri IPC boundary serialize to machine-readable error codes (`{ code, params }`) localized by the frontend; `[error.rs:AppError::engine]` logs the internal cause via `tracing::warn!` and stores an empty string in `AppError::Engine(String::new())`.
- `[commands.rs:open_path]` requires the target path to exist on disk or returns `AppError::Missing`.
- `[commands.rs:update_settings]` rejects empty or whitespace-only `download_dir` values with `AppError::Path`.
- `[main.rs:main]` initializes `Engine` via `tauri::async_runtime::block_on` during Tauri `setup` and manages `Arc<Engine>` state before handling commands.

## Side Effects
- `[main.rs:main]` initializes the global `tracing_subscriber`, registers `tauri_plugin_dialog` and `tauri_plugin_clipboard_manager`, constructs the `'main'` `WebviewWindow`, initializes `Engine`, and runs the Tauri event loop.
- `[commands.rs:open_path]` spawns a blocking task to open a path with the OS default application via `opener::open`.
- `[commands.rs:update_settings]` creates `download_dir` on disk via `std::fs::create_dir_all` and updates SQLite settings.
- `[commands.rs:clear_archive]` deletes non-in-progress archive records from SQLite.
- `[commands.rs:start_send]`, `[commands.rs:preview_ticket]`, `[commands.rs:start_receive]`, `[commands.rs:cancel_transfer]`, `[commands.rs:resend_transfer]` delegate to `engine::iroh_p2p` (disk, `FsStore`, SQLite, background tasks, and `iroh` P2P network).

## Verification
- Run: `cargo test --manifest-path src-tauri/Cargo.toml`
