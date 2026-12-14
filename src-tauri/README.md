# Toss Tauri Crate (`src-tauri`)

## Overview
Root of the Rust/Tauri desktop crate containing the build script and coordinating the backend application source (`./src/README.md`) and benchmark examples (`./examples/README.md`).

## Interface
- `[build.rs:main]`: Executes `tauri_build::build()` at compile time to generate Tauri context and Windows resources.
- `./src/README.md`: Tauri application entrypoint, IPC commands, SQLite persistence, and `iroh` P2P engine.
- `./examples/README.md`: Standalone `iroh-blobs` receive and export throughput benchmark.

## Invariants
- None

## Side Effects
- `[build.rs:main]` runs `tauri_build::build()` during Cargo compilation.

## Verification
- Run: `cargo test --manifest-path src-tauri/Cargo.toml`
