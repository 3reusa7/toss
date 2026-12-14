# Examples (`src-tauri/examples`)

## Overview
Contains standalone Rust benchmark examples exercising the `iroh` and `iroh-blobs` transfer and export pipeline outside the Tauri GUI.

## Interface
- `[recv_bench.rs:main]`: Benchmarks P2P collection transfer and multi-concurrency file export across synthetic payloads.

## Invariants
- `[recv_bench.rs:main]` benchmarks transfer and export of `FILES=3000` synthetic files of `FILE_SIZE=20*1024` bytes across export concurrencies `[8, 16, 32, 48]`.
- `[recv_bench.rs:make_store]` configures `FsStore` with `CrashConsistency::ProcessCrash`, `max_write_batch=128`, and `max_write_duration=20ms`.

## Side Effects
- `[recv_bench.rs:main]` removes and recreates `%TEMP%/toss-recv-bench` directories and files, initializes two `FsStore` instances and two `iroh` `Endpoint` (`presets::N0`) instances with `Router`s, transfers blobs over `iroh`, writes exported files, cleans up temporary directories, and prints timing metrics to stdout.

## Verification
- Run: `cargo test --manifest-path src-tauri/Cargo.toml`
