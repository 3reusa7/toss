# Changelog

All notable changes to **Toss** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.2] - 2026-12-20

### Added
- **Android: received files now work like normal phone files.** Each finished file is copied into the public `Download/Toss/...` folder through MediaStore, so Files, Downloads and Gallery apps can open it; the private copy is removed after the copy succeeds.
- **Android: Open button works.** Opening a received file launches the right viewer app (FileProvider), and opening a folder uses the phone's Files app.
- **Android: foreground transfer service** now starts when receiving begins and stops when it ends.

### Changed
- Windows build now includes the Android bridge code path behind `cfg(target_os = "android")`; desktop behavior is unchanged.

## [0.2.1] - 2026-12-20

### Changed
- **Faster receive start:** the receiver now reuses the connection opened during ticket preview for the transfer itself, so it no longer connects twice or waits idle before data starts flowing.
- **Transfer engine tuning:** updated Turbo v2 congestion controller, buffer pooling, QUIC transport windows, large-file range streaming, and sender-side pipelining.

## [0.1.0] - 2026-12-14

### Added
- **Direct Peer-to-Peer Engine (Iroh 1.7 / QUIC):** Stream files and entire folders directly from sender disk to receiver disk using ephemeral per-session Ed25519 keys, mDNS local network discovery, DNS discovery, and encrypted relay fallback via free public Iroh relays.
- **Connection Modes & Self-Hosted Relay Support:** Strict **Local Network Only** mode (`lan_only`), automatic direct/relay path selection, and optional **Custom Relay URL** in Settings.
- **Inline Streaming BLAKE3 Integrity:** Per-chunk and final end-of-file BLAKE3 verification during transfer without pre-hashing large files during staging.
- **Fast Staging & Tiny-File Packing:** Parallel staging and batch packing for many small files, plus Windows extended-length (`\\?\`) path support beyond `MAX_PATH`.
- **Byte-Level Pause & Resume:** Interruptible transfers saved as `.part` files that resume cleanly from verified byte offsets across matching or renewed `TOSS-...` tickets.
- **Optional Password Protection:** End-to-end session encryption derived with **Argon2id** (OWASP 2024 baseline: `19 MiB`, 2 iterations, 1 lane) and **AES-256-GCM** with domain-separated BLAKE3 subkeys and automatic memory zeroization (`ZeroizeOnDrop`).
- **Compact `TOSS-...` Tickets:** Short Base58 transfer tickets with optional single-use expiration and automatic clipboard clearing after copying.
- **Path & OS Protections:** Strict relative path sanitization blocking traversal, drive/UNC paths, NTFS Alternate Data Streams (`:`), reserved device names, and symlinks/junctions, plus Windows Mark-of-the-Web (`ZoneId=3`) tagging on received files.
- **Incognito Mode (Zero-Trace):** Transfer files without persisting transfer history or metadata to the local SQLite archive.
- **15 Built-in Offline Languages + Instant RTL/LTR:** Automatic system language detection on first launch and instant switching without restart across English, Arabic, Spanish, French, German, Portuguese, Russian, Turkish, Simplified Chinese, Japanese, Korean, Hindi, Indonesian, Italian, and Urdu.
- **Hand-Drawn Charcoal & Sage Desktop UI:** Frameless Tauri v2 desktop window with drag-and-drop, Send, Receive, Archive search/resume, and Settings views.
- **Windows x64 Release Packages:** NSIS installer (`Setup.exe`), Windows Installer (`MSI`), standalone `Portable.exe`, and `SHA256SUMS.txt`.
