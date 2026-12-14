# Security Policy

## Supported Versions

| Version | Supported |
| :--- | :--- |
| `0.1.x` | Yes |

## Reporting a Vulnerability

If you discover a security vulnerability in **Toss**, please report it privately so it can be investigated and patched before public disclosure.

- **Preferred method:** Open a private report via [GitHub Security Advisories](https://github.com/3reusa7/toss/security/advisories/new).
- Please **do not** open public GitHub issues for unpatched security vulnerabilities.
- Include clear reproduction steps, affected version, OS environment, and impact details if possible.

## Security & Privacy Architecture

Toss is designed around direct peer-to-peer transfers with zero cloud file storage and zero telemetry:

- **Transport Security:** Connections run over QUIC with TLS 1.3 via **Iroh 1.7**, using a fresh ephemeral Ed25519 `SecretKey` generated per transfer session.
- **Optional Password Protection (E2EE):**
  - Key derivation uses **Argon2id** (`19 MiB` memory, `2` iterations, `1` lane, 32-byte master secret).
  - Domain-separated **BLAKE3** subkeys isolate manifest encryption, chunk encryption, verification-hash encryption, and constant-time session authentication proof.
  - Payloads are sealed with **AES-256-GCM** AEAD, and sensitive key material is cleared on drop (`ZeroizeOnDrop`).
- **Data Integrity:** File chunks and final end-of-file streams are verified inline using **BLAKE3**.
- **Filesystem Safety (`path_guard`):** Incoming paths are sanitized to reject directory traversal (`..`), absolute/UNC/drive paths, NTFS Alternate Data Streams (`:`), reserved Windows device names (`CON`, `PRN`, `NUL`, `COM1`–`LPT9`, etc.), and symlinks/NTFS junctions. Received files on Windows receive Mark-of-the-Web (`ZoneId=3`).
- **Webview Hardening:** Strict Content Security Policy (`default-src 'self'; script-src 'self'; connect-src 'self'; object-src 'none'; frame-ancestors 'none'`) configured in `src-tauri/tauri.conf.json`.
- **Local Data Footprint:** Local transfer history is stored only on your device in SQLite inside the Tauri app data directory (disabled when **Incognito mode** is enabled). Size-rotating diagnostic logs (`2 MiB` max) are stored locally at `%LOCALAPPDATA%\Toss\toss.log`.

## Verifying Downloads

Always verify downloaded Windows release binaries against `SHA256SUMS.txt` from the official [GitHub Releases](https://github.com/3reusa7/toss/releases) page:

```powershell
certutil -hashfile Toss_v0.1.0_Windows_x64_Setup.exe SHA256
```

> **Note on Windows SmartScreen:** Release `v0.1.0` is an independent open-source build without a commercial EV code-signing certificate. If Windows SmartScreen prompts on first launch, verify the SHA-256 hash against `SHA256SUMS.txt` or build directly from source.
