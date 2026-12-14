<div align="center">

![Toss — Your files. Your devices. No cloud storage.](docs/assets/banner.png)

# Toss

**Toss — Your files. Your devices. No cloud storage.**

A free, open-source, peer-to-peer desktop file transfer application built with **Rust**, **Tauri v2**, **Iroh (QUIC)**, and **React/TypeScript** — wrapped in a calm charcoal and sage-green hand-drawn interface.

<p>
  <a href="https://github.com/3reusa7/toss/releases/download/v0.1.0/Toss_v0.1.0_Windows_x64_Setup.exe">
    <img src="https://img.shields.io/badge/Download_for_Windows-Setup.exe_(v0.1.0)-52A68E?style=for-the-badge&logo=windows&logoColor=FFF8E7&labelColor=1F2225" alt="Download for Windows" height="44" />
  </a>
</p>

<p>
  <a href="https://github.com/3reusa7/toss/releases/tag/v0.1.0">All Downloads (v0.1.0)</a>
  &nbsp;·&nbsp;
  <a href="https://github.com/3reusa7/toss/releases/download/v0.1.0/Toss_v0.1.0_Windows_x64_Portable.exe">Portable (.exe)</a>
  &nbsp;·&nbsp;
  <a href="https://github.com/3reusa7/toss/releases/download/v0.1.0/Toss_v0.1.0_Windows_x64.msi">MSI Installer</a>
  &nbsp;·&nbsp;
  <a href="https://github.com/3reusa7/toss/releases/download/v0.1.0/SHA256SUMS.txt">SHA256SUMS.txt</a>
  &nbsp;·&nbsp;
  <a href="./README.ar.md">العربية (Arabic README)</a>
</p>

<p>
  <a href="https://github.com/3reusa7/toss/releases/tag/v0.1.0"><img src="https://img.shields.io/badge/Release-v0.1.0-52A68E?style=flat-square&labelColor=1F2225" alt="Release v0.1.0" /></a>
  <img src="https://img.shields.io/badge/Platform-Windows_x64-2F7361?style=flat-square&labelColor=1F2225" alt="Platform Windows x64" />
  <a href="./LICENSE"><img src="https://img.shields.io/badge/License-GPL--3.0-52A68E?style=flat-square&labelColor=1F2225" alt="License GPL-3.0" /></a>
  <img src="https://img.shields.io/badge/Languages-15_Built--in-2F7361?style=flat-square&labelColor=1F2225" alt="15 Built-in Languages" />
  <img src="https://img.shields.io/badge/Price-100%25_Free_·_No_Ads_·_No_Accounts-52A68E?style=flat-square&labelColor=1F2225" alt="100% Free, No Ads, No Accounts" />
</p>

</div>

---

## Why Toss?

Most file-sharing tools upload your files to someone else's cloud servers, impose artificial file-size limits, require sign-ups, or put speed behind paid subscriptions.

**Toss takes a direct approach:**

- **100% Free Forever:** No ads, no subscriptions, no paid tiers, no mandatory accounts, and no tracking.
- **No Cloud File Storage:** Your files stream straight from the sender's disk to the receiver's disk. Toss has no backend storage servers holding your data.
- **No Server-Side Size Caps:** Send single files, multi-gigabyte media, or deep folder trees directly between your devices.
- **Offline & Local-Network Ready:** Works on your local network via mDNS (even without internet), or across the internet using Iroh (QUIC) peer-to-peer discovery and encrypted relay fallback.

---

## Screenshots

<table>
  <tr>
    <td align="center" width="50%">
      <img src="docs/assets/screenshot-send.png" alt="Toss Send View" width="100%" /><br />
      <sub><strong>Send</strong> — Drag &amp; drop files or folders, optionally add a password, and share a compact <code>TOSS-...</code> code.</sub>
    </td>
    <td align="center" width="50%">
      <img src="docs/assets/screenshot-receive.png" alt="Toss Receive View" width="100%" /><br />
      <sub><strong>Receive</strong> — Paste a <code>TOSS-...</code> code, preview files before saving, and resume interrupted transfers.</sub>
    </td>
  </tr>
  <tr>
    <td align="center" width="50%">
      <img src="docs/assets/screenshot-settings.png" alt="Toss Settings View" width="100%" /><br />
      <sub><strong>Settings</strong> — Configure save folder, 15 offline languages, LAN-only mode, Incognito mode, and custom relay URL.</sub>
    </td>
    <td align="center" width="50%">
      <img src="docs/assets/screenshot-arabic-rtl.png" alt="Toss Arabic RTL Interface" width="100%" /><br />
      <sub><strong>Instant RTL &amp; Multilingual UI</strong> — Full right-to-left layout switching without restarting the app.</sub>
    </td>
  </tr>
</table>

---

## Key Features

- **Direct Peer-to-Peer over QUIC (Iroh 1.7):** Establishes encrypted direct connections using local mDNS discovery and DNS lookup, with automatic encrypted relay fallback when strict NATs or firewalls block UDP hole-punching.
- **Permanent Zero Operating Cost:** Runs on open-source Iroh defaults (`RelayMode::Default` free public relays + LAN mDNS + DNS discovery) with **no API keys, no user accounts, no telemetry, and no paid cloud infrastructure**. You can also set a self-hosted **Custom relay URL** in Settings.
- **Honest Relay Behavior:** Local network and direct P2P paths transfer directly between your devices. When strict symmetric NATs or corporate firewalls force traffic through shared free public relays, throughput and latency depend on public relay load and geographical distance; switch on **Local network only** on LAN or configure a custom relay URL for dedicated routing.
- **Inline Streaming BLAKE3 Verification:** Computes per-chunk and final end-of-file BLAKE3 hashes on the fly during transfer without pre-hashing huge files during staging, preserving 100% original file bytes.
- **Folder Trees & Tiny-File Batching:** Stages nested folders efficiently with bounded memory, packs batches of small files to reduce stream overhead, and supports Windows extended-length paths (`\\?\`) beyond `MAX_PATH`.
- **Byte-Level Pause & Resume:** Pause or recover interrupted transfers cleanly from verified `.part` byte offsets across the same or a new `TOSS-...` ticket.
- **Optional Password Protection (E2EE):** Protect transfers with a password using **Argon2id** key derivation and **AES-256-GCM** authenticated encryption.
- **Compact `TOSS-...` Codes:** Short Base58 transfer tickets with optional single-use expiration and automatic clipboard clearing after copying.
- **Incognito Mode (Zero-Trace):** Send or receive without writing any transfer history or metadata to the local SQLite archive.
- **15 Built-in Offline Languages:** Automatically detects your OS language on first launch and switches languages and `RTL`/`LTR` layout direction instantly.

---

## How to Use

### Sending Files or Folders
1. Open **Toss** on the **Send** tab.
2. *(Optional)* Click the lock icon to protect the transfer with a password.
3. Drag and drop files or a folder into the drop zone—or click **Select files** / **Select folder**.
4. Copy the generated `TOSS-...` code and share it with the receiver. Keep Toss open until the transfer completes.

### Receiving Files
1. Open **Toss** on the **Receive** tab.
2. Paste the `TOSS-...` code (or click the paste icon / press `Ctrl+V`).
3. If the sender set a password, enter it to unlock the file list.
4. Review the file/folder preview, confirm your destination folder, and click **Save**.

---

## Download & Installation (Windows x64)

Download any package directly from [**GitHub Releases (v0.1.0)**](https://github.com/3reusa7/toss/releases/tag/v0.1.0):

| Package | Type | Best For | Direct Download |
| :--- | :--- | :--- | :--- |
| `Toss_v0.1.0_Windows_x64_Setup.exe` | NSIS Installer | Most Windows users (Recommended) | [Download Setup.exe](https://github.com/3reusa7/toss/releases/download/v0.1.0/Toss_v0.1.0_Windows_x64_Setup.exe) |
| `Toss_v0.1.0_Windows_x64.msi` | Windows Installer (MSI) | Enterprise / standard MSI deployment | [Download MSI](https://github.com/3reusa7/toss/releases/download/v0.1.0/Toss_v0.1.0_Windows_x64.msi) |
| `Toss_v0.1.0_Windows_x64_Portable.exe` | Standalone Executable | USB drives / zero installation | [Download Portable.exe](https://github.com/3reusa7/toss/releases/download/v0.1.0/Toss_v0.1.0_Windows_x64_Portable.exe) |
| `SHA256SUMS.txt` | Checksums | Verifying file integrity | [Download SHA256SUMS.txt](https://github.com/3reusa7/toss/releases/download/v0.1.0/SHA256SUMS.txt) |

### Verify File Integrity (SHA-256)
In PowerShell or Command Prompt, verify any downloaded binary against [`SHA256SUMS.txt`](https://github.com/3reusa7/toss/releases/download/v0.1.0/SHA256SUMS.txt):

```powershell
certutil -hashfile Toss_v0.1.0_Windows_x64_Setup.exe SHA256
```

> **Windows SmartScreen Note:** As an independent open-source release without a commercial EV code-signing certificate yet, Windows SmartScreen may display *"Windows protected your PC"* on first launch. Click **More info → Run anyway**, verify the hash against `SHA256SUMS.txt`, or inspect and build the app from source below.

---

## Privacy & Encryption

Toss is built from the ground up so your files stay strictly between your devices:

| Layer | Implementation in Toss |
| :--- | :--- |
| **Transport Security** | **QUIC + TLS 1.3** via Iroh 1.7 with a fresh ephemeral **Ed25519** keypair generated per transfer session. |
| **Optional Password E2EE** | **Argon2id** (OWASP 2024 baseline: `19 MiB` memory, 2 iterations, 1 lane) derives a master secret → domain-separated **BLAKE3** keys (`manifest`, `chunk`, `verify`, `auth`) → **AES-256-GCM** AEAD encryption. Keys are wrapped in `Zeroizing` and cleared on drop (`ZeroizeOnDrop`). |
| **Chunk Integrity** | Every chunk and final end-of-file boundary is verified inline using **BLAKE3**. |
| **Path & OS Hardening** | Strict relative path sanitization blocks directory traversal (`..`), drive/UNC paths, NTFS Alternate Data Streams (`:`), reserved Windows device names (`CON`, `PRN`, `NUL`, `COM1`–`LPT9`), and symlinks/NTFS junctions. Received files on Windows are tagged with Mark-of-the-Web (`ZoneId=3`). |
| **Local Data & Logs** | Transfer history is stored locally in SQLite inside your app data folder (skipped completely when **Incognito mode** is active). Local diagnostic logs rotate at `2 MiB` in `%LOCALAPPDATA%\Toss\toss.log`. |
| **Telemetry & Accounts** | **None.** Zero analytics, zero crash-reporting servers, zero accounts. |

For security details and vulnerability reporting, see [SECURITY.md](./SECURITY.md).

---

## Supported Languages (15)

| Code | Language | Native Name | Direction |
| :--- | :--- | :--- | :--- |
| `en` | English | English | LTR |
| `ar` | Arabic | العربية | RTL |
| `es` | Spanish | Español | LTR |
| `fr` | French | Français | LTR |
| `de` | German | Deutsch | LTR |
| `pt` | Portuguese | Português | LTR |
| `ru` | Russian | Русский | LTR |
| `tr` | Turkish | Türkçe | LTR |
| `zh` | Simplified Chinese | 简体中文 | LTR |
| `ja` | Japanese | 日本語 | LTR |
| `ko` | Korean | 한국어 | LTR |
| `hi` | Hindi | हिन्दी | LTR |
| `id` | Indonesian | Bahasa Indonesia | LTR |
| `it` | Italian | Italiano | LTR |
| `ur` | Urdu | اردو | RTL |

---

## Build from Source

### Prerequisites
- **Node.js** 20+ and **npm**
- **Rust** toolchain (`rustup`, stable `1.91+`)
- **Windows:** Visual Studio C++ Build Tools & WebView2 (preinstalled on Windows 10/11)

### Steps
```bash
git clone https://github.com/3reusa7/toss.git
cd toss
npm install
npm run test:i18n
npm run build
cargo test --manifest-path src-tauri/Cargo.toml --release
npm run tauri build
```

Built installers and executables appear in `src-tauri/target/release/bundle/` and `src-tauri/target/release/toss.exe`.

---

## Contributing & Changelog

- Read [CHANGELOG.md](./CHANGELOG.md) for full release notes.
- Bug reports, improvements, and new translations are welcome!
  1. Copy `src/i18n/locales/en.json` to `src/i18n/locales/<code>.json` and translate values naturally while keeping `{placeholder}` tokens intact.
  2. Register the locale in `src/i18n/manifest.ts` and `scripts/verify-i18n.mjs`.
  3. Run `npm run test:i18n` to verify 100% key and placeholder parity.

---

## License

Licensed under the **GNU General Public License v3.0 (`GPL-3.0`)**. See [LICENSE](./LICENSE) for full terms.
