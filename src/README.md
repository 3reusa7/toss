# Toss Frontend (`src`)

## Overview
Coordinates the Toss React frontend: mounts the application shell, manages transfer/archive/settings state, bridges Tauri IPC commands and native window/drag-drop/clipboard/dialog APIs, and provides display formatting helpers.

## Interface
- `[App.tsx:App]`: Root RTL application component managing views, transfer state, and Tauri IPC calls.
- `[format.ts:formatBytes]`: Human-readable byte size formatter (`B`, `KB`, `MB`, `GB`).
- `[format.ts:formatSpeed]`: Transfer speed formatter (`MB/s`, `KB/s`).
- `[format.ts:formatPercent]`: Rounded clamped percentage string formatter.
- `[format.ts:shortTicket]`: Truncates tickets longer than 34 characters.
- `[format.ts:baseName]`: Extracts the final path segment across `/` and `\`.
- `[format.ts:statusLabels]`: Arabic status label map for transfer states.
- `[format.ts:percentOf]`: Computes clamped `[0, 100]` completion percentage.
- `[main.tsx:main.tsx]`: Entry point loading fonts/styles and mounting `App` to `#root`.
- `./components/README.md`: Application views, sidebar, UI primitives, and icons.
- `./hooks/README.md`: Tauri event subscription hook.
- `./types/README.md`: Shared TypeScript types for views, IPC payloads, and events.

## Invariants
- `[App.tsx:App]` scopes incoming progress, file-ready, done, and error events to the active `sendIdRef` or `recvIdRef` transfer ID.
- `[App.tsx:App]` mounts `SketchFilterDefs` at the root RTL shell (`dir="rtl"`) and debounces archive search refreshes by 180 ms when `view === "archive"`.
- `[format.ts:formatBytes]`, `[format.ts:formatSpeed]`, `[format.ts:formatPercent]`, and `[format.ts:percentOf]` handle non-finite/non-positive inputs safely and clamp percentages to `[0, 100]`.
- `[main.tsx:main.tsx]` requires a DOM element with id `"root"` to mount `<App />` in `React.StrictMode`.

## Side Effects
- `[App.tsx:App]` invokes Tauri backend commands: `get_archive`, `get_settings`, `start_send`, `cancel_transfer`, `preview_ticket`, `start_receive`, `open_path`, `resend_transfer`, `clear_archive`, and `update_settings`.
- `[App.tsx:WindowControls]` mutates native window state (`minimize`, `toggleMaximize`, `close`) via `getCurrentWindow()`, and `[App.tsx:App]` attaches a webview drag-drop listener via `getCurrentWebview().onDragDropEvent`.
- `[App.tsx:App]` opens native dialogs via `@tauri-apps/plugin-dialog` (`open`) and reads/writes the OS clipboard via `@tauri-apps/plugin-clipboard-manager` (`readText`, `writeText`).
- `[App.tsx:App]` creates and clears `setTimeout` timers; `[main.tsx:main.tsx]` renders into `#root`.

## Verification
- Run: `npm run build`
