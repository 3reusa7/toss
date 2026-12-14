# Components

## Overview
Implements the application's primary views (`SendView`, `ReceiveView`, `ArchiveView`, `SettingsView`) and navigation `Sidebar`, composed from local UI primitives and icons.

## Interface
- `[ArchiveView.tsx:ArchiveView]`: Searchable transfer history list with resend, open-folder, resume, and clear actions.
- `[ReceiveView.tsx:ReceiveView]`: Four-phase receive workflow view (`idle`, `preview`, `active`, `done`).
- `[ReceiveView.tsx:ReceivePhase]`: Union type `"idle" | "preview" | "active" | "done"`.
- `[SendView.tsx:SendView]`: Send workflow view rendering preparation progress, idle drag-and-drop zone, or active session ticket and progress.
- `[SettingsView.tsx:SettingsView]`: Download directory picker and save view.
- `[Sidebar.tsx:Sidebar]`: Navigation rail switching between `"send"`, `"receive"`, `"archive"`, and `"settings"`.
- `./icons/README.md`: Hand-drawn SVG icons and decorative folder artwork.
- `./ui/README.md`: Reusable sketch UI primitives and global SVG filter/pattern definitions.

## Invariants
- `[ReceiveView.tsx:ReceiveView]` renders mutually exclusive UI for `"idle"`, `"preview"`, `"active"`, and `"done"`, requires `progress` in `"active"` and `preview` in `"preview"`, and disables preview submission when `ticket.trim().length < 8`.
- `[SendView.tsx:SendView]` renders preparation UI when `!session && prep`, idle dropzone when `!session`, and the active session card when `session` is present.
- `[ArchiveView.tsx:ArchiveView]` treats `"COMPLETED"` records as 100% progress and only invokes `onOpen` for completed `"RECEIVE"` records with a truthy `target_dir`.
- `[Sidebar.tsx:Sidebar]` binds navigation buttons strictly to `View` values `"send"`, `"receive"`, `"archive"`, and `"settings"`.

## Side Effects
- None

## Verification
- Run: `npm run build`
