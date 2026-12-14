# Types

## Overview
Defines TypeScript interfaces and union types shared across views, hooks, and Tauri IPC payloads.

## Interface
- `[toss.ts:View]`: `"send" | "receive" | "archive" | "settings"`.
- `[toss.ts:FileMeta]`: File metadata (`name`, `relative_path`, `size`, `hash`).
- `[toss.ts:SendSession]`: Active send session (`transfer_id`, `ticket`, `total_files`, `total_bytes`, `items`).
- `[toss.ts:CollectionPreview]`: Ticket preview payload (`ticket`, `total_files`, `total_bytes`, `items`).
- `[toss.ts:SendPrepEvent]`: Hashing/preparation progress event payload.
- `[toss.ts:ProgressEvent]`: Active transfer progress event payload.
- `[toss.ts:FileReadyEvent]`: Individual received file completion event payload.
- `[toss.ts:TransferDoneEvent]`: Transfer completion event payload.
- `[toss.ts:TransferErrorEvent]`: Transfer error event payload.
- `[toss.ts:ArchiveRecord]`: Persisted transfer history record.
- `[toss.ts:AppSettings]`: Persisted application settings (`download_dir`).
- `[toss.ts:ReadyFile]`: UI representation of a completed incoming file (`file_name`, `full_path`, `index`).

## Invariants
- `[toss.ts:View]` restricts navigation views to `"send" | "receive" | "archive" | "settings"`.
- `[toss.ts:ArchiveRecord]` restricts `direction` to `"SEND" | "RECEIVE"` and `status` to `"COMPLETED" | "IN_PROGRESS" | "PAUSED" | "FAILED" | "CANCELED"`.

## Side Effects
- None

## Verification
- Run: `npm run build`
