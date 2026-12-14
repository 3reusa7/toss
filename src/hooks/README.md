# Hooks

## Overview
Contains custom React hooks bridging Tauri backend events into component state.

## Interface
- `[useTauriEvents.ts:useTauriEvents]`: Subscribes to transfer progress, send-preparation, file-ready, completion, and error events from the Tauri backend.

## Invariants
- `[useTauriEvents.ts:useTauriEvents]` runs its effect once on mount (`[]` dependency list), so callers must pass referentially stable callbacks in `handlers`.
- `[useTauriEvents.ts:useTauriEvents]` guards async registration with a `cancelled` flag so listeners resolved after unmount are immediately disposed.

## Side Effects
- `[useTauriEvents.ts:useTauriEvents]` attaches and detaches `@tauri-apps/api/event` `listen` subscriptions for `"toss://progress"`, `"toss://send-prep"`, `"toss://file-ready"`, `"toss://transfer-done"`, and `"toss://transfer-error"`.

## Verification
- Run: `npm run build`
