# Icons

## Overview
Provides hand-drawn SVG icon components and decorative folder illustrations styled with the global `#toss-ink-wobble` ink displacement filter.

## Interface
- `[TossIcons.tsx:IconSend]`: Upload/send arrow icon.
- `[TossIcons.tsx:IconReceive]`: Download/receive arrow icon.
- `[TossIcons.tsx:IconSearch]`: Magnifying glass search icon.
- `[TossIcons.tsx:IconArchive]`: Clock/history archive icon.
- `[TossIcons.tsx:IconSettings]`: Gear settings icon.
- `[TossIcons.tsx:IconCopy]`: Overlapping sheets copy icon.
- `[TossIcons.tsx:IconCheck]`: Checkmark confirmation icon.
- `[TossIcons.tsx:IconPaste]`: Clipboard paste icon.
- `[TossIcons.tsx:IconStop]`: Rounded square stop icon.
- `[TossIcons.tsx:IconFolder]`: Closed folder icon.
- `[TossIcons.tsx:IconOpenFolder]`: Open folder icon.
- `[TossIcons.tsx:IconTrash]`: Trash bin delete icon.
- `[TossIcons.tsx:IconClose]`: Cross close icon.
- `[TossIcons.tsx:IconMinimize]`: Window minimize dash icon.
- `[TossIcons.tsx:IconMaximize]`: Window maximize square icon.
- `[TossIcons.tsx:IconBolt]`: Direct-transfer lightning bolt icon.
- `[TossIcons.tsx:IconBridge]`: Relay-transfer bridge arch icon.
- `[TossIcons.tsx:IconDirectBolt]`: Alias of `[TossIcons.tsx:IconBolt]`.
- `[TossIcons.tsx:IconRelayBridge]`: Alias of `[TossIcons.tsx:IconBridge]`.
- `[TossIcons.tsx:IconArrowIn]`: Downward arrow onto tray icon.
- `[TossIcons.tsx:FolderDropArt]`: Idle send dropzone folder artwork (`size`, `dragging`).
- `[TossIcons.tsx:FolderReceiveArt]`: Idle receive folder artwork (`size`, `dragging`).
- `[TossIcons.tsx:FolderDoneArt]`: Receive completion folder artwork (`size`).

## Invariants
- `[TossIcons.tsx:Base]` defaults `size` to `20` and `strokeWidth` to `1.8` on a `0 0 24 24` viewBox, marks SVGs `aria-hidden`, and applies `filter: "url(#toss-ink-wobble)"`.
- `[TossIcons.tsx:FolderDropArt]`, `[TossIcons.tsx:FolderReceiveArt]`, and `[TossIcons.tsx:FolderDoneArt]` mark decorative SVGs/containers `aria-hidden` and depend on `#toss-ink-wobble` being present in the DOM.

## Side Effects
- None

## Verification
- Run: `npm run build`
