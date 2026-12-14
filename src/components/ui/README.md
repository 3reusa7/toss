# UI Primitives

## Overview
Provides the reusable sketch-styled UI primitives (`HandButton`, `HandCard`, `HandProgressBar`) and the global SVG filter and hatch pattern definitions (`SketchFilterDefs`).

## Interface
- `[HandButton.tsx:HandButton]`: Sketch-bordered button supporting `variant` (`"primary" | "ghost" | "danger" | "soft"`), `icon`, `loading`, and `compact` props.
- `[HandCard.tsx:HandCard]`: Sketch-bordered card container supporting `padded` and `active` props.
- `[HandProgressBar.tsx:HandProgressBar]`: Accessible hatched progress bar supporting `percent`, `tone` (`"sage" | "amber"`), and `height` props.
- `[SketchFilterDefs.tsx:SketchFilterDefs]`: Hidden SVG `<defs>` declaring `#toss-ink-wobble`, `#toss-hatch`, and `#toss-hatch-amber`.

## Invariants
- `[SketchFilterDefs.tsx:SketchFilterDefs]` must be mounted once in the DOM so `#toss-ink-wobble`, `#toss-hatch`, and `#toss-hatch-amber` resolve for `[HandButton.tsx:HandButton]`, `[HandCard.tsx:HandCard]`, and `[HandProgressBar.tsx:HandProgressBar]`.
- `[HandButton.tsx:HandButton]` defaults `type` to `"button"` and sets `disabled={disabled || loading}`.
- `[HandProgressBar.tsx:HandProgressBar]` clamps `percent` to `[0, 100]` (treating non-finite numbers as `0`) and renders `role="progressbar"` with `aria-valuenow`, `aria-valuemin={0}`, and `aria-valuemax={100}`.

## Side Effects
- None

## Verification
- Run: `npm run build`
