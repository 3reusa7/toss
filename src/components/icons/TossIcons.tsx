import type { SVGProps } from "react";

interface IconProps {
  size?: number;
  className?: string;
  strokeWidth?: number;
}

function Base({
  size = 20,
  className = "",
  strokeWidth = 2.1,
  children,
  ...rest
}: IconProps & SVGProps<SVGSVGElement>) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 24 24"
      fill="none"
      stroke="currentColor"
      strokeWidth={strokeWidth}
      strokeLinecap="round"
      strokeLinejoin="round"
      className={className}
      style={{ filter: "url(#toss-ink-wobble)" }}
      aria-hidden
      {...rest}
    >
      {children}
    </svg>
  );
}

/** Hand-drawn paper airplane launching upward-right (mirrors in RTL). */
export function IconSend({ className = "", ...props }: IconProps) {
  return (
    <Base {...props} className={["rtl:-scale-x-100", className].filter(Boolean).join(" ")}>
      <path
        d="M21 3.5 3.6 10.7l6.9 2.9 2.9 6.9z"
        fill="currentColor"
        fillOpacity="0.16"
      />
      <path d="M21 3.5 10.5 13.6" />
      <path d="M10.5 13.6l1.3 4.8" />
    </Base>
  );
}

/** Hand-drawn open inbox tray with a bold incoming downward arrow. */
export function IconReceive(props: IconProps) {
  return (
    <Base {...props}>
      <path
        d="M3.8 14.2v3.6c0 1.4 1.1 2.4 2.4 2.4h11.6c1.3 0 2.4-1 2.4-2.4v-3.6l-3.4-1.3h-2.5l-1.1 2h-2.4l-1.1-2H7.2z"
        fill="currentColor"
        fillOpacity="0.18"
      />
      <path d="M12 3.4v8.8" />
      <path d="M8.1 8.8 12 12.7l3.9-3.9" />
    </Base>
  );
}

/** Hand-drawn archive file box / stacked folders with label slot. */
export function IconArchive(props: IconProps) {
  return (
    <Base {...props}>
      <path d="M6 4.4h12l1.6 3.8H4.4z" fill="currentColor" fillOpacity="0.18" />
      <rect x="3.8" y="8.2" width="16.4" height="11.8" rx="2.2" fill="currentColor" fillOpacity="0.1" />
      <path d="M9.4 13h5.2" />
      <path d="M7.8 4.4v-1h8.4v1" opacity="0.7" />
    </Base>
  );
}

/** Hand-drawn two horizontal sliders with distinct knobs. */
export function IconSettings(props: IconProps) {
  return (
    <Base {...props}>
      <path d="M4 8h5.2M14.4 8H20" />
      <circle cx="11.8" cy="8" r="2.6" fill="currentColor" fillOpacity="0.22" />
      <path d="M4 16h2.6M11.8 16H20" />
      <circle cx="9.2" cy="16" r="2.6" fill="currentColor" fillOpacity="0.22" />
    </Base>
  );
}

/** Hand-drawn open folder with a peeking document sheet. */
export function IconOpenFolder(props: IconProps) {
  return (
    <Base {...props}>
      <path
        d="M12.2 4.2h4.2l2 2.2v4.6H11V5.4c0-.7.5-1.2 1.2-1.2z"
        fill="currentColor"
        fillOpacity="0.24"
      />
      <path d="M3.5 8.2c0-1.1.9-2 2-2h3l1.6 1.8h2" />
      <path
        d="M3.6 18.6 5.9 11.4c.3-.8 1-1.3 1.9-1.3h11.6c.9 0 1.5.8 1.2 1.7l-1.9 5.6c-.3.8-1 1.3-1.9 1.3H5.2c-1 0-1.9-.6-1.6-1.4z"
        fill="currentColor"
        fillOpacity="0.15"
      />
    </Base>
  );
}

/** Hand-drawn overlapping copy cards. */
export function IconCopy(props: IconProps) {
  return (
    <Base {...props}>
      <rect
        x="8.6"
        y="8.4"
        width="11"
        height="11.6"
        rx="2.4"
        fill="currentColor"
        fillOpacity="0.18"
      />
      <path d="M15.6 8.2V6.4c0-1.2-1-2.2-2.2-2.2H6.4c-1.2 0-2.2 1-2.2 2.2v7.6c0 1.2 1 2.2 2.2 2.2h2" />
    </Base>
  );
}

/** Bold sage-style hand-drawn checkmark. */
export function IconCheck(props: IconProps) {
  return (
    <Base {...props}>
      <circle cx="12" cy="12" r="9" fill="currentColor" fillOpacity="0.14" stroke="none" />
      <path d="M4.8 12.6 9.5 17.4 19.4 6.8" strokeWidth={2.5} />
    </Base>
  );
}

/** Hand-drawn search magnifying glass. */
export function IconSearch(props: IconProps) {
  return (
    <Base {...props}>
      <circle cx="10.6" cy="10.6" r="6.2" fill="currentColor" fillOpacity="0.12" />
      <path d="M15.4 15.4 20 20" />
    </Base>
  );
}

/** Hand-drawn clipboard paste icon. */
export function IconPaste(props: IconProps) {
  return (
    <Base {...props}>
      <path
        d="M9 4.8H7.4c-1.1 0-2 .9-2 2v11.2c0 1.1.9 2 2 2h9.2c1.1 0 2-.9 2-2V6.8c0-1.1-.9-2-2-2H15"
        fill="currentColor"
        fillOpacity="0.14"
      />
      <rect x="8.8" y="3.2" width="6.4" height="3.2" rx="1.1" fill="currentColor" fillOpacity="0.22" />
      <path d="M9.4 12.2h5.2M9.4 15.8h3.4" />
    </Base>
  );
}

/** Rounded hand-drawn stop square. */
export function IconStop(props: IconProps) {
  return (
    <Base {...props}>
      <rect
        x="6.2"
        y="6.2"
        width="11.6"
        height="11.6"
        rx="2.8"
        fill="currentColor"
        fillOpacity="0.9"
      />
    </Base>
  );
}

/** Hand-drawn folder icon & badge beside display_name. */
export function IconFolder(props: IconProps) {
  return (
    <Base {...props}>
      <path
        d="M3.6 7.8c0-1.2.9-2.1 2.1-2.1h3.5l2 2.2h7.1c1.2 0 2.1.9 2.1 2.1v7.2c0 1.2-.9 2.1-2.1 2.1H5.7c-1.2 0-2.1-.9-2.1-2.1z"
        fill="currentColor"
        fillOpacity="0.18"
      />
      <path d="M3.8 10.6h16.4" />
    </Base>
  );
}

/** Sketched single-document icon & badge beside display_name. */
export function IconFile(props: IconProps) {
  return (
    <Base {...props}>
      <path
        d="M6.2 4.2h7.6l4.2 4.2v10.2c0 1.1-.9 2-2 2H6.2c-1.1 0-2-.9-2-2V6.2c0-1.1.9-2 2-2z"
        fill="currentColor"
        fillOpacity="0.15"
      />
      <path d="M13.6 4.2v4.4h4.4" />
      <path d="M8.2 12.8h7.6M8.2 16.2h5.2" />
    </Base>
  );
}

export const IconFolderBadge = IconFolder;
export const IconFileBadge = IconFile;

/** Hand-drawn trash bin for clearing archive history. */
export function IconTrash(props: IconProps) {
  return (
    <Base {...props}>
      <path d="M4.6 7.2h14.8" />
      <path d="M9.2 7.2V5.3c0-.8.6-1.4 1.4-1.4h2.8c.8 0 1.4.6 1.4 1.4v1.9" />
      <path
        d="M6.4 7.4l1 11c.1 1 .9 1.7 1.9 1.7h5.4c1 0 1.8-.7 1.9-1.7l1-11z"
        fill="currentColor"
        fillOpacity="0.14"
      />
      <path d="M10.2 11.1v5.2M13.8 11.1v5.2" />
    </Base>
  );
}

export function IconClose({ size = 12, className = "" }: IconProps) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 12 12"
      fill="none"
      stroke="currentColor"
      strokeWidth={1.45}
      strokeLinecap="round"
      className={className}
      aria-hidden
    >
      <path d="M1.75 1.75 10.25 10.25M10.25 1.75 1.75 10.25" />
    </svg>
  );
}

export function IconMinimize({ size = 12, className = "" }: IconProps) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 12 12"
      fill="none"
      stroke="currentColor"
      strokeWidth={1.45}
      strokeLinecap="round"
      className={className}
      aria-hidden
    >
      <path d="M1.5 6h9" />
    </svg>
  );
}

export function IconMaximize({ size = 12, className = "" }: IconProps) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 12 12"
      fill="none"
      stroke="currentColor"
      strokeWidth={1.35}
      className={className}
      aria-hidden
    >
      <rect x="1.75" y="1.75" width="8.5" height="8.5" rx="1" />
    </svg>
  );
}

export function IconRestore({ size = 12, className = "" }: IconProps) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 12 12"
      fill="none"
      stroke="currentColor"
      strokeWidth={1.3}
      className={className}
      aria-hidden
    >
      <rect x="1.75" y="3.5" width="6.75" height="6.75" rx="0.9" />
      <path d="M3.75 3.5V2.3c0-.3.25-.55.55-.55h5.4c.3 0 .55.25.55.55v5.4c0 .3-.25.55-.55.55H8.5" />
    </svg>
  );
}

export function IconBolt(props: IconProps) {
  return (
    <Base {...props}>
      <path
        d="M13.2 3.5 6.4 13h4.6l-.9 7.4 7-9.6h-4.7z"
        fill="currentColor"
        fillOpacity="0.2"
      />
    </Base>
  );
}

export function IconBridge(props: IconProps) {
  return (
    <Base {...props}>
      <path d="M3.5 16.4c0-5 3.8-9 8.5-9s8.5 4 8.5 9" />
      <path d="M3.5 16.4h17" />
      <circle cx="7.2" cy="13.3" r="1.2" fill="currentColor" fillOpacity="0.3" />
      <circle cx="16.8" cy="13.3" r="1.2" fill="currentColor" fillOpacity="0.3" />
    </Base>
  );
}

export const IconDirectBolt = IconBolt;
export const IconRelayBridge = IconBridge;

export function IconArrowIn(props: IconProps) {
  return (
    <Base {...props}>
      <path d="M12 4.5v10.2M8.2 11.2l3.8 3.8 3.8-3.8" />
      <path d="M5.5 19.4h13" />
    </Base>
  );
}

/** Chunky hand-drawn closed padlock. */
export function IconLock(props: IconProps) {
  return (
    <Base {...props}>
      <rect
        x="4.8"
        y="10.2"
        width="14.4"
        height="10"
        rx="2.8"
        fill="currentColor"
        fillOpacity="0.2"
      />
      <path d="M8.1 10.2V7.4a3.9 3.9 0 0 1 7.8 0v2.8" />
      <circle cx="12" cy="14.9" r="1.3" fill="currentColor" stroke="none" />
      <path d="M12 15.8v1.8" />
    </Base>
  );
}

/** Chunky hand-drawn unlocked padlock (distinct raised shackle). */
export function IconUnlock(props: IconProps) {
  return (
    <Base {...props}>
      <rect
        x="4.8"
        y="10.4"
        width="14.4"
        height="9.8"
        rx="2.8"
        fill="currentColor"
        fillOpacity="0.14"
      />
      <path d="M8.1 10.4V7.2a3.9 3.9 0 0 1 7.4-1.6" />
      <circle cx="12" cy="15.1" r="1.3" fill="currentColor" stroke="none" />
    </Base>
  );
}

/** Clean rounded hand-drawn dual pause bars. */
export function IconPause(props: IconProps) {
  return (
    <Base {...props}>
      <rect
        x="6.2"
        y="5.2"
        width="4.1"
        height="13.6"
        rx="1.6"
        fill="currentColor"
        fillOpacity="0.88"
      />
      <rect
        x="13.7"
        y="5.2"
        width="4.1"
        height="13.6"
        rx="1.6"
        fill="currentColor"
        fillOpacity="0.88"
      />
    </Base>
  );
}

export function IconPlay(props: IconProps) {
  return (
    <Base {...props}>
      <path
        d="M7.2 5.2 18.6 12 7.2 18.8z"
        fill="currentColor"
        fillOpacity="0.88"
        strokeLinejoin="round"
      />
    </Base>
  );
}

export function IconWifiOff(props: IconProps) {
  return (
    <Base {...props}>
      <path d="M4.5 9.5a11.5 11.5 0 0 1 15 0" />
      <path d="M7.8 13.1a6.6 6.6 0 0 1 8.4 0" />
      <circle cx="12" cy="17.2" r="1.3" fill="currentColor" stroke="none" />
    </Base>
  );
}

/** Hand-drawn globe icon for language selector. */
export function IconGlobe(props: IconProps) {
  return (
    <Base {...props}>
      <circle cx="12" cy="12" r="8.6" fill="currentColor" fillOpacity="0.1" />
      <ellipse cx="12" cy="12" rx="3.8" ry="8.6" />
      <path d="M3.8 9.2h16.4M3.8 14.8h16.4" />
    </Base>
  );
}

/** Hand-drawn chevron down icon for dropdown controls. */
export function IconChevronDown(props: IconProps) {
  return (
    <Base {...props}>
      <path d="m6.5 9.5 5.5 5.2 5.5-5.2" />
    </Base>
  );
}

/** Decorative folder with sheets — the idle send artwork. */
export function FolderDropArt({ size = 148, dragging = false }: { size?: number; dragging?: boolean }) {
  return (
    <div className={dragging ? "art-drag" : ""} aria-hidden>
      <svg width={size} height={size * 0.82} viewBox="0 0 180 148" fill="none">
        <g className="art-float" style={{ transformOrigin: "90px 100px" }}>
          <path
            d="M34 55c0-5 4-9 9-9h30l11 12h47c5 0 9 4 9 9v53c0 5-4 9-9 9H43c-5 0-9-4-9-9z"
            fill="#3D8B75"
            stroke="#8FD8C3"
            strokeWidth="2.4"
            style={{ filter: "url(#toss-ink-wobble)" }}
          />
          <path
            d="M40 66c0-4 3-7 7-7h28l10 11h44c4 0 7 3 7 7v42c0 4-3 7-7 7H47c-4 0-7-3-7-7z"
            fill="#52A68E"
            stroke="#C3ECE0"
            strokeWidth="2"
            style={{ filter: "url(#toss-ink-wobble)" }}
          />
          <g className="art-paper">
            <path
              d="M94 24h27l7 8v20c0 3-2 5-5 5H99c-3 0-5-2-5-5V29c0-3 2-5 5-5z"
              fill="#F3E9CE"
              stroke="#2F7361"
              strokeWidth="1.7"
              style={{ filter: "url(#toss-ink-wobble)" }}
            />
            <path d="M100 36h16M100 42h13" stroke="#2F7361" strokeWidth="1.5" strokeLinecap="round" opacity="0.8" />
          </g>
          <g className="art-paper">
            <path
              d="M66 30h32l8 9v23c0 3-2 5-5 5H71c-3 0-5-2-5-5z"
              fill="#FFF8E7"
              stroke="#2F7361"
              strokeWidth="1.8"
              style={{ filter: "url(#toss-ink-wobble)" }}
            />
            <path d="M75 45h22M75 51h18M75 57h14" stroke="#2F7361" strokeWidth="1.7" strokeLinecap="round" />
            <path d="M75 37h11" stroke="#2F7361" strokeWidth="1.7" strokeLinecap="round" opacity="0.55" />
          </g>
          <path
            d="M60 26c9-8 22-11 34-8"
            stroke="#C3ECE0"
            strokeWidth="2"
            strokeLinecap="round"
            strokeDasharray="2 7"
          />
          <path d="M93 15.5 96 20l-5 .7" stroke="#C3ECE0" strokeWidth="2" strokeLinecap="round" />
        </g>
      </svg>
    </div>
  );
}

/** Folder receiving a sheet — the idle receive artwork. */
export function FolderReceiveArt({ size = 150, dragging = false }: { size?: number; dragging?: boolean }) {
  return (
    <div className={dragging ? "art-drag" : ""} aria-hidden>
      <svg width={size} height={size * 0.78} viewBox="0 0 180 140" fill="none">
        <g className="art-float" style={{ transformOrigin: "90px 96px" }}>
          <path
            d="M40 58c0-5 4-9 9-9h29l10 11h45c5 0 9 4 9 9v44c0 5-4 9-9 9H49c-5 0-9-4-9-9z"
            fill="#2F7361"
            stroke="#8FD8C3"
            strokeWidth="2.2"
            style={{ filter: "url(#toss-ink-wobble)" }}
          />
          <path
            d="M46 68c0-4 3-7 7-7h27l9 10h40c4 0 7 3 7 7v30c0 4-3 7-7 7H53c-4 0-7-3-7-7z"
            fill="#52A68E"
            stroke="#C3ECE0"
            strokeWidth="1.8"
            style={{ filter: "url(#toss-ink-wobble)" }}
          />
          <g className="art-paper">
            <path
              d="M80 8h22l7 8v18c0 3-2 5-5 5H81c-3 0-5-2-5-5V13c0-3 2-5 4-5z"
              fill="#FFF8E7"
              stroke="#2F7361"
              strokeWidth="1.7"
              style={{ filter: "url(#toss-ink-wobble)" }}
            />
            <path d="M86 20h14M86 25h11M86 30h8" stroke="#2F7361" strokeWidth="1.5" strokeLinecap="round" />
          </g>
          <path
            d="M90 44v12M85.5 51.5 90 56l4.5-4.5"
            stroke="#C3ECE0"
            strokeWidth="2"
            strokeLinecap="round"
            strokeLinejoin="round"
          />
        </g>
      </svg>
    </div>
  );
}

/** Folder with a sage check — the receive success artwork. */
export function FolderDoneArt({ size = 140 }: { size?: number }) {
  return (
    <svg width={size} height={size * 0.8} viewBox="0 0 180 144" fill="none" aria-hidden>
      <path
        d="M36 50c0-5 4-9 9-9h30l11 12h48c5 0 9 4 9 9v54c0 5-4 9-9 9H45c-5 0-9-4-9-9z"
        fill="#1F2225"
        stroke="#3F464D"
        strokeWidth="2"
        style={{ filter: "url(#toss-ink-wobble)" }}
      />
      <path
        d="M48 62c0-4 3-7 7-7h27l10 10h39c4 0 7 3 7 7v35c0 4-3 7-7 7H55c-4 0-7-3-7-7z"
        fill="#2F7361"
        stroke="#52A68E"
        strokeWidth="2"
        style={{ filter: "url(#toss-ink-wobble)" }}
      />
      <g style={{ filter: "url(#toss-ink-wobble)" }}>
        <circle cx="126" cy="52" r="25" fill="#52A68E" stroke="#121416" strokeWidth="3" />
        <circle cx="126" cy="52" r="31" stroke="#C3ECE0" strokeWidth="1.5" strokeDasharray="3 6" opacity="0.7" />
        <path d="M114 52.5l8 8 16-17" stroke="#FFF8E7" strokeWidth="3.4" strokeLinecap="round" strokeLinejoin="round" />
      </g>
    </svg>
  );
}
