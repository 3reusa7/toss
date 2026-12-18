import type {
  NetDiagnosticsSnapshot,
  ProgressEvent,
  SendPrepEvent,
  SendSession,
} from "../types/toss";
import { NetDiagnosticsPanel } from "./NetDiagnosticsPanel";
import { useI18n } from "../i18n";
import {
  formatBytes,
  formatCount,
  formatPercent,
  formatSpeed,
  percentOf,
} from "../utils/format";
import { HandButton } from "./ui/HandButton";
import { HandCard } from "./ui/HandCard";
import { HandProgressBar } from "./ui/HandProgressBar";
import { LivePathBadge } from "./ui/LivePathBadge";
import { TicketQrCode } from "./ui/TicketQrCode";
import {
  FolderDropArt,
  IconCheck,
  IconCopy,
  IconDirectBolt,
  IconFileBadge,
  IconFolder,
  IconFolderBadge,
  IconLock,
  IconPause,
  IconPlay,
  IconRelayBridge,
  IconSend,
  IconStop,
  IconUnlock,
} from "./icons/TossIcons";

interface Props {
  session: SendSession | null;
  progress: ProgressEvent | null;
  diagnostics: NetDiagnosticsSnapshot | null;
  prep: SendPrepEvent | null;
  busy: boolean;
  dragging: boolean;
  copied: boolean;
  paused: boolean;
  lockOpen: boolean;
  password: string;
  error: string | null;
  onToggleLock: () => void;
  onPasswordChange: (value: string) => void;
  onPickFiles: () => void;
  onPickFolder: () => void;
  onPause: () => void;
  onResume: () => void;
  onStop: () => void;
  onCopy: () => void;
}

const MAX_SEND_LIST = 50;

export function SendView({
  session,
  progress,
  diagnostics,
  prep,
  busy,
  dragging,
  copied,
  paused,
  lockOpen,
  password,
  error,
  onToggleLock,
  onPasswordChange,
  onPickFiles,
  onPickFolder,
  onPause,
  onResume,
  onStop,
  onCopy,
}: Props) {
  const { t, formatFileCount, formatTransferTitle } = useI18n();

  if (!session && prep) {
    const percent = percentOf(prep.bytes_done, prep.total_bytes);
    const titleName = formatTransferTitle(prep.display_name, prep.extra_count, prep.name);
    return (
      <div className="flex h-full flex-col items-center justify-center">
        <HandCard className="w-full max-w-[520px]">
          <div className="flex items-start justify-between gap-4">
            <div className="min-w-0 text-start">
              <div className="flex items-center gap-2 text-lg font-bold text-paper">
                <span className="shrink-0 text-sage">
                  {prep.is_folder ? <IconFolderBadge size={19} /> : <IconFileBadge size={19} />}
                </span>
                <span className="truncate" dir="auto" title={titleName}>
                  {titleName}
                </span>
              </div>
              <div className="mt-0.5 flex items-center gap-1.5 text-[11.5px] text-text-secondary">
                <span className="tabular-nums">{formatFileCount(prep.total_files)}</span>
                <span className="text-text-secondary/50">·</span>
                <span className="ltr-num tabular-nums">{formatBytes(prep.total_bytes)}</span>
              </div>
            </div>
            <span className="shrink-0 text-[11px] font-semibold text-sage">
              {t("send.preparing")}
            </span>
          </div>

          <div className="mt-4">
            <HandProgressBar percent={percent} />
          </div>

          <div className="mt-2.5 flex items-center justify-between text-[12px] text-text-secondary">
            <span className="ltr-num tabular-nums text-sage" dir="ltr">
              {formatPercent(percent)}
            </span>
            <span className="ltr-num tabular-nums" dir="ltr">
              {formatBytes(prep.bytes_done)} / {formatBytes(prep.total_bytes)}
            </span>
            <span className="ltr-num tabular-nums" dir="ltr">
              {formatSpeed(prep.speed_bps)}
            </span>
          </div>

          <div className="mt-2 flex items-center justify-between">
            <span className="text-[10.5px] text-text-secondary/65">
              <span className="ltr-num tabular-nums text-sage" dir="ltr">
                {formatCount(prep.files_per_sec)}
              </span>{" "}
              {t("send.filesPerSecUnit")}
            </span>
            <span className="ltr-num tabular-nums text-[10.5px] text-text-secondary/65" dir="ltr">
              {formatCount(prep.index)} / {formatCount(prep.total_files)}
            </span>
          </div>
        </HandCard>
        {error && <p className="mt-3 text-xs text-danger">{error}</p>}
      </div>
    );
  }

  if (!session) {
    return (
      <div className="flex h-full flex-col">
        <div
          className={[
            "relative flex w-full flex-1 flex-col items-center justify-center gap-5 border-2 border-dashed p-6 transition-all duration-150",
            dragging ? "dropzone-drag scale-[1.004]" : "",
          ].join(" ")}
          style={{
            borderColor: dragging ? "#52A68E" : "#3F464D",
            borderRadius: "26px 20px 28px 22px / 22px 28px 20px 26px",
            background: "#1F2225",
          }}
        >
          <span
            aria-hidden
            className="pointer-events-none absolute inset-[6px] border border-ink-line/50"
            style={{
              borderRadius: "22px 17px 24px 19px / 19px 24px 17px 22px",
              filter: "url(#toss-ink-wobble)",
            }}
          />
          <FolderDropArt dragging={dragging} size={184} />
          <div className="flex flex-wrap items-center justify-center gap-3">
            <HandButton
              onClick={onPickFiles}
              loading={busy}
              icon={<IconSend size={17} />}
              className="min-w-[164px]"
            >
              {t("send.pickFiles")}
            </HandButton>
            <HandButton
              variant="ghost"
              onClick={onPickFolder}
              disabled={busy}
              icon={<IconFolder size={17} />}
              className="min-w-[144px]"
            >
              {t("send.pickFolder")}
            </HandButton>
          </div>

          <div className="flex flex-wrap items-center justify-center gap-2.5">
            <button
              type="button"
              onClick={onToggleLock}
              aria-label={t("send.optionalPassword")}
              title={
                lockOpen || password
                  ? t("send.optionalPasswordRemoveTitle")
                  : t("send.optionalPasswordAddTitle")
              }
              className={[
                "inline-flex items-center gap-1.5 border px-3 py-1.5 text-[11.5px] font-semibold ink-hover",
                lockOpen || password
                  ? "border-sage/70 bg-sage/15 text-sage-soft"
                  : "border-ink-line bg-[#141618] text-text-secondary hover:border-ink-lineStrong hover:text-text-primary",
              ].join(" ")}
              style={{ borderRadius: "10px 8px 11px 9px / 9px 11px 8px 10px" }}
            >
              {lockOpen || password ? <IconLock size={14} /> : <IconUnlock size={14} />}
              <span>{t("send.optionalPassword")}</span>
            </button>

            {lockOpen && (
              <input
                type="password"
                value={password}
                onChange={(e) => onPasswordChange(e.target.value)}
                placeholder={t("send.passwordPlaceholder")}
                autoComplete="new-password"
                dir="ltr"
                className="w-[180px] border-2 border-ink-line bg-[#141618] px-3 py-1 text-left font-num text-[12px] text-text-primary outline-none focus:border-sage ltr:placeholder:text-left rtl:placeholder:text-right placeholder:font-sans placeholder:text-text-secondary/45"
                style={{ borderRadius: "10px 8px 11px 9px / 9px 11px 8px 10px" }}
              />
            )}
          </div>

          {error && <p className="text-xs text-danger">{error}</p>}
        </div>
      </div>
    );
  }

  const totalPercent = progress ? percentOf(progress.bytes_done, progress.total_bytes) : 0;
  const isSingle = session.total_files === 1;
  const visibleItems = session.items.slice(0, MAX_SEND_LIST);
  const hiddenCount = Math.max(0, session.items.length - visibleItems.length);
  const isPaused = paused || progress?.state === "PAUSED";
  const primaryTitle = formatTransferTitle(
    session.display_name,
    session.extra_count,
    session.items[0]?.name,
  );

  return (
    <div className="flex h-full flex-col items-center justify-center">
      <HandCard className="w-full max-w-[540px]">
        <div className="flex items-start justify-between gap-3">
          <div className="min-w-0 text-start">
            <div className="flex items-center gap-2 text-lg font-bold text-paper">
              <span className="shrink-0 text-sage">
                {session.is_folder ? <IconFolderBadge size={19} /> : <IconFileBadge size={19} />}
              </span>
              <span className="truncate" dir="auto" title={primaryTitle}>
                {primaryTitle}
              </span>
              {session.locked && (
                <span className="shrink-0 text-sage" title={t("transfer.protectedByPassword")}>
                  <IconLock size={15} />
                </span>
              )}
            </div>
            <div className="mt-0.5 flex flex-wrap items-center gap-1.5 text-[11.5px] text-text-secondary">
              <span className="tabular-nums">{formatFileCount(session.total_files)}</span>
              <span className="text-text-secondary/50">·</span>
              <span className="ltr-num tabular-nums">{formatBytes(session.total_bytes)}</span>
              {!isSingle && progress?.current_file && (
                <>
                  <span className="text-text-secondary/50">·</span>
                  <span className="max-w-[180px] truncate text-text-secondary/75" dir="auto">
                    {progress.current_file}
                  </span>
                </>
              )}
            </div>
          </div>

          <div className="flex shrink-0 items-center gap-2">
            {isPaused ? (
              <HandButton
                compact
                onClick={onResume}
                title={t("send.resumeTitle")}
                icon={<IconPlay size={12} />}
              >
                {t("send.resume")}
              </HandButton>
            ) : (
              <HandButton
                compact
                variant="ghost"
                onClick={onPause}
                title={t("send.pauseTitle")}
                icon={<IconPause size={12} />}
              >
                {t("send.pause")}
              </HandButton>
            )}
            <button
              onClick={onStop}
              aria-label={t("send.stopAria")}
              title={t("send.stopTitle")}
              className="relative flex h-9 w-9 shrink-0 items-center justify-center text-paper ink-hover active:translate-x-[2px] active:translate-y-[2px]"
              style={{ background: "#E05A5A", borderRadius: "999px", boxShadow: "2px 2px 0 #0B0D0E" }}
            >
              <IconStop size={16} />
            </button>
          </div>
        </div>

        <div className="mt-4">
          <HandProgressBar percent={totalPercent} tone={isPaused ? "amber" : "sage"} />
        </div>

        <div className="mt-2.5 flex items-center justify-between gap-2 text-[12px] text-text-secondary">
          <span className={`ltr-num tabular-nums ${isPaused ? "text-amber" : "text-sage"}`} dir="ltr">
            {formatPercent(totalPercent)}
          </span>
          <span className="ltr-num tabular-nums" dir="ltr">
            {formatBytes(progress?.bytes_done ?? 0)} / {formatBytes(session.total_bytes)}
          </span>
          <div className="flex items-center gap-1.5">
            <span className="ltr-num tabular-nums" dir="ltr">
              {formatSpeed(progress?.speed_bps ?? 0)}
            </span>
            <LivePathBadge
              mode={
                session.lan_only
                  ? "LOCAL"
                  : progress?.connection_mode ?? (progress?.is_relay ? "RELAY" : "DIRECT")
              }
              rttMs={progress?.rtt_ms ?? diagnostics?.rtt_ms ?? null}
            />
          </div>
        </div>

        {!isSingle && (
          <div
            className="scroll-fade mt-3.5 max-h-[126px] overflow-y-auto border-2 px-3 py-1.5"
            style={{
              borderColor: "#2E3338",
              borderRadius: "12px 10px 13px 11px / 11px 13px 10px 12px",
              background: "#141618",
            }}
          >
            {visibleItems.map((item) => (
              <div
                key={item.relative_path}
                className="flex items-center justify-between gap-3 border-b border-white/[0.04] py-1 last:border-b-0"
              >
                <span className="min-w-0 flex-1 truncate text-[11px] text-text-primary" dir="ltr">
                  {item.relative_path}
                </span>
                <span className="ltr-num shrink-0 text-[10px] text-text-secondary/75" dir="ltr">
                  {formatBytes(item.size)}
                </span>
              </div>
            ))}
            {hiddenCount > 0 && (
              <div className="pt-1 text-[10px] text-text-secondary/65">
                {t("transfer.moreHiddenFiles", { count: formatCount(hiddenCount) })}
              </div>
            )}
          </div>
        )}

        <div className="mt-4 flex flex-wrap items-center gap-3 sm:flex-nowrap">
          <TicketQrCode ticket={session.ticket} size={92} />
          <button
            type="button"
            onClick={onCopy}
            aria-label={t("send.copyCode")}
            title={copied ? t("send.copiedTitle") : t("send.copyCodeTitle")}
            className="flex min-w-0 flex-1 items-center gap-2.5 border-2 px-3 py-2 text-start ink-hover hover:border-sage active:translate-x-[1px] active:translate-y-[1px]"
            style={{
              borderColor: copied ? "#52A68E" : "#2E3338",
              borderRadius: "11px 9px 12px 10px / 10px 12px 9px 11px",
              background: copied ? "rgba(82,166,142,0.08)" : "#141618",
            }}
          >
            <span
              className={[
                "flex h-7 w-7 shrink-0 items-center justify-center transition-transform duration-150",
                copied ? "scale-110 text-sage" : "text-sage",
              ].join(" ")}
            >
              {copied ? <IconCheck size={17} /> : <IconCopy size={16} />}
            </span>
            <span
              className="ltr-num min-w-0 flex-1 truncate text-left font-mono text-[11.5px] text-paper/90"
              dir="ltr"
              title={session.ticket}
            >
              {session.ticket}
            </span>
            <span
              className={[
                "inline-flex shrink-0 items-center gap-1 rounded-md px-2 py-0.5 text-[11px] font-semibold transition-colors",
                copied ? "bg-sage/20 text-sage-soft" : "text-sage",
              ].join(" ")}
            >
              {copied ? (
                <>
                  <span>{t("send.copied")}</span>
                  <IconCheck size={12} />
                </>
              ) : (
                t("send.copyCode")
              )}
            </span>
          </button>
        </div>

        <div className="mt-2.5 flex items-center justify-between px-0.5">
          <span className="flex items-center gap-1.5 text-[10.5px] text-text-secondary/75">
            {progress?.is_relay || progress?.connection_mode === "RELAY" ? (
              <IconRelayBridge size={13} />
            ) : (
              <IconDirectBolt size={13} />
            )}
            {session.lan_only
              ? t("transfer.modeLocal")
              : progress
                ? progress.state === "RECONNECTING" || progress.connection_mode === "RECONNECTING"
                  ? t("transfer.modeReconnecting")
                  : progress.connection_mode === "LOCAL"
                    ? t("transfer.modeLocal")
                    : progress.is_relay || progress.connection_mode === "RELAY"
                      ? t("transfer.modeRelay")
                      : t("transfer.modeDirect")
                : t("send.statusReady")}
          </span>
          <span className="ltr-num tabular-nums text-[10.5px] text-text-secondary/65" dir="ltr">
            {progress
              ? `${formatCount(progress.file_index)} / ${formatCount(progress.total_files)}`
              : `1 / ${formatCount(session.total_files)}`}
          </span>
        </div>

        {(progress || diagnostics) && (
          <NetDiagnosticsPanel
            diagnostics={diagnostics}
            fallbackSpeedBps={progress?.speed_bps ?? 0}
            fallbackMode={
              session.lan_only
                ? "LOCAL"
                : progress?.connection_mode ?? (progress?.is_relay ? "RELAY" : "DIRECT")
            }
          />
        )}
      </HandCard>

      {error && <p className="mt-3 text-xs text-danger">{error}</p>}
    </div>
  );
}
