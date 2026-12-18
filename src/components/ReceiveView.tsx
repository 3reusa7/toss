import { useEffect, useRef, useState } from "react";
import type {
  CollectionPreview,
  NetDiagnosticsSnapshot,
  ProgressEvent,
  ReadyFile,
} from "../types/toss";
import { NetDiagnosticsPanel } from "./NetDiagnosticsPanel";
import { useI18n } from "../i18n";
import {
  baseName,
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
import { QrScannerModal } from "./ui/QrScannerModal";
import {
  FolderDoneArt,
  FolderReceiveArt,
  IconArrowIn,
  IconCheck,
  IconClose,
  IconFileBadge,
  IconFolder,
  IconFolderBadge,
  IconLock,
  IconOpenFolder,
  IconPaste,
  IconPause,
  IconPlay,
  IconReceive,
  IconRelayBridge,
  IconStop,
  IconWifiOff,
} from "./icons/TossIcons";

export type ReceivePhase = "idle" | "password" | "preview" | "active" | "done";

interface Props {
  phase: ReceivePhase;
  ticket: string;
  password: string;
  preview: CollectionPreview | null;
  progress: ProgressEvent | null;
  diagnostics: NetDiagnosticsSnapshot | null;
  readyFiles: ReadyFile[];
  targetDir: string;
  paused: boolean;
  busy: boolean;
  error: string | null;
  onTicketChange: (value: string) => void;
  onPasswordChange: (value: string) => void;
  onPaste: () => void;
  onPreview: (ticketOverride?: string) => void;
  onUnlock: () => void;
  onCancelPassword: () => void;
  onPickFolder: () => void;
  onSave: () => void;
  onCancelPreview: () => void;
  onPause: () => void;
  onResume: () => void;
  onCancel: () => void;
  onOpenFolder: () => void;
  onOpenFile: (path: string) => void;
  onReset: () => void;
}

const MAX_ACTIVE_LIST = 50;

export function ReceiveView({
  phase,
  ticket,
  password,
  preview,
  progress,
  diagnostics,
  readyFiles,
  targetDir,
  paused,
  busy,
  error,
  onTicketChange,
  onPasswordChange,
  onPaste,
  onPreview,
  onUnlock,
  onCancelPassword,
  onPickFolder,
  onSave,
  onCancelPreview,
  onPause,
  onResume,
  onCancel,
  onOpenFolder,
  onOpenFile,
  onReset,
}: Props) {
  const { t, formatFileCount, formatTransferTitle } = useI18n();
  const inputRef = useRef<HTMLInputElement>(null);
  const [qrOpen, setQrOpen] = useState(false);
  const passwordRef = useRef<HTMLInputElement>(null);

  useEffect(() => {
    if (phase === "idle") {
      inputRef.current?.focus();
    } else if (phase === "password") {
      passwordRef.current?.focus();
    }
  }, [phase]);

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if (phase === "idle" && (event.ctrlKey || event.metaKey) && event.key.toLowerCase() === "v") {
        if (document.activeElement !== inputRef.current) {
          event.preventDefault();
          onPaste();
          inputRef.current?.focus();
        }
      } else if (phase === "preview" && event.key === "Enter" && !busy) {
        event.preventDefault();
        onSave();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [phase, busy, onPaste, onSave]);

  if (phase === "done") {
    return (
      <div className="flex h-full flex-col items-center justify-center gap-5">
        <FolderDoneArt size={172} />
        <div className="flex flex-wrap items-center justify-center gap-3">
          <HandButton onClick={onOpenFolder} icon={<IconOpenFolder size={17} />}>
            {t("receive.openFolder")}
          </HandButton>
          <HandButton variant="ghost" onClick={onReset} icon={<IconReceive size={16} />}>
            {t("receive.receiveAnother")}
          </HandButton>
        </div>
        {error && <p className="text-xs text-danger">{error}</p>}
      </div>
    );
  }

  if (phase === "password") {
    return (
      <div className="flex h-full flex-col items-center justify-center">
        <HandCard className="w-full max-w-[440px]">
          <div className="flex items-center justify-between gap-3">
            <div className="flex items-center gap-2 text-[15px] font-bold text-text-primary">
              <span className="text-sage">
                <IconLock size={18} />
              </span>
              <span>{t("receive.passwordRequired")}</span>
            </div>
            <button
              onClick={onCancelPassword}
              aria-label={t("common.cancel")}
              title={t("common.cancel")}
              className="text-text-secondary transition-colors hover:text-text-primary"
            >
              <IconClose size={14} />
            </button>
          </div>

          <input
            ref={passwordRef}
            type="password"
            value={password}
            onChange={(e) => onPasswordChange(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter" && password.trim().length > 0 && !busy) {
                e.preventDefault();
                onUnlock();
              }
            }}
            placeholder={t("receive.passwordPlaceholder")}
            autoComplete="current-password"
            dir="ltr"
            className="mt-4 w-full border-2 border-ink-lineStrong bg-[#141618] px-3 py-2.5 text-left font-num text-[13px] text-text-primary outline-none focus:border-sage ltr:placeholder:text-left rtl:placeholder:text-right placeholder:font-sans placeholder:text-text-secondary/40"
            style={{ borderRadius: "11px 9px 12px 10px / 10px 12px 9px 11px" }}
          />

          <div className="mt-4 flex items-center justify-between gap-3">
            <HandButton
              onClick={onUnlock}
              loading={busy}
              disabled={password.trim().length === 0}
              icon={<IconLock size={15} />}
            >
              {t("receive.unlockBtn")}
            </HandButton>
            {error && <span className="text-xs text-danger">{error}</span>}
          </div>
        </HandCard>
      </div>
    );
  }

  if (phase === "active" && progress) {
    const totalPercent = percentOf(progress.bytes_done, progress.total_bytes);
    const doneByRel = new Map(readyFiles.map((file) => [file.relative_path, file]));
    const doneByIndex = new Map(readyFiles.map((file) => [file.index, file]));
    const currentIndex = Math.max(0, progress.file_index - 1);
    const items = preview?.items ?? [];
    const windowStart =
      items.length <= MAX_ACTIVE_LIST
        ? 0
        : Math.max(0, Math.min(items.length - MAX_ACTIVE_LIST, currentIndex - 15));
    const visibleEntries = items
      .slice(windowStart, windowStart + MAX_ACTIVE_LIST)
      .map((item, offset) => ({ item, index: windowStart + offset }));
    const hiddenCount = Math.max(0, items.length - visibleEntries.length);
    const isReconnecting = !paused && progress.state === "RECONNECTING";
    const isPaused = paused || progress.state === "PAUSED";
    const isAmber = isPaused || isReconnecting;
    const primaryTitle = formatTransferTitle(
      preview?.display_name ?? "",
      preview?.extra_count,
      progress.current_file,
    );

    return (
      <div className="flex h-full flex-col items-center justify-center">
        <HandCard className="w-full max-w-[540px]">
          <div className="flex items-start justify-between gap-3">
            <div className="min-w-0 text-start">
              <div className="flex items-center gap-2 text-lg font-bold text-paper">
                <span className="shrink-0 text-sage">
                  {preview?.is_folder ? <IconFolderBadge size={19} /> : <IconFileBadge size={19} />}
                </span>
                <span className="truncate" dir="auto" title={primaryTitle}>
                  {primaryTitle}
                </span>
                {preview?.locked && (
                  <span className="shrink-0 text-sage" title={t("transfer.protectedByPassword")}>
                    <IconLock size={15} />
                  </span>
                )}
              </div>
              <div className="mt-0.5 flex flex-wrap items-center gap-1.5 text-[11.5px] text-text-secondary">
                <span className="tabular-nums">{formatFileCount(progress.total_files)}</span>
                <span className="text-text-secondary/50">·</span>
                <span className="ltr-num tabular-nums">{formatBytes(progress.total_bytes)}</span>
                <span className="text-text-secondary/50">·</span>
                {isReconnecting ? (
                  <span className="toss-pulse flex items-center gap-1 font-semibold text-amber">
                    <IconWifiOff size={12} />
                    {t("receive.reconnecting")}
                  </span>
                ) : isPaused ? (
                  <span className="font-semibold text-amber">{t("receive.interrupted")}</span>
                ) : (
                  <span className="max-w-[160px] truncate text-text-secondary/80" dir="auto">
                    {progress.current_file}
                  </span>
                )}
              </div>
            </div>

            <div className="flex shrink-0 items-center gap-2">
              {isPaused ? (
                <HandButton
                  compact
                  onClick={onResume}
                  loading={busy}
                  title={t("receive.resumeTitle")}
                  icon={<IconPlay size={12} />}
                >
                  {t("receive.resume")}
                </HandButton>
              ) : (
                <HandButton
                  compact
                  variant="ghost"
                  onClick={onPause}
                  title={t("receive.pauseTitle")}
                  icon={<IconPause size={12} />}
                >
                  {t("receive.pause")}
                </HandButton>
              )}
              <HandButton
                compact
                variant="danger"
                onClick={onCancel}
                title={t("receive.cancelTitle")}
                icon={<IconStop size={12} />}
              >
                {t("receive.cancel")}
              </HandButton>
            </div>
          </div>

          <div className="mt-4">
            <HandProgressBar percent={totalPercent} tone={isAmber ? "amber" : "sage"} />
          </div>

          <div className="mt-2.5 flex items-center justify-between gap-2 text-[12px] text-text-secondary">
            <span className={`ltr-num tabular-nums ${isAmber ? "text-amber" : "text-sage"}`} dir="ltr">
              {formatPercent(totalPercent)}
            </span>
            <span className="ltr-num tabular-nums" dir="ltr">
              {formatBytes(progress.bytes_done)} / {formatBytes(progress.total_bytes)}
            </span>
            <div className="flex items-center gap-1.5">
              <span className="ltr-num tabular-nums" dir="ltr">
                {formatSpeed(progress.speed_bps)}
              </span>
              <LivePathBadge
                mode={
                  isReconnecting
                    ? "RECONNECTING"
                    : progress.connection_mode ?? (progress.is_relay ? "RELAY" : "DIRECT")
                }
                rttMs={progress.rtt_ms ?? diagnostics?.rtt_ms ?? null}
              />
            </div>
          </div>

          <div
            className="scroll-fade mt-4 max-h-[210px] overflow-y-auto border-2 px-3 py-2"
            style={{
              borderColor: "#2E3338",
              borderRadius: "12px 10px 13px 11px / 11px 13px 10px 12px",
              background: "#141618",
            }}
          >
            {visibleEntries.map(({ item, index }) => {
              const ready = doneByRel.get(item.relative_path) ?? doneByIndex.get(index);
              const isCurrent = !isAmber && index === currentIndex && !ready;
              return (
                <div
                  key={item.relative_path}
                  className="flex items-center justify-between gap-2.5 border-b border-white/[0.04] py-1.5 last:border-b-0"
                >
                  <div className="flex min-w-0 flex-1 items-center gap-2">
                    {ready ? (
                      <span className="shrink-0 text-sage">
                        <IconCheck size={12} />
                      </span>
                    ) : isCurrent ? (
                      <svg
                        className="toss-spin shrink-0 text-sage"
                        width="11"
                        height="11"
                        viewBox="0 0 24 24"
                        fill="none"
                      >
                        <path
                          d="M12 3c5 0 9 4 9 9"
                          stroke="currentColor"
                          strokeWidth="2.6"
                          strokeLinecap="round"
                        />
                      </svg>
                    ) : (
                      <span className="h-1.5 w-1.5 shrink-0 rounded-full bg-ink-lineStrong" />
                    )}
                    <span className="truncate text-[11.5px] text-text-primary" dir="ltr">
                      {item.name}
                    </span>
                  </div>
                  <span className="ltr-num shrink-0 text-[10px] text-text-secondary/80" dir="ltr">
                    {formatBytes(item.size)}
                  </span>
                  {ready ? (
                    <button
                      onClick={() => onOpenFile(ready.full_path)}
                      title={t("receive.openFileTitle")}
                      className="flex shrink-0 items-center gap-1 px-2.5 py-1 text-[10.5px] font-semibold text-paper ink-hover hover:bg-sage-hover active:translate-x-[1px] active:translate-y-[1px]"
                      style={{
                        background: "#52A68E",
                        borderRadius: "7px 5px 8px 6px / 6px 8px 5px 7px",
                      }}
                    >
                      <IconOpenFolder size={12} />
                      {t("receive.openFile")}
                    </button>
                  ) : isCurrent ? (
                    <span className="ltr-num w-[46px] shrink-0 text-end text-[10px] text-sage" dir="ltr">
                      {Math.round(progress.file_percent)}%
                    </span>
                  ) : (
                    <span className="w-[46px] shrink-0" />
                  )}
                </div>
              );
            })}
            {hiddenCount > 0 && (
              <div className="pt-1.5 text-[10.5px] text-text-secondary/70">
                {t("transfer.moreHiddenFiles", { count: formatCount(hiddenCount) })}
              </div>
            )}
          </div>

          <div className="mt-2.5 flex items-center justify-between gap-3 px-0.5">
            <span className="flex shrink-0 items-center gap-1.5 text-[10.5px] text-text-secondary/75">
              {progress.is_relay || progress.connection_mode === "RELAY" ? (
                <IconRelayBridge size={13} />
              ) : isReconnecting ? (
                <IconWifiOff size={13} />
              ) : (
                <IconArrowIn size={13} />
              )}
              {isReconnecting
                ? t("transfer.modeReconnecting")
                : progress.connection_mode === "LOCAL"
                  ? t("transfer.modeLocal")
                  : progress.is_relay || progress.connection_mode === "RELAY"
                    ? t("transfer.modeRelay")
                    : t("transfer.modeDirect")}
            </span>
            <span className="ltr-num tabular-nums text-[10.5px] text-text-secondary/65" dir="ltr">
              {formatCount(progress.file_index)} / {formatCount(progress.total_files)}
            </span>
            <span className="ltr-num min-w-0 truncate text-[10.5px] text-text-secondary/65" dir="ltr">
              {baseName(targetDir)}
            </span>
          </div>

          <NetDiagnosticsPanel
            diagnostics={diagnostics}
            fallbackSpeedBps={progress.speed_bps}
            fallbackMode={
              isReconnecting
                ? "RECONNECTING"
                : progress.connection_mode ?? (progress.is_relay ? "RELAY" : "DIRECT")
            }
          />
        </HandCard>
        {error && (
          <div className="mt-3 text-center">
            <p className="text-xs text-danger">{error}</p>
            {isPaused && (
              <p className="mt-1 text-[11px] text-text-secondary">{t("receive.partialSavedHint")}</p>
            )}
          </div>
        )}
      </div>
    );
  }

  if (phase === "preview" && preview) {
    const primaryTitle = formatTransferTitle(
      preview.display_name,
      preview.extra_count,
      preview.items[0]?.name,
    );
    return (
      <div className="flex h-full flex-col items-center justify-center">
        <HandCard className="w-full max-w-[520px]">
          <div className="flex items-start justify-between gap-4">
            <div className="min-w-0 text-start">
              <div className="flex items-center gap-2 text-lg font-bold text-paper">
                <span className="shrink-0 text-sage">
                  {preview.is_folder ? <IconFolderBadge size={19} /> : <IconFileBadge size={19} />}
                </span>
                <span className="truncate" dir="auto" title={primaryTitle}>
                  {primaryTitle}
                </span>
                {preview.locked && (
                  <span className="shrink-0 text-sage" title={t("transfer.protectedByPassword")}>
                    <IconLock size={15} />
                  </span>
                )}
              </div>
              <div className="mt-0.5 flex items-center gap-1.5 text-[11.5px] text-text-secondary">
                <span className="tabular-nums">{formatFileCount(preview.total_files)}</span>
                <span className="text-text-secondary/50">·</span>
                <span className="ltr-num tabular-nums">{formatBytes(preview.total_bytes)}</span>
              </div>
              {preview.items.length > 1 && (
                <div className="mt-1.5 line-clamp-1 text-[11px] text-text-secondary/80" dir="ltr">
                  {preview.items
                    .slice(0, 3)
                    .map((item) => item.name)
                    .join(" · ")}
                </div>
              )}
            </div>
            <button
              onClick={onCancelPreview}
              aria-label={t("common.cancel")}
              title={t("receive.cancelPreviewTitle")}
              className="mt-0.5 text-text-secondary transition-colors hover:text-text-primary"
            >
              <IconClose size={14} />
            </button>
          </div>

          <button
            onClick={onPickFolder}
            title={t("receive.changeFolderTitle", { path: targetDir })}
            className="mt-4 flex w-full items-center justify-between gap-3 border-2 px-3 py-2.5 text-start ink-hover hover:border-sage"
            style={{
              borderColor: "#2E3338",
              borderRadius: "11px 9px 12px 10px / 10px 12px 9px 11px",
              background: "#141618",
            }}
          >
            <span className="flex shrink-0 items-center gap-2 rounded-md bg-sage/15 px-2 py-0.5 text-sage-soft">
              <IconFolder size={15} />
              <span className="font-num text-[11px] font-semibold" dir="ltr">
                {baseName(targetDir) || t("receive.defaultFolderName")}
              </span>
            </span>
            <span className="min-w-0 flex-1 truncate text-left font-num text-[10.5px] text-text-secondary/65" dir="ltr">
              {targetDir}
            </span>
            <span className="shrink-0 text-[11px] font-semibold text-sage">
              {t("receive.changeFolder")}
            </span>
          </button>

          <div className="mt-4 flex items-center justify-between gap-3">
            <HandButton onClick={onSave} loading={busy} icon={<IconReceive size={16} />}>
              {t("receive.saveBtn")}
            </HandButton>
            <span className="text-[11px] text-text-secondary/65">
              {t("receive.readyToReceive")}
            </span>
          </div>
        </HandCard>
        {error && <p className="mt-3 text-xs text-danger">{error}</p>}
      </div>
    );
  }

  return (
    <div className="flex h-full flex-col items-center justify-center gap-5">
      <FolderReceiveArt size={162} />

      <div className="w-full max-w-[460px]">
        <div
          className="flex items-center gap-2 border-2 px-3 py-2.5 ink-hover focus-within:border-sage"
          style={{
            borderColor: "#3F464D",
            borderRadius: "12px 10px 13px 11px / 11px 13px 10px 12px",
            background: "#1B1E21",
          }}
        >
          <button
            onClick={onPaste}
            aria-label={t("receive.pasteCodeAria")}
            title={t("receive.pasteCodeTitle")}
            className="flex h-7 w-7 shrink-0 items-center justify-center text-text-secondary transition-colors hover:text-sage"
          >
            <IconPaste size={16} />
          </button>
          <input
            ref={inputRef}
            value={ticket}
            onChange={(event) => onTicketChange(event.target.value)}
            onKeyDown={(event) => {
              if (event.key === "Enter" && ticket.trim().length >= 8 && !busy) {
                event.preventDefault();
                onPreview();
              }
            }}
            placeholder={t("receive.ticketPlaceholder")}
            dir="ltr"
            spellCheck={false}
            className="min-w-0 flex-1 bg-transparent text-left font-num text-[11.5px] text-text-primary outline-none ltr:placeholder:text-left rtl:placeholder:text-right placeholder:font-sans placeholder:text-text-secondary/40"
          />
        </div>
        <div className="mt-4 flex flex-wrap items-center justify-center gap-2.5">
          <HandButton
            onClick={() => onPreview()}
            loading={busy}
            disabled={ticket.trim().length < 8}
            icon={<IconReceive size={16} />}
            className="min-w-[148px]"
          >
            {t("receive.receiveBtn")}
          </HandButton>
          <HandButton
            variant="ghost"
            onClick={() => setQrOpen(true)}
            disabled={busy}
            className="min-w-[120px]"
          >
            {t("receive.scanQr")}
          </HandButton>
        </div>
        <QrScannerModal
          open={qrOpen}
          onClose={() => setQrOpen(false)}
          onScan={(scanned) => {
            setQrOpen(false);
            onTicketChange(scanned);
            onPreview(scanned);
          }}
        />
        {error && <p className="mt-3 text-center text-xs text-danger">{error}</p>}
      </div>
    </div>
  );
}
