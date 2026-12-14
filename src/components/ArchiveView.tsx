import { useEffect, useState } from "react";
import type { ArchiveRecord } from "../types/toss";
import { useI18n, type TranslationKey } from "../i18n";
import { formatBytes, formatCount, percentOf } from "../utils/format";
import { HandButton } from "./ui/HandButton";
import { HandProgressBar } from "./ui/HandProgressBar";
import {
  IconArchive,
  IconClose,
  IconFileBadge,
  IconFolderBadge,
  IconLock,
  IconOpenFolder,
  IconPlay,
  IconReceive,
  IconSearch,
  IconSend,
  IconTrash,
} from "./icons/TossIcons";

interface Props {
  records: ArchiveRecord[];
  busyId: string | null;
  error: string | null;
  query: string;
  onQuery: (value: string) => void;
  onOpen: (record: ArchiveRecord) => void;
  onResume: (record: ArchiveRecord) => void;
  onClear: () => void;
}

const statusTone: Record<string, string> = {
  COMPLETED: "text-sage",
  IN_PROGRESS: "text-sage",
  PAUSED: "text-amber",
  FAILED: "text-amber",
  CANCELED: "text-text-secondary",
};

export function ArchiveView({
  records,
  busyId,
  error,
  query,
  onQuery,
  onOpen,
  onResume,
  onClear,
}: Props) {
  const { t, formatFileCount, formatItemCount, formatTransferTitle } = useI18n();
  const [confirmClear, setConfirmClear] = useState(false);

  useEffect(() => {
    if (records.length === 0) {
      setConfirmClear(false);
    }
  }, [records.length]);

  return (
    <div className="flex h-full flex-col">
      <div className="mb-3.5 flex items-center gap-3">
        <div
          className="flex min-w-0 flex-1 items-center gap-2 border-2 px-3 py-2 focus-within:border-sage"
          style={{
            borderColor: "#2E3338",
            borderRadius: "11px 9px 12px 10px / 10px 12px 9px 11px",
            background: "#1B1E21",
          }}
        >
          <span className="shrink-0 text-text-secondary/70">
            <IconSearch size={14} />
          </span>
          <input
            value={query}
            onChange={(event) => onQuery(event.target.value)}
            placeholder={t("archive.searchPlaceholder")}
            spellCheck={false}
            className="min-w-0 flex-1 bg-transparent text-[12px] text-text-primary outline-none placeholder:text-text-secondary/40"
          />
          {query && (
            <button
              onClick={() => onQuery("")}
              aria-label={t("archive.clearSearch")}
              title={t("archive.clearSearch")}
              className="shrink-0 text-text-secondary/60 transition-colors hover:text-text-primary"
            >
              <IconClose size={11} />
            </button>
          )}
        </div>

        <span className="shrink-0 text-[11.5px] text-text-secondary/75 tabular-nums">
          {formatItemCount(records.length)}
        </span>

        <div className="flex shrink-0 items-center gap-2">
          {confirmClear ? (
            <div className="flex items-center gap-1.5">
              <HandButton
                compact
                variant="danger"
                onClick={() => {
                  setConfirmClear(false);
                  onClear();
                }}
              >
                {t("archive.confirm")}
              </HandButton>
              <HandButton compact variant="ghost" onClick={() => setConfirmClear(false)}>
                {t("archive.cancel")}
              </HandButton>
            </div>
          ) : (
            <button
              onClick={() => records.length > 0 && setConfirmClear(true)}
              disabled={records.length === 0}
              aria-label={t("archive.clearHistoryAria")}
              title={t("archive.clearHistoryTitle")}
              className="flex h-8 w-8 items-center justify-center rounded-lg text-text-secondary/70 transition-colors hover:bg-ink-card hover:text-danger disabled:cursor-not-allowed disabled:opacity-35"
            >
              <IconTrash size={17} />
            </button>
          )}
        </div>
      </div>

      {error && (
        <div
          role="alert"
          className="mb-3 flex items-center justify-between gap-2 border-2 border-danger/50 bg-danger/10 px-3.5 py-2 text-xs font-semibold text-danger"
          style={{ borderRadius: "11px 9px 12px 10px / 10px 12px 9px 11px" }}
        >
          <span>{error}</span>
        </div>
      )}

      {records.length === 0 ? (
        <div className="flex flex-1 flex-col items-center justify-center gap-3 text-text-secondary/50">
          <IconArchive size={44} />
          <span className="text-xs">
            {query.trim() ? t("archive.emptySearch") : t("archive.emptyList")}
          </span>
        </div>
      ) : (
        <div className="flex min-h-0 flex-1 flex-col gap-2.5 overflow-y-auto pb-1 pe-1">
          {records.map((record) => {
            const pending = record.direction === "RECEIVE" && record.status !== "COMPLETED";
            const percent =
              record.status === "COMPLETED"
                ? 100
                : percentOf(record.bytes_transferred, record.total_bytes);
            const isSend = record.direction === "SEND";
            const titleName = formatTransferTitle(
              record.display_name,
              record.extra_count,
              record.files[0],
            );
            const statusKey = `status.${record.status}` as TranslationKey;
            const statusText = isSend
              ? record.status === "CANCELED"
                ? t("archive.canceledBadge")
                : t("archive.sentBadge")
              : pending
                ? t("archive.interruptedPercent", { percent: Math.round(percent) })
                : t(statusKey);

            return (
              <div
                key={record.id}
                className="relative w-full bg-ink-card px-4 py-3.5"
                style={{
                  borderRadius: "14px 11px 15px 12px / 12px 15px 11px 14px",
                  boxShadow: "2px 2px 0 #0B0D0E",
                }}
              >
                <span
                  aria-hidden
                  className="pointer-events-none absolute inset-0 border-2 border-ink-line"
                  style={{
                    borderRadius: "14px 11px 15px 12px / 12px 15px 11px 14px",
                    filter: "url(#toss-ink-wobble)",
                  }}
                />
                <div className="relative flex items-center gap-3.5">
                  <div
                    className="flex h-10 w-10 shrink-0 items-center justify-center text-sage"
                    style={{
                      background: "rgba(82,166,142,0.12)",
                      borderRadius: "9px 7px 10px 8px / 8px 10px 7px 9px",
                    }}
                    title={isSend ? t("archive.sentBadge") : t("archive.receivedBadge")}
                  >
                    {isSend ? <IconSend size={18} /> : <IconReceive size={18} />}
                  </div>

                  <div className="min-w-0 flex-1">
                    <div className="flex items-center gap-2">
                      <span className="shrink-0 text-sage">
                        {record.is_folder ? <IconFolderBadge size={15} /> : <IconFileBadge size={15} />}
                      </span>
                      <span
                        className="truncate text-[14.5px] font-bold text-paper"
                        dir="auto"
                        title={titleName}
                      >
                        {titleName}
                      </span>
                      {record.locked && (
                        <span className="shrink-0 text-sage" title={t("transfer.protectedByPassword")}>
                          <IconLock size={13} />
                        </span>
                      )}
                    </div>

                    <div className="mt-1 flex flex-wrap items-center gap-1.5 text-[11px] text-text-secondary">
                      <span className="tabular-nums">{formatFileCount(record.total_files)}</span>
                      <span className="text-text-secondary/40">·</span>
                      <span className="ltr-num tabular-nums">{formatBytes(record.total_bytes)}</span>
                      <span className="text-text-secondary/40">·</span>
                      <span className={`font-semibold ${statusTone[record.status] ?? "text-text-secondary"}`}>
                        {statusText}
                      </span>
                      {pending && (
                        <span className="ltr-num tabular-nums text-text-secondary/70" dir="ltr">
                          ({formatCount(record.completed_files)} / {formatCount(record.total_files)})
                        </span>
                      )}
                    </div>

                    {pending && (
                      <div className="mt-2 flex items-center gap-2.5">
                        <HandProgressBar
                          percent={percent}
                          tone="amber"
                          height={6}
                          className="max-w-[240px]"
                        />
                      </div>
                    )}
                  </div>

                  <div className="shrink-0">
                    {pending ? (
                      <HandButton
                        compact
                        onClick={() => onResume(record)}
                        loading={busyId === record.id}
                        title={t("archive.resumeTitle")}
                        icon={<IconPlay size={12} />}
                      >
                        {t("archive.resumeBtn")}
                      </HandButton>
                    ) : (
                      <HandButton
                        compact
                        variant={isSend ? "ghost" : "primary"}
                        onClick={() => onOpen(record)}
                        loading={busyId === record.id}
                        title={t("archive.openTitle")}
                        icon={<IconOpenFolder size={14} />}
                      >
                        {t("archive.openBtn")}
                      </HandButton>
                    )}
                  </div>
                </div>
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
}
