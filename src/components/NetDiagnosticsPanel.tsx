import { useState } from "react";
import { useI18n, type TranslationKey } from "../i18n";
import type {
  ConnectionMode,
  NetBottleneck,
  NetDiagnosticsSnapshot,
} from "../types/toss";
import { formatBytes, formatCount, formatSpeed } from "../utils/format";

interface Props {
  diagnostics: NetDiagnosticsSnapshot | null;
  fallbackSpeedBps?: number;
  fallbackMode?: ConnectionMode;
}

const bottleneckKey: Record<NetBottleneck, TranslationKey> = {
  none: "diagnostics.bottleneck.none",
  packet_loss: "diagnostics.bottleneck.packet_loss",
  relay_throttled: "diagnostics.bottleneck.relay_throttled",
  high_rtt: "diagnostics.bottleneck.high_rtt",
  congestion: "diagnostics.bottleneck.congestion",
  disk_io: "diagnostics.bottleneck.disk_io",
  connecting: "diagnostics.bottleneck.connecting",
};

function modeLabelKey(mode: ConnectionMode): TranslationKey {
  switch (mode) {
    case "LOCAL":
      return "transfer.modeLocal";
    case "DIRECT":
      return "transfer.modeDirect";
    case "RELAY":
      return "transfer.modeRelay";
    case "RECONNECTING":
      return "transfer.modeReconnecting";
  }
}

export function NetDiagnosticsPanel({
  diagnostics,
  fallbackSpeedBps = 0,
  fallbackMode = "DIRECT",
}: Props) {
  const { t } = useI18n();
  const [open, setOpen] = useState(false);

  const mode = diagnostics?.connection_mode ?? fallbackMode;
  const speedBps = diagnostics?.speed_bps ?? fallbackSpeedBps;
  const rttLabel =
    diagnostics?.rtt_ms != null
      ? `${diagnostics.rtt_ms} ms${diagnostics.jitter_ms != null ? ` (±${diagnostics.jitter_ms} ms)` : ""}`
      : t("diagnostics.na");
  const lossLabel =
    diagnostics?.loss_pct != null ? `${diagnostics.loss_pct.toFixed(2)}%` : t("diagnostics.na");
  const bwLabel =
    diagnostics?.bw_estimate_bps != null
      ? `${(diagnostics.bw_estimate_bps / 1_000_000).toFixed(2)} Mbps`
      : t("diagnostics.na");
  const cwndLabel =
    diagnostics?.cwnd_bytes != null ? formatBytes(diagnostics.cwnd_bytes) : t("diagnostics.na");
  const mtuLabel = diagnostics?.current_mtu != null ? `${diagnostics.current_mtu} B` : t("diagnostics.na");
  const streamsLabel =
    diagnostics && diagnostics.active_streams > 0
      ? formatCount(diagnostics.active_streams)
      : t("diagnostics.na");
  const bottleneck = diagnostics?.bottleneck ?? "none";

  return (
    <div className="mt-2.5 border-t border-white/[0.06] pt-2">
      <button
        type="button"
        onClick={() => setOpen((v) => !v)}
        aria-expanded={open}
        className="flex w-full items-center justify-between gap-2 rounded-md px-1.5 py-1 text-[10.5px] text-text-secondary/80 transition-colors hover:bg-white/[0.03] hover:text-text-primary"
      >
        <span className="flex items-center gap-1.5 font-medium">
          <span
            className={[
              "inline-block h-1.5 w-1.5 rounded-full",
              diagnostics?.relay_rate_limited || bottleneck === "packet_loss"
                ? "bg-amber-400"
                : mode === "RELAY"
                  ? "bg-sky-400"
                  : mode === "RECONNECTING"
                    ? "bg-danger"
                    : "bg-sage",
            ].join(" ")}
          />
          <span>{t("diagnostics.toggle")}</span>
        </span>
        <span className="text-[10px] font-semibold text-sage">
          {open ? t("diagnostics.hide") : t("diagnostics.show")}
        </span>
      </button>

      {open && (
        <div
          className="mt-2 space-y-2 border px-2.5 py-2 text-[10.5px]"
          style={{
            borderColor: "#2C3136",
            borderRadius: "10px 8px 11px 9px / 9px 11px 8px 10px",
            background: "#131517",
          }}
        >
          {diagnostics?.relay_rate_limited && (
            <div className="rounded-md border border-amber-500/35 bg-amber-500/10 px-2 py-1.5 text-[10px] text-amber-200">
              <div className="font-semibold">{t("diagnostics.relayLimitTitle")}</div>
              <div className="mt-0.5 text-amber-200/80">{t("diagnostics.relayLimitBody")}</div>
            </div>
          )}

          <div className="grid grid-cols-2 gap-x-3 gap-y-1.5">
            <div className="flex items-center justify-between gap-2">
              <span className="text-text-secondary/70">{t("diagnostics.speed")}</span>
              <span className="ltr-num font-mono text-text-primary" dir="ltr">
                {formatSpeed(speedBps)}
              </span>
            </div>

            <div className="flex items-center justify-between gap-2">
              <span className="text-text-secondary/70">{t("diagnostics.path")}</span>
              <span className="truncate font-medium text-text-primary">
                {t(modeLabelKey(mode))}
                {diagnostics && diagnostics.ip_version !== "Unknown"
                  ? ` · ${diagnostics.ip_version}`
                  : ""}
              </span>
            </div>

            <div className="flex items-center justify-between gap-2">
              <span className="text-text-secondary/70">{t("diagnostics.rtt")}</span>
              <span className="ltr-num font-mono text-text-primary" dir="ltr">
                {rttLabel}
              </span>
            </div>

            <div className="flex items-center justify-between gap-2">
              <span className="text-text-secondary/70">{t("diagnostics.loss")}</span>
              <span className="ltr-num font-mono text-text-primary" dir="ltr">
                {lossLabel}
              </span>
            </div>

            <div className="flex items-center justify-between gap-2">
              <span className="text-text-secondary/70">{t("diagnostics.retrans")}</span>
              <span className="ltr-num font-mono text-text-primary" dir="ltr">
                {formatBytes(diagnostics?.retransmitted_bytes ?? 0)}
              </span>
            </div>

            <div className="flex items-center justify-between gap-2">
              <span className="text-text-secondary/70">{t("diagnostics.bottleneck")}</span>
              <span className="truncate font-medium text-sage-soft">
                {t(bottleneckKey[bottleneck])}
              </span>
            </div>

            <div className="flex items-center justify-between gap-2">
              <span className="text-text-secondary/70">{t("diagnostics.windowBw")}</span>
              <span className="ltr-num font-mono text-text-primary" dir="ltr">
                {cwndLabel} / {bwLabel}
              </span>
            </div>

            <div className="flex items-center justify-between gap-2">
              <span className="text-text-secondary/70">{t("diagnostics.mtu")}</span>
              <span className="ltr-num font-mono text-text-primary" dir="ltr">
                {mtuLabel} / {streamsLabel}
              </span>
            </div>
          </div>

          <div className="border-t border-white/[0.05] pt-1.5">
            <div className="mb-1 text-[10px] font-semibold text-text-secondary/75">
              {t("diagnostics.pathHistory")}
            </div>
            {diagnostics && diagnostics.path_changes.length > 0 ? (
              <div className="max-h-16 space-y-0.5 overflow-y-auto pr-1 text-[9.5px] text-text-secondary/80">
                {diagnostics.path_changes.slice(-5).map((entry, idx) => (
                  <div
                    key={`${entry.timestamp_ms}-${idx}`}
                    className="flex items-center justify-between gap-2"
                  >
                    <span className="truncate">
                      {t(modeLabelKey(entry.from_mode))} → {t(modeLabelKey(entry.to_mode))} (
                      {entry.reason})
                    </span>
                    <span className="ltr-num shrink-0 font-mono" dir="ltr">
                      {entry.rtt_ms != null ? `${entry.rtt_ms} ms` : ""}
                    </span>
                  </div>
                ))}
              </div>
            ) : (
              <div className="text-[9.5px] text-text-secondary/60">
                {t("diagnostics.noPathChanges")}
              </div>
            )}
          </div>

          <div className="border-t border-white/[0.04] pt-1 text-[9.5px] text-text-secondary/55">
            {t("diagnostics.localOnly")}
          </div>
        </div>
      )}
    </div>
  );
}
