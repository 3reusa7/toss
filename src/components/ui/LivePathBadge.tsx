import type { ConnectionMode } from "../../types/toss";
import { useI18n } from "../../i18n";

interface Props {
  mode: ConnectionMode;
  rttMs?: number | null;
}

/**
 * Compact hand-inked live transport badge displayed beside transfer speed.
 */
export function LivePathBadge({ mode, rttMs }: Props) {
  const { t } = useI18n();
  const isRelay = mode === "RELAY";
  const isLocal = mode === "LOCAL";
  const icon = isRelay ? "🌉" : "⚡";
  const label = isLocal
    ? t("transfer.modeLocal")
    : isRelay
      ? t("transfer.modeRelay")
      : t("transfer.modeDirect");

  return (
    <span
      className={[
        "inline-flex shrink-0 items-center gap-1 border px-2 py-0.5 text-[10px] font-bold leading-none",
        isRelay
          ? "border-amber/60 bg-amber/10 text-amber"
          : "border-sage/60 bg-sage/10 text-sage-soft",
      ].join(" ")}
      style={{ borderRadius: "8px 6px 9px 7px / 7px 9px 6px 8px" }}
    >
      <span>{icon}</span>
      <span>{label}</span>
      {typeof rttMs === "number" && rttMs >= 0 && (
        <span className="ltr-num font-mono text-[9.5px] opacity-85" dir="ltr">
          {Math.round(rttMs)}ms
        </span>
      )}
    </span>
  );
}
