import type { View } from "../types/toss";
import { useI18n, type TranslationKey } from "../i18n";
import { IconArchive, IconReceive, IconSend, IconSettings } from "./icons/TossIcons";
import logo from "../assets/toss-logo.png";

interface HeaderProps {
  onOpenSettings: () => void;
  settingsActive: boolean;
}

/**
 * Mobile top header mirroring Toss Desktop's exact hand-drawn dark sketchbook Sidebar header.
 */
export function MobileHeader({ onOpenSettings, settingsActive }: HeaderProps) {
  const { t } = useI18n();
  return (
    <header
      className="flex shrink-0 items-center justify-between border-b border-ink-line bg-ink-outer px-4 pb-2.5 md:hidden"
      style={{ paddingTop: "max(0.65rem, env(safe-area-inset-top))" }}
    >
      <div className="flex items-center gap-2.5 select-none">
        <img
          src={logo}
          alt="Toss"
          className="pointer-events-none h-8 w-8 shrink-0 object-contain"
          draggable={false}
        />
        <span className="pointer-events-none text-[20px] font-bold leading-none tracking-tight text-paper">
          Toss
        </span>
      </div>

      <button
        type="button"
        onClick={onOpenSettings}
        aria-label={t("nav.settings")}
        className={[
          "relative flex h-10 w-10 items-center justify-center ink-hover",
          settingsActive
            ? "bg-sage text-paper shadow-ink"
            : "text-text-secondary hover:bg-ink-card hover:text-text-primary",
        ].join(" ")}
        style={{ borderRadius: "12px 10px 13px 11px / 11px 13px 10px 12px" }}
      >
        <span
          aria-hidden
          className="pointer-events-none absolute inset-0 border-2"
          style={{
            borderRadius: "12px 10px 13px 11px / 11px 13px 10px 12px",
            borderColor: settingsActive ? "#2F7361" : "#2E3338",
            filter: "url(#toss-ink-wobble)",
          }}
        />
        <span className="relative z-10">
          <IconSettings size={19} />
        </span>
      </button>
    </header>
  );
}

interface NavProps {
  view: View;
  onChange: (view: View) => void;
}

const mobileTabs: Array<{ id: View; labelKey: TranslationKey; icon: () => JSX.Element }> = [
  { id: "send", labelKey: "nav.send", icon: () => <IconSend size={19} /> },
  { id: "receive", labelKey: "nav.receive", icon: () => <IconReceive size={19} /> },
  { id: "archive", labelKey: "nav.archive", icon: () => <IconArchive size={19} /> },
];

/**
 * Mobile bottom navigation mirroring Toss Desktop's exact Sidebar ink-wobble button style.
 */
export function MobileBottomNav({ view, onChange }: NavProps) {
  const { t } = useI18n();
  return (
    <nav
      className="flex shrink-0 items-center justify-around gap-2 border-t border-ink-line bg-ink-outer px-3 pt-2 md:hidden"
      style={{ paddingBottom: "max(0.55rem, env(safe-area-inset-bottom))" }}
    >
      {mobileTabs.map((tab) => {
        const active = view === tab.id;
        return (
          <button
            key={tab.id}
            type="button"
            onClick={() => onChange(tab.id)}
            className={[
              "relative flex h-12 flex-1 items-center justify-center gap-2 px-3 text-xs font-semibold ink-hover",
              active
                ? "bg-sage text-paper shadow-ink"
                : "text-text-secondary hover:bg-ink-card hover:text-text-primary",
            ].join(" ")}
            style={{ borderRadius: "12px 10px 13px 11px / 11px 13px 10px 12px" }}
          >
            <span
              aria-hidden
              className="pointer-events-none absolute inset-0 border-2"
              style={{
                borderRadius: "12px 10px 13px 11px / 11px 13px 10px 12px",
                borderColor: active ? "#2F7361" : "transparent",
                filter: "url(#toss-ink-wobble)",
              }}
            />
            <span className="relative z-10 shrink-0">{tab.icon()}</span>
            <span className="relative z-10 truncate">{t(tab.labelKey)}</span>
          </button>
        );
      })}
    </nav>
  );
}
