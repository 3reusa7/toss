import type { View } from "../types/toss";
import { useI18n, type TranslationKey } from "../i18n";
import { IconArchive, IconReceive, IconSend, IconSettings } from "./icons/TossIcons";
import logo from "../assets/toss-logo.png";

interface HeaderProps {
  onOpenSettings: () => void;
  settingsActive: boolean;
}

export function MobileHeader({ onOpenSettings, settingsActive }: HeaderProps) {
  const { t } = useI18n();
  return (
    <header className="flex h-14 shrink-0 items-center justify-between border-b border-ink-line bg-ink-outer px-4 md:hidden">
      <div className="flex items-center gap-2">
        <img src={logo} alt="Toss" className="h-8 w-8 shrink-0 object-contain" draggable={false} />
        <span className="text-lg font-bold leading-none tracking-tight text-paper">Toss</span>
      </div>
      <button
        type="button"
        onClick={onOpenSettings}
        aria-label={t("nav.settings")}
        className={[
          "flex h-9 w-9 items-center justify-center border-2 ink-hover",
          settingsActive
            ? "border-sage bg-sage/20 text-paper"
            : "border-ink-line bg-ink-card text-text-secondary",
        ].join(" ")}
        style={{ borderRadius: "10px 8px 11px 9px / 9px 11px 8px 10px" }}
      >
        <IconSettings size={18} />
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

export function MobileBottomNav({ view, onChange }: NavProps) {
  const { t } = useI18n();
  return (
    <nav className="flex shrink-0 items-center justify-around border-t border-ink-line bg-ink-outer px-2 py-2 md:hidden">
      {mobileTabs.map((tab) => {
        const active = view === tab.id;
        return (
          <button
            key={tab.id}
            type="button"
            onClick={() => onChange(tab.id)}
            className={[
              "flex min-w-[84px] flex-col items-center gap-1 border-2 px-3 py-1.5 text-[11px] font-bold ink-hover",
              active
                ? "border-sage-deep bg-sage text-paper shadow-ink"
                : "border-transparent text-text-secondary",
            ].join(" ")}
            style={{ borderRadius: "11px 9px 12px 10px / 10px 12px 9px 11px" }}
          >
            {tab.icon()}
            <span>{t(tab.labelKey)}</span>
          </button>
        );
      })}
    </nav>
  );
}
