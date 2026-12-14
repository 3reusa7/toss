import type { View } from "../types/toss";
import { useI18n, type TranslationKey } from "../i18n";
import { IconArchive, IconReceive, IconSend, IconSettings } from "./icons/TossIcons";
import logo from "../assets/toss-logo.png";

interface Props {
  view: View;
  onChange: (view: View) => void;
  onHeaderDoubleClick: () => void;
}

const items: Array<{ id: View; labelKey: TranslationKey; icon: () => JSX.Element }> = [
  { id: "send", labelKey: "nav.send", icon: () => <IconSend size={20} /> },
  { id: "receive", labelKey: "nav.receive", icon: () => <IconReceive size={20} /> },
  { id: "archive", labelKey: "nav.archive", icon: () => <IconArchive size={20} /> },
];

export function Sidebar({ view, onChange, onHeaderDoubleClick }: Props) {
  const { t } = useI18n();
  const settingsActive = view === "settings";

  return (
    <aside className="relative flex h-full w-[220px] shrink-0 flex-col border-e border-ink-line bg-ink-outer px-4 pb-4 pt-3.5">
      <div
        data-tauri-drag-region
        onDoubleClick={onHeaderDoubleClick}
        className="mb-8 flex items-center justify-start gap-2.5 py-1.5 select-none"
      >
        <img
          src={logo}
          alt="Toss"
          className="pointer-events-none h-9 w-9 shrink-0 object-contain"
          draggable={false}
        />
        <span className="pointer-events-none text-[22px] font-bold leading-none tracking-tight text-paper">
          Toss
        </span>
      </div>

      <nav className="flex flex-col gap-2">
        {items.map((item) => {
          const active = view === item.id;
          return (
            <button
              key={item.id}
              onClick={() => onChange(item.id)}
              className={[
                "relative flex h-11 w-full items-center justify-start gap-3 px-3.5 text-sm font-semibold ink-hover",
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
              <span className="relative z-10 shrink-0">{item.icon()}</span>
              <span className="relative z-10">{t(item.labelKey)}</span>
            </button>
          );
        })}
      </nav>

      <div className="mt-auto border-t border-ink-line/80 pt-3">
        <button
          onClick={() => onChange("settings")}
          className={[
            "relative flex h-11 w-full items-center justify-start gap-3 px-3.5 text-sm font-semibold ink-hover",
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
              borderColor: settingsActive ? "#2F7361" : "transparent",
              filter: "url(#toss-ink-wobble)",
            }}
          />
          <span className="relative z-10 shrink-0">
            <IconSettings size={20} />
          </span>
          <span className="relative z-10">{t("nav.settings")}</span>
        </button>
      </div>
    </aside>
  );
}
