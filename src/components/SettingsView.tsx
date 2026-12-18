import { useEffect, useMemo, useRef, useState } from "react";
import { LOCALES, getLocaleMeta, useI18n, type LanguagePreference } from "../i18n";
import { HandButton } from "./ui/HandButton";
import { HandCard } from "./ui/HandCard";
import {
  IconCheck,
  IconChevronDown,
  IconClose,
  IconFolder,
  IconGlobe,
  IconSearch,
  IconTrash,
} from "./icons/TossIcons";

interface Props {
  targetDir: string;
  autoOpenFolder: boolean;
  singleUseTicket: boolean;
  lanOnly: boolean;
  zeroTrace: boolean;
  customRelayUrl: string;
  archiveCount: number;
  busy: boolean;
  saved: boolean;
  error: string | null;
  onPickFolder: () => void;
  onChangeLanguage: (next: LanguagePreference) => void;
  onToggleAutoOpen: (next: boolean) => void;
  onToggleSingleUse: (next: boolean) => void;
  onToggleLanOnly: (next: boolean) => void;
  onToggleZeroTrace: (next: boolean) => void;
  onSaveCustomRelay: (nextUrl: string) => void;
  onClearArchive: () => void;
}

function ToggleRow({
  label,
  checked,
  onToggle,
}: {
  label: string;
  checked: boolean;
  onToggle: (next: boolean) => void;
}) {
  return (
    <div className="flex items-center justify-between gap-4 py-3.5">
      <span className="text-sm font-bold text-text-primary">{label}</span>
      <button
        type="button"
        role="switch"
        aria-checked={checked}
        aria-label={label}
        onClick={() => onToggle(!checked)}
        className="relative flex h-7 w-12 shrink-0 items-center border-2 p-0.5 transition-colors"
        style={{
          borderRadius: "999px",
          borderColor: checked ? "#2F7361" : "#2E3338",
          background: checked ? "#52A68E" : "#141618",
        }}
      >
        <span
          className={[
            "h-5 w-5 rounded-full bg-paper transition-transform duration-150",
            checked ? "ltr:translate-x-5 rtl:-translate-x-5" : "translate-x-0",
          ].join(" ")}
          style={{ boxShadow: "1px 1px 0 #0B0D0E" }}
        />
      </button>
    </div>
  );
}

export function SettingsView({
  targetDir,
  autoOpenFolder,
  singleUseTicket,
  lanOnly,
  zeroTrace,
  customRelayUrl,
  archiveCount,
  busy,
  saved,
  error,
  onPickFolder,
  onChangeLanguage,
  onToggleAutoOpen,
  onToggleSingleUse,
  onToggleLanOnly,
  onToggleZeroTrace,
  onSaveCustomRelay,
  onClearArchive,
}: Props) {
  const { preference, systemLocale, t } = useI18n();
  const [confirmClear, setConfirmClear] = useState(false);
  const [langOpen, setLangOpen] = useState(false);
  const [langQuery, setLangQuery] = useState("");
  const [relayDraft, setRelayDraft] = useState(customRelayUrl);
  const [relayOpen, setRelayOpen] = useState(() => Boolean(customRelayUrl.trim()));
  const pickerRef = useRef<HTMLDivElement>(null);
  const searchInputRef = useRef<HTMLInputElement>(null);

  useEffect(() => {
    setRelayDraft(customRelayUrl);
  }, [customRelayUrl]);

  const systemMeta = getLocaleMeta(systemLocale);
  const activeMeta = preference === "auto" ? systemMeta : getLocaleMeta(preference);

  const filteredLocales = useMemo(() => {
    const q = langQuery.trim().toLowerCase();
    if (!q) return LOCALES;
    return LOCALES.filter(
      (loc) =>
        loc.endonym.toLowerCase().includes(q) ||
        loc.englishName.toLowerCase().includes(q) ||
        loc.code.toLowerCase().includes(q),
    );
  }, [langQuery]);

  useEffect(() => {
    if (!langOpen) {
      setLangQuery("");
      return;
    }
    const focusTimer = setTimeout(() => searchInputRef.current?.focus(), 20);
    const onMouseDown = (event: MouseEvent) => {
      if (pickerRef.current && !pickerRef.current.contains(event.target as Node)) {
        setLangOpen(false);
      }
    };
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        setLangOpen(false);
      }
    };
    window.addEventListener("mousedown", onMouseDown);
    window.addEventListener("keydown", onKeyDown);
    return () => {
      clearTimeout(focusTimer);
      window.removeEventListener("mousedown", onMouseDown);
      window.removeEventListener("keydown", onKeyDown);
    };
  }, [langOpen]);

  const selectLanguage = (next: LanguagePreference) => {
    onChangeLanguage(next);
    setLangOpen(false);
  };

  return (
    <div className="flex h-full flex-col items-center overflow-y-auto py-2">
      <HandCard className="my-auto w-full max-w-[560px]">
        <div className="divide-y divide-ink-line/80">
          <div className="pb-3.5">
            <div className="mb-2 text-sm font-bold text-text-primary">{t("settings.saveFolder")}</div>
            <div className="flex items-center gap-2.5">
              <div
                title={targetDir}
                className="flex min-w-0 flex-1 items-center gap-2.5 border-2 px-3 py-2"
                style={{
                  borderColor: "#2E3338",
                  borderRadius: "11px 9px 12px 10px / 10px 12px 9px 11px",
                  background: "#141618",
                }}
              >
                <span className="shrink-0 text-sage">
                  <IconFolder size={17} />
                </span>
                <span className="min-w-0 flex-1 truncate font-num text-[11px] text-text-secondary" dir="ltr">
                  {targetDir || "—"}
                </span>
              </div>
              <HandButton compact variant="soft" loading={busy} onClick={onPickFolder}>
                {t("settings.change")}
              </HandButton>
            </div>
          </div>

          <div ref={pickerRef} className="py-3.5">
            <div className="flex items-center justify-between gap-4">
              <span className="text-sm font-bold text-text-primary">{t("settings.language")}</span>
              <button
                type="button"
                aria-haspopup="listbox"
                aria-expanded={langOpen}
                onClick={() => setLangOpen((open) => !open)}
                className="flex min-w-[230px] max-w-[300px] items-center justify-between gap-2.5 border-2 px-3 py-1.5 text-start ink-hover hover:border-sage"
                style={{
                  borderColor: langOpen ? "#52A68E" : "#2E3338",
                  borderRadius: "11px 9px 12px 10px / 10px 12px 9px 11px",
                  background: "#141618",
                }}
              >
                <span className="flex min-w-0 items-center gap-2">
                  <span className="shrink-0 text-sage">
                    <IconGlobe size={16} />
                  </span>
                  <span className="truncate text-xs font-semibold text-paper">
                    {preference === "auto"
                      ? `${t("settings.languageAuto")} · ${systemMeta.endonym}`
                      : activeMeta.endonym}
                  </span>
                </span>
                <span className="flex shrink-0 items-center gap-1.5 text-text-secondary">
                  {preference !== "auto" && (
                    <span className="font-num text-[10px] uppercase text-sage-soft/80" dir="ltr">
                      {activeMeta.code}
                    </span>
                  )}
                  <IconChevronDown
                    size={14}
                    className={`transition-transform duration-150 ${langOpen ? "rotate-180" : ""}`}
                  />
                </span>
              </button>
            </div>

            {langOpen && (
              <div
                role="listbox"
                aria-label={t("settings.language")}
                className="mt-3 border-2 border-ink-lineStrong bg-[#141618] p-2.5 shadow-inkSoft"
                style={{ borderRadius: "13px 10px 14px 11px / 11px 14px 10px 13px" }}
              >
                <div
                  className="mb-2 flex items-center gap-2 border-2 border-ink-line bg-ink-card px-2.5 py-1.5 focus-within:border-sage"
                  style={{ borderRadius: "10px 8px 11px 9px / 9px 11px 8px 10px" }}
                >
                  <span className="shrink-0 text-text-secondary/70">
                    <IconSearch size={13} />
                  </span>
                  <input
                    ref={searchInputRef}
                    value={langQuery}
                    onChange={(e) => setLangQuery(e.target.value)}
                    placeholder={t("settings.languageSearchPlaceholder")}
                    spellCheck={false}
                    className="min-w-0 flex-1 bg-transparent text-[12px] text-text-primary outline-none placeholder:text-text-secondary/45"
                  />
                  {langQuery && (
                    <button
                      type="button"
                      onClick={() => setLangQuery("")}
                      aria-label={t("archive.clearSearch")}
                      className="shrink-0 text-text-secondary/60 transition-colors hover:text-text-primary"
                    >
                      <IconClose size={11} />
                    </button>
                  )}
                </div>

                {!langQuery.trim() && (
                  <button
                    type="button"
                    role="option"
                    aria-selected={preference === "auto"}
                    onClick={() => selectLanguage("auto")}
                    className={[
                      "mb-2 flex w-full items-center justify-between gap-2 border px-3 py-1.5 text-start text-xs font-semibold ink-hover",
                      preference === "auto"
                        ? "border-sage bg-sage/15 text-sage-soft"
                        : "border-ink-line bg-ink-card/50 text-text-secondary hover:border-ink-lineStrong hover:text-text-primary",
                    ].join(" ")}
                    style={{ borderRadius: "9px 7px 10px 8px / 8px 10px 7px 9px" }}
                  >
                    <span className="flex min-w-0 items-center gap-2 truncate">
                      <span>{t("settings.languageAuto")}</span>
                      <span className="text-[11px] text-text-secondary">· {systemMeta.endonym}</span>
                    </span>
                    {preference === "auto" && (
                      <span className="shrink-0 text-sage">
                        <IconCheck size={14} />
                      </span>
                    )}
                  </button>
                )}

                {filteredLocales.length === 0 ? (
                  <div className="py-4 text-center text-xs text-text-secondary/60">
                    {t("settings.languageNoResults")}
                  </div>
                ) : (
                  <div className="grid max-h-[196px] grid-cols-2 gap-1.5 overflow-y-auto pe-0.5">
                    {filteredLocales.map((loc) => {
                      const active = preference === loc.code;
                      return (
                        <button
                          key={loc.code}
                          type="button"
                          role="option"
                          aria-selected={active}
                          onClick={() => selectLanguage(loc.code)}
                          className={[
                            "flex items-center justify-between gap-2 border px-2.5 py-1.5 text-start text-xs ink-hover",
                            active
                              ? "border-sage bg-sage/15 text-paper"
                              : "border-ink-line/80 bg-ink-card/40 text-text-secondary hover:border-ink-lineStrong hover:text-text-primary",
                          ].join(" ")}
                          style={{ borderRadius: "9px 7px 10px 8px / 8px 10px 7px 9px" }}
                        >
                          <span className="min-w-0 truncate font-semibold" dir={loc.dir}>
                            {loc.endonym}
                          </span>
                          <span className="flex shrink-0 items-center gap-1.5">
                            <span className="font-num text-[10px] uppercase text-text-secondary/70" dir="ltr">
                              {loc.code}
                            </span>
                            {active && (
                              <span className="text-sage">
                                <IconCheck size={13} />
                              </span>
                            )}
                          </span>
                        </button>
                      );
                    })}
                  </div>
                )}
              </div>
            )}
          </div>

          <ToggleRow
            label={t("settings.autoOpenFolder")}
            checked={autoOpenFolder}
            onToggle={onToggleAutoOpen}
          />
          <ToggleRow
            label={t("settings.singleUseTicket")}
            checked={singleUseTicket}
            onToggle={onToggleSingleUse}
          />
          <ToggleRow label={t("settings.lanOnly")} checked={lanOnly} onToggle={onToggleLanOnly} />
          <ToggleRow label={t("settings.zeroTrace")} checked={zeroTrace} onToggle={onToggleZeroTrace} />

          <div className="py-3.5">
            <button
              type="button"
              onClick={() => setRelayOpen((v) => !v)}
              aria-expanded={relayOpen}
              className="flex w-full items-center justify-between gap-2 text-start text-sm font-bold text-text-primary hover:text-paper"
            >
              <span>{t("settings.customRelayUrl")}</span>
              <IconChevronDown
                size={15}
                className={`text-text-secondary transition-transform duration-150 ${relayOpen ? "rotate-180" : ""}`}
              />
            </button>
            {relayOpen && (
              <div className="mt-2.5 flex items-center gap-2.5">
                <input
                  type="url"
                  value={relayDraft}
                  onChange={(e) => setRelayDraft(e.target.value)}
                  onKeyDown={(e) => {
                    if (e.key === "Enter" && !busy) {
                      e.preventDefault();
                      onSaveCustomRelay(relayDraft.trim());
                    }
                  }}
                  placeholder={t("settings.customRelayPlaceholder")}
                  dir="ltr"
                  spellCheck={false}
                  className="min-w-0 flex-1 border-2 border-ink-line bg-[#141618] px-3 py-1.5 text-left font-num text-[11px] text-text-primary outline-none focus:border-sage ltr:placeholder:text-left rtl:placeholder:text-right placeholder:font-sans placeholder:text-text-secondary/45"
                  style={{ borderRadius: "11px 9px 12px 10px / 10px 12px 9px 11px" }}
                />
                <HandButton
                  compact
                  variant="soft"
                  loading={busy}
                  onClick={() => onSaveCustomRelay(relayDraft.trim())}
                >
                  {t("settings.save")}
                </HandButton>
              </div>
            )}
          </div>

          <div className="flex items-center justify-between gap-4 pt-3.5">
            <div className="flex items-center gap-2.5">
              <span className="text-sm font-bold text-text-primary">{t("settings.archive")}</span>
              <span className="font-num text-xs text-text-secondary/70" dir="ltr">
                ({archiveCount})
              </span>
            </div>
            {confirmClear ? (
              <div className="flex items-center gap-2">
                <HandButton
                  compact
                  variant="danger"
                  onClick={() => {
                    setConfirmClear(false);
                    onClearArchive();
                  }}
                >
                  {t("settings.confirm")}
                </HandButton>
                <HandButton compact variant="ghost" onClick={() => setConfirmClear(false)}>
                  {t("settings.cancel")}
                </HandButton>
              </div>
            ) : (
              <HandButton
                compact
                variant="ghost"
                disabled={archiveCount === 0}
                title={t("settings.clearHistoryTitle")}
                icon={<IconTrash size={14} />}
                onClick={() => setConfirmClear(true)}
              >
                {t("settings.clearHistory")}
              </HandButton>
            )}
          </div>
        </div>

        <div className="mt-4 flex items-center justify-between border-t border-ink-line/60 pt-3">
          <span className="font-num text-[10.5px] text-text-secondary/60" dir="ltr">
            Toss · 0.1.1
          </span>
          {saved && (
            <span className="flex items-center gap-1 text-[11px] font-semibold text-sage">
              <IconCheck size={13} />
              {t("settings.saved")}
            </span>
          )}
        </div>
      </HandCard>
      {error && <p className="mt-3 text-xs text-danger">{error}</p>}
    </div>
  );
}
