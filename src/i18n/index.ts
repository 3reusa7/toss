import {
  createContext,
  createElement,
  useCallback,
  useContext,
  useMemo,
  useState,
  type ReactNode,
} from "react";
import { LOCALES } from "./manifest";
import type {
  AppErrorPayload,
  LanguagePreference,
  LocaleCode,
  LocaleMeta,
  TextDirection,
  TranslationKey,
  TranslationParams,
} from "./types";

export { LOCALES };
export type {
  AppErrorPayload,
  LanguagePreference,
  LocaleCode,
  LocaleMeta,
  TextDirection,
  TranslationKey,
  TranslationParams,
};

const STORAGE_KEY = "toss.language";

const localeModules = import.meta.glob<Record<string, string>>("./locales/*.json", {
  eager: true,
  import: "default",
});

const dictionaries: Record<string, Record<string, string>> = {};
for (const [path, dict] of Object.entries(localeModules)) {
  const match = path.match(/\/([a-z0-9-]+)\.json$/i);
  if (match) {
    dictionaries[match[1].toLowerCase()] = dict;
  }
}

const localeMap = new Map<string, LocaleMeta>(LOCALES.map((loc) => [loc.code, loc]));
const pluralRulesCache = new Map<string, Intl.PluralRules>();

function getPluralRules(locale: LocaleCode): Intl.PluralRules {
  let cached = pluralRulesCache.get(locale);
  if (!cached) {
    cached = new Intl.PluralRules(locale);
    pluralRulesCache.set(locale, cached);
  }
  return cached;
}

export function isSupportedLocale(code: string): code is LocaleCode {
  return localeMap.has(code);
}

export function getLocaleMeta(code: LocaleCode): LocaleMeta {
  return localeMap.get(code) ?? LOCALES[0];
}

export function detectSystemLocale(): LocaleCode {
  if (typeof navigator === "undefined") return "en";
  const candidates =
    Array.isArray(navigator.languages) && navigator.languages.length > 0
      ? navigator.languages
      : [navigator.language || "en"];

  for (const tag of candidates) {
    if (!tag) continue;
    const normalized = tag.trim().toLowerCase().replace(/_/g, "-");
    if (isSupportedLocale(normalized)) {
      return normalized;
    }
    const base = normalized.split("-")[0];
    if (base && isSupportedLocale(base)) {
      return base;
    }
  }
  return "en";
}

export function normalizePreference(raw?: string | null): LanguagePreference {
  const clean = raw?.trim().toLowerCase() ?? "";
  if (!clean || clean === "auto") return "auto";
  if (isSupportedLocale(clean)) return clean;
  const base = clean.split(/[-_]/)[0];
  if (base && isSupportedLocale(base)) return base;
  return "auto";
}

export function resolveLocale(pref: LanguagePreference): LocaleCode {
  return pref === "auto" ? detectSystemLocale() : pref;
}

export function applyDocumentLocale(code: LocaleCode): void {
  if (typeof document === "undefined") return;
  const meta = getLocaleMeta(code);
  document.documentElement.lang = meta.code;
  document.documentElement.dir = meta.dir;
}

export function readStoredPreference(): LanguagePreference {
  try {
    if (typeof localStorage === "undefined") return "auto";
    return normalizePreference(localStorage.getItem(STORAGE_KEY));
  } catch {
    return "auto";
  }
}

export function writeStoredPreference(pref: LanguagePreference): void {
  try {
    if (typeof localStorage === "undefined") return;
    localStorage.setItem(STORAGE_KEY, pref);
  } catch {
    // Ignore storage quota or sandbox restrictions.
  }
}

export function bootstrapLocale(): LanguagePreference {
  const pref = readStoredPreference();
  applyDocumentLocale(resolveLocale(pref));
  return pref;
}

export function translate(
  locale: LocaleCode,
  key: TranslationKey,
  params?: TranslationParams,
): string {
  const dict = dictionaries[locale] ?? dictionaries.en ?? {};
  const fallback = dictionaries.en ?? {};
  let template = dict[key] ?? fallback[key] ?? key;
  if (params) {
    template = template.replace(/\{([a-zA-Z0-9_]+)\}/g, (full, name: string) =>
      Object.prototype.hasOwnProperty.call(params, name) ? String(params[name]) : full,
    );
  }
  return template;
}

function formatLatinInt(count: number): string {
  if (!Number.isFinite(count) || count < 0) return "0";
  return Math.round(count).toLocaleString("en-US");
}

function pluralKey(
  locale: LocaleCode,
  count: number,
  forms: {
    one: TranslationKey;
    two: TranslationKey;
    few: TranslationKey;
    many: TranslationKey;
    other: TranslationKey;
  },
): TranslationKey {
  const n = Math.max(0, Math.round(count));
  const rule = getPluralRules(locale).select(n);
  if (rule === "one") return forms.one;
  if (rule === "two") return forms.two;
  if (rule === "few") return forms.few;
  if (rule === "many") return forms.many;
  return forms.other;
}

export function formatLocalizedFileCount(locale: LocaleCode, count: number): string {
  const n = Math.max(0, Math.round(count));
  const key = pluralKey(locale, n, {
    one: "transfer.fileCountOne",
    two: "transfer.fileCountTwo",
    few: "transfer.fileCountFew",
    many: "transfer.fileCountMany",
    other: "transfer.fileCountOther",
  });
  return translate(locale, key, { count: formatLatinInt(n) });
}

export function formatLocalizedItemCount(locale: LocaleCode, count: number): string {
  const n = Math.max(0, Math.round(count));
  const key = pluralKey(locale, n, {
    one: "archive.itemCountOne",
    two: "archive.itemCountTwo",
    few: "archive.itemCountFew",
    many: "archive.itemCountMany",
    other: "archive.itemCountOther",
  });
  return translate(locale, key, { count: formatLatinInt(n) });
}

const LEGACY_MORE_RE = /^(.+?)\s+\u0648\s+(\d+)\s+\u0623\u062e\u0631\u0649$/;
const LEGACY_FILES_LABEL = "\u0645\u0644\u0641\u0627\u062a";

export function formatLocalizedTransferTitle(
  locale: LocaleCode,
  displayName: string,
  extraCount = 0,
  fallbackName?: string,
): string {
  const trimmed = displayName.trim();
  if (extraCount > 0 && trimmed) {
    return translate(locale, "transfer.moreItems", {
      name: trimmed,
      count: formatLatinInt(extraCount),
    });
  }
  const legacyMatch = trimmed.match(LEGACY_MORE_RE);
  if (legacyMatch) {
    const base = legacyMatch[1].trim();
    const countNum = Number.parseInt(legacyMatch[2], 10);
    if (base && Number.isFinite(countNum) && countNum > 0) {
      return translate(locale, "transfer.moreItems", {
        name: base,
        count: formatLatinInt(countNum),
      });
    }
  }
  if (!trimmed || trimmed === LEGACY_FILES_LABEL) {
    const cleanFallback = fallbackName?.trim();
    if (cleanFallback && cleanFallback !== LEGACY_FILES_LABEL) {
      return cleanFallback;
    }
    return translate(locale, "transfer.fallbackFiles");
  }
  return trimmed;
}

const KNOWN_ERROR_CODES = new Set<string>([
  "IO_ERROR",
  "DISK_ERROR",
  "DB_ERROR",
  "INVALID_TICKET",
  "UNSAFE_PATH",
  "DISK_FULL",
  "CONNECTION_TIMEOUT",
  "CONNECTION_FAILED",
  "PEER_UNREACHABLE",
  "SENDER_OFFLINE",
  "PROTOCOL_MISMATCH",
  "CHUNK_CORRUPTED",
  "NETWORK_RESTRICTED",
  "INVALID_RELAY_URL",
  "FILE_NOT_FOUND",
  "NO_FILES",
  "TRANSFER_CANCELED",
  "WRONG_PASSWORD",
  "PASSWORD_REQUIRED",
  "TICKET_EXPIRED",
  "FILE_CORRUPTED",
  "TRANSFER_FAILED",
  "UNKNOWN_ERROR",
]);

export function parseAppError(err: unknown): AppErrorPayload {
  if (err && typeof err === "object") {
    const record = err as Record<string, unknown>;
    if (typeof record.code === "string" && record.code.trim()) {
      const code = record.code.trim();
      const params =
        record.params && typeof record.params === "object"
          ? (record.params as TranslationParams)
          : undefined;
      return { code, params };
    }
    if (err instanceof Error && err.message.trim()) {
      const msg = err.message.trim();
      if (KNOWN_ERROR_CODES.has(msg)) {
        return { code: msg };
      }
      try {
        const parsed = JSON.parse(msg) as unknown;
        if (parsed && typeof parsed === "object" && typeof (parsed as { code?: unknown }).code === "string") {
          return parseAppError(parsed);
        }
      } catch {
        // Non-JSON Error message falls through to UNKNOWN_ERROR.
      }
    }
  }
  if (typeof err === "string") {
    const trimmed = err.trim();
    if (KNOWN_ERROR_CODES.has(trimmed)) {
      return { code: trimmed };
    }
    try {
      const parsed = JSON.parse(trimmed) as unknown;
      if (parsed && typeof parsed === "object" && typeof (parsed as { code?: unknown }).code === "string") {
        return parseAppError(parsed);
      }
    } catch {
      // Plain non-code string falls back to UNKNOWN_ERROR.
    }
  }
  return { code: "UNKNOWN_ERROR" };
}

export function formatAppError(locale: LocaleCode, err: AppErrorPayload | null): string | null {
  if (!err) return null;
  const code = KNOWN_ERROR_CODES.has(err.code) ? err.code : "UNKNOWN_ERROR";
  const key = `error.${code}` as TranslationKey;
  return translate(locale, key, err.params);
}

interface I18nContextValue {
  preference: LanguagePreference;
  locale: LocaleCode;
  dir: TextDirection;
  systemLocale: LocaleCode;
  setLanguage: (next: LanguagePreference) => void;
  syncFromSettings: (raw?: string | null) => void;
  t: (key: TranslationKey, params?: TranslationParams) => string;
  formatFileCount: (count: number) => string;
  formatItemCount: (count: number) => string;
  formatTransferTitle: (displayName: string, extraCount?: number, fallbackName?: string) => string;
  formatError: (err: AppErrorPayload | null) => string | null;
}

const I18nContext = createContext<I18nContextValue | null>(null);

export function I18nProvider({ children }: { children: ReactNode }) {
  const [preference, setPreference] = useState<LanguagePreference>(() => bootstrapLocale());
  const systemLocale = detectSystemLocale();
  const locale = preference === "auto" ? systemLocale : preference;
  const dir = getLocaleMeta(locale).dir;

  const setLanguage = useCallback((next: LanguagePreference) => {
    const normalized = normalizePreference(next);
    writeStoredPreference(normalized);
    applyDocumentLocale(resolveLocale(normalized));
    setPreference(normalized);
  }, []);

  const syncFromSettings = useCallback((raw?: string | null) => {
    const normalized = normalizePreference(raw);
    writeStoredPreference(normalized);
    applyDocumentLocale(resolveLocale(normalized));
    setPreference(normalized);
  }, []);

  const value = useMemo<I18nContextValue>(
    () => ({
      preference,
      locale,
      dir,
      systemLocale,
      setLanguage,
      syncFromSettings,
      t: (key, params) => translate(locale, key, params),
      formatFileCount: (count) => formatLocalizedFileCount(locale, count),
      formatItemCount: (count) => formatLocalizedItemCount(locale, count),
      formatTransferTitle: (displayName, extraCount, fallbackName) =>
        formatLocalizedTransferTitle(locale, displayName, extraCount, fallbackName),
      formatError: (err) => formatAppError(locale, err),
    }),
    [preference, locale, dir, systemLocale, setLanguage, syncFromSettings],
  );

  return createElement(I18nContext.Provider, { value }, children);
}

export function useI18n(): I18nContextValue {
  const ctx = useContext(I18nContext);
  if (!ctx) {
    throw new Error("useI18n must be used inside I18nProvider");
  }
  return ctx;
}
