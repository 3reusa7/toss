import type en from "./locales/en.json";
import type { LOCALES } from "./manifest";

export type LocaleMeta = (typeof LOCALES)[number];
export type LocaleCode = LocaleMeta["code"];
export type LanguagePreference = "auto" | LocaleCode;
export type TextDirection = "ltr" | "rtl";

export type TranslationDict = typeof en;
export type TranslationKey = keyof TranslationDict;
export type TranslationParams = Record<string, string | number>;

export interface AppErrorPayload {
  code: string;
  params?: TranslationParams;
}
