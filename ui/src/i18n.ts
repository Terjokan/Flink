// Strings live in i18n/<lang>.json (German and English). Placeholders look like {name}.

export type Lang = "de" | "en";
let strings: Record<string, string> = {};
let fallback: Record<string, string> = {};
let current: Lang = "en";

async function load(lang: Lang): Promise<Record<string, string>> {
  const res = await fetch(`i18n/${lang}.json`);
  if (!res.ok) throw new Error(`missing strings for ${lang}`);
  return (await res.json()) as Record<string, string>;
}

export function detectLang(saved: string): Lang {
  if (saved === "de" || saved === "en") return saved;
  return navigator.language.toLowerCase().startsWith("de") ? "de" : "en";
}

export async function setLang(lang: Lang): Promise<void> {
  fallback = await load("en");
  strings = lang === "en" ? fallback : await load(lang);
  current = lang;
  document.documentElement.lang = lang;
}

export function lang(): Lang {
  return current;
}

export function t(key: string, vars: Record<string, string | number> = {}): string {
  const raw = strings[key] ?? fallback[key] ?? key;
  return raw.replace(/\{(\w+)\}/g, (_m, k: string) => String(vars[k] ?? `{${k}}`));
}
