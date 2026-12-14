import fs from "node:fs";
import path from "node:path";
import process from "node:process";

const ROOT = process.cwd();
const LOCALES_DIR = path.join(ROOT, "src", "i18n", "locales");
const MANIFEST_PATH = path.join(ROOT, "src", "i18n", "manifest.ts");

const EXPECTED_CODES = [
  "en",
  "ar",
  "es",
  "fr",
  "de",
  "pt",
  "ru",
  "tr",
  "zh",
  "ja",
  "ko",
  "hi",
  "id",
  "it",
  "ur",
];

const PLACEHOLDER_RE = /\{([a-zA-Z0-9_]+)\}/g;
const ARABIC_RE = /[\u0600-\u06FF]/;

function extractPlaceholders(value) {
  const found = new Set();
  for (const match of value.matchAll(PLACEHOLDER_RE)) {
    found.add(match[1]);
  }
  return Array.from(found).sort();
}

function collectSourceFiles(dir) {
  const out = [];
  if (!fs.existsSync(dir)) return out;
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      out.push(...collectSourceFiles(full));
    } else if (/\.(ts|tsx|css)$/.test(entry.name)) {
      out.push(full);
    }
  }
  return out;
}

const errors = [];

// 1. Validate manifest contains all 15 locale codes.
if (!fs.existsSync(MANIFEST_PATH)) {
  errors.push(`Missing manifest: ${MANIFEST_PATH}`);
} else {
  const manifestSrc = fs.readFileSync(MANIFEST_PATH, "utf8");
  for (const code of EXPECTED_CODES) {
    if (!manifestSrc.includes(`code: "${code}"`)) {
      errors.push(`Manifest missing locale code "${code}"`);
    }
  }
}

// 2. Parse en.json as canonical reference.
const enPath = path.join(LOCALES_DIR, "en.json");
if (!fs.existsSync(enPath)) {
  errors.push(`Missing base locale: ${enPath}`);
  console.error(errors.join("\n"));
  process.exit(1);
}

let enDict;
try {
  enDict = JSON.parse(fs.readFileSync(enPath, "utf8"));
} catch (err) {
  errors.push(`Failed to parse en.json: ${err.message}`);
  console.error(errors.join("\n"));
  process.exit(1);
}

const enKeys = Object.keys(enDict).sort();
if (enKeys.length === 0) {
  errors.push("en.json has 0 keys");
}

// 3. Validate all 15 locale JSON files for parity, non-empty strings, and placeholders.
const localeFiles = fs.existsSync(LOCALES_DIR)
  ? fs.readdirSync(LOCALES_DIR).filter((name) => name.endsWith(".json"))
  : [];

for (const code of EXPECTED_CODES) {
  const fileName = `${code}.json`;
  const filePath = path.join(LOCALES_DIR, fileName);
  if (!fs.existsSync(filePath)) {
    errors.push(`Missing locale file: ${fileName}`);
    continue;
  }

  let dict;
  try {
    dict = JSON.parse(fs.readFileSync(filePath, "utf8"));
  } catch (err) {
    errors.push(`Failed to parse ${fileName}: ${err.message}`);
    continue;
  }

  if (!dict || typeof dict !== "object" || Array.isArray(dict)) {
    errors.push(`${fileName} must be a JSON object`);
    continue;
  }

  const keys = Object.keys(dict).sort();
  const keySet = new Set(keys);
  const enSet = new Set(enKeys);

  for (const key of enKeys) {
    if (!keySet.has(key)) {
      errors.push(`[${code}] Missing key: ${key}`);
      continue;
    }
    const val = dict[key];
    if (typeof val !== "string" || val.trim().length === 0) {
      errors.push(`[${code}] Empty or non-string value for key: ${key}`);
      continue;
    }
    const expectedVars = extractPlaceholders(enDict[key]);
    const actualVars = extractPlaceholders(val);
    if (expectedVars.join(",") !== actualVars.join(",")) {
      errors.push(
        `[${code}] Placeholder mismatch on "${key}": expected [${expectedVars.join(", ")}], got [${actualVars.join(", ")}]`,
      );
    }
  }

  for (const key of keys) {
    if (!enSet.has(key)) {
      errors.push(`[${code}] Extra stale key: ${key}`);
    }
  }
}

for (const fileName of localeFiles) {
  const stem = fileName.replace(/\.json$/, "");
  if (!EXPECTED_CODES.includes(stem)) {
    errors.push(`Unexpected locale file not in 15-language manifest: ${fileName}`);
  }
}

// 4. Ensure zero stray hardcoded Arabic characters outside src/i18n/locales/ and manifest.ts.
const scanTargets = [
  path.join(ROOT, "index.html"),
  path.join(ROOT, "src", "App.tsx"),
  path.join(ROOT, "src", "main.tsx"),
  path.join(ROOT, "src", "index.css"),
  path.join(ROOT, "src", "i18n", "index.ts"),
  path.join(ROOT, "src", "i18n", "types.ts"),
  ...collectSourceFiles(path.join(ROOT, "src", "components")),
  ...collectSourceFiles(path.join(ROOT, "src", "utils")),
  ...collectSourceFiles(path.join(ROOT, "src", "hooks")),
  ...collectSourceFiles(path.join(ROOT, "src", "types")),
];

for (const filePath of scanTargets) {
  if (!fs.existsSync(filePath)) continue;
  const lines = fs.readFileSync(filePath, "utf8").split(/\r?\n/);
  lines.forEach((line, idx) => {
    if (ARABIC_RE.test(line)) {
      const rel = path.relative(ROOT, filePath);
      errors.push(`Hardcoded Arabic text found in ${rel}:${idx + 1}`);
    }
  });
}

if (errors.length > 0) {
  console.error(`i18n verification FAILED (${errors.length} issue${errors.length === 1 ? "" : "s"}):`);
  for (const err of errors) {
    console.error(`  - ${err}`);
  }
  process.exit(1);
}

console.log(
  `i18n verification PASSED: ${EXPECTED_CODES.length} locales, ${enKeys.length} keys per locale (100% parity, 0 stray hardcoded Arabic strings).`,
);
