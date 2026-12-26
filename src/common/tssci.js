// TSSCI and THCI (Taiwan's social sciences and humanities core journals) badges. Follows kci.js: kept out of
// compileQualityIndex, fetched only for readers who have the badge on, matched exactly on the Chinese or English name.
import { hasCjk, normalizeVenueName } from "./quality.js";

// Codes in src/data/tssci2025.txt.gz (scripts/build_tssci.py): the index, then the tier.
const INDEXES = { S: "TSSCI", H: "THCI", B: "THCI/TSSCI" };
const CODE = /^([SHB])([12])$/;
const ELLIPSIS = /…|\.{3}/;

/**
 * Whether the reader gets these badges. Their own choice in Options wins. With no choice, on for a Taiwanese browser
 * language, Scholar's Taiwanese domain or its hl=zh-TW interface. Hong Kong's zh-HK is not Taiwan.
 */
export function tssciEnabled(settings, { uiLang = "", host = "", hl = "" } = {}) {
  const chosen = settings?.qualityBadgeKinds?.tssci;
  if (typeof chosen === "boolean") return chosen;
  const taiwan = (v) => /^zh[-_](?:hant[-_])?tw$/i.test(String(v || ""));
  return taiwan(uiLang) || taiwan(hl) || String(host).toLowerCase() === "scholar.google.com.tw";
}

// 臺 and 台 are the same character in journal names; sources mix them.
const venueKey = (name) => {
  const key = normalizeVenueName(name);
  return hasCjk(key) ? key.replaceAll("臺", "台") : key;
};

/** Map of normalised name to code, from "code<TAB>name<TAB>name..." lines. A name with two codes is left out. */
export function buildTssciIndex(text) {
  const index = new Map();
  const conflicts = new Set();
  for (const line of String(text || "").split(/\r?\n/)) {
    const [code, ...names] = line.split("\t");
    if (!CODE.test(code)) continue;
    for (const name of names) {
      const key = venueKey(name);
      if (key.length < 2 || conflicts.has(key)) continue;
      if (index.has(key) && index.get(key) !== code) {
        index.delete(key);
        conflicts.add(key);
      } else {
        index.set(key, code);
      }
    }
  }
  return index;
}

/** The badge for a venue, or null. A venue Scholar cut short is not a whole name, so it gets none. */
export function tssciBadgeForVenue(venue, index) {
  if (!index?.size || ELLIPSIS.test(String(venue || ""))) return null;
  const v = venueKey(venue);
  const [, list, tier] = CODE.exec((v && index.get(v)) || "") || [];
  if (!list) return null;
  return {
    kind: "tssci",
    text: `${INDEXES[list]} Tier ${tier}`,
    metadata: {
      index: INDEXES[list],
      tier: Number(tier),
      system: "TSSCI and THCI core journals, 2023 to 2025 review lists.",
      venueShown: String(venue || "").replace(/\s+/g, " ").trim(),
      venueMatched: v,
    },
  };
}
