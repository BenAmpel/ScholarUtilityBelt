// KCI (Korea Citation Index, National Research Foundation of Korea) badges. KCI is an index status, not a rank.
// Kept out of compileQualityIndex: the list is fetched only for readers who have the badge on, and matching is exact
// only, on the Korean or the foreign name.
import { hasCjk, normalizeVenueName } from "./quality.js";

// Status codes in src/data/kci2025.txt.gz (scripts/build_kci.py): E = 우수등재, L = 등재, C = 등재후보.
const KCI_TEXT = { E: "KCI Excellent", L: "KCI", C: "KCI Candidate" };
const KCI_STATUS = { E: "Excellent", L: "Listed", C: "Candidate" };
const ELLIPSIS = /…|\.{3}/;

/**
 * Whether the reader gets KCI badges. Their own choice in Options wins. With no choice, on for a Korean browser
 * language, Scholar's Korean domain or its hl=ko interface.
 */
export function kciEnabled(settings, { uiLang = "", host = "", hl = "" } = {}) {
  const chosen = settings?.qualityBadgeKinds?.kci;
  if (typeof chosen === "boolean") return chosen;
  const korean = (v) => /^ko(?:[-_]|$)/i.test(String(v || ""));
  return korean(uiLang) || korean(hl) || String(host).toLowerCase() === "scholar.google.co.kr";
}

/**
 * Map of normalised name to status code, from "code<TAB>Korean name<TAB>foreign name" lines. A name such as
 * "사회와역사(구 ...)" also matches without its closing parenthesis. A name that two journals share with different
 * statuses is left out.
 */
export function buildKciIndex(text) {
  const index = new Map();
  const conflicts = new Set();
  const add = (key, code) => {
    if (key.length < 2 || conflicts.has(key)) return;
    if (index.has(key) && index.get(key) !== code) {
      index.delete(key);
      conflicts.add(key);
    } else {
      index.set(key, code);
    }
  };
  for (const line of String(text || "").split(/\r?\n/)) {
    const [code, ...names] = line.split("\t");
    if (!KCI_TEXT[code]) continue;
    for (const name of names) {
      if (!name) continue;
      add(normalizeVenueName(name), code);
      // Only a Korean or Chinese outer name: an English one would skip the build script's checks on English names.
      const outer = normalizeVenueName(name.replace(/\s*[(（][^()（）]*[)）]\s*$/, ""));
      if (hasCjk(outer)) add(outer, code);
    }
  }
  return index;
}

/** The KCI badge for a venue, or null. A venue Scholar cut short is not a whole name, so it gets none. */
export function kciBadgeForVenue(venue, index) {
  if (!index?.size || ELLIPSIS.test(String(venue || ""))) return null;
  const v = normalizeVenueName(venue);
  const code = v && index.get(v);
  if (!code) return null;
  return {
    kind: "kci",
    text: KCI_TEXT[code],
    metadata: {
      status: KCI_STATUS[code],
      system: "KCI (Korea Citation Index) journal list, 25 August 2025. An index status, not a rank.",
      venueShown: String(venue || "").replace(/\s+/g, " ").trim(),
      venueMatched: v,
    },
  };
}
