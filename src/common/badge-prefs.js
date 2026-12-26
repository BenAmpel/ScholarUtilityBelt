// Which ranking badges a Scholar result row shows inline, and the plain text around them. Pure: no DOM, no storage.
//
// A row can match a dozen lists at once. Showing every badge made the venue line louder than the title, so the row now
// shows at most two (the user's preferred lists, in order) and puts the rest in a popover. This module decides the
// split; content.js draws it. Editions and list names come from the one table in quality.js (LIST_EDITIONS /
// BADGE_SOURCES), so a year is never typed twice.

import { BADGE_SOURCES, LIST_EDITIONS, quartileListYear } from "./quality.js";

/** Key inside the settings object (settings.primaryRankings) holding the user's ordered list of system ids. */
export const RANKING_PREFS_KEY = "primaryRankings";

/** How many ranking badges a row shows inline. */
export const MAX_PRIMARY = 2;

/**
 * Group id: "the first business list that lists this venue", tried in BUSINESS_LISTS order. Graded lists come first
 * because a grade says more than a yes/no membership list (an FT50 journal is also ABS 4* and ABDC A*).
 */
export const BUSINESS_GROUP = "business";
export const BUSINESS_LISTS = ["abs", "abdc", "vhb", "fnege", "ft50", "utd24"];

/** Default inline lists: the best SJR quartile, then the first business list that matches. */
export const DEFAULT_PRIMARY = ["quartile", BUSINESS_GROUP];

// Labels that are not rankings: a pre-print server ("not peer reviewed") and ACL's Findings track. They are status
// facts about the paper, so they never compete for the two ranking slots and never hide in the popover.
const STATUS_KINDS = new Set(["preprint", "findings"]);

// Year of the bundled top-2% dataset (Ioannidis/Elsevier, version 9). The data file's meta is read only on profile
// pages, so the year is pinned here and checked against scripts/build_top2pct.mjs by tests/badge-prefs.test.mjs.
const TOP2PCT_YEAR = 2025;

// Short names for the picker and the popover, in the order the options page lists them.
const SYSTEM_ORDER = [
  ["quartile", "SJR quartile"],
  ["abs", "ABS / AJG"],
  ["abdc", "ABDC"],
  ["vhb", "VHB"],
  ["fnege", "FNEGE"],
  ["ft50", "FT50"],
  ["utd24", "UTD24"],
  ["core", "CORE"],
  ["ccf", "CCF"],
  ["era", "ERA"],
  ["norwegian", "Norwegian level"],
  ["kci", "KCI (Korea)"],
  ["tssci", "TSSCI / THCI (Taiwan)"],
  ["h5", "h5-index"],
  ["if", "Impact Factor"],
  ["jcr", "JCR quartile"],
  ["custom", "Your own list"],
];

// A year only when the edition is one plain year ("2024", or "2025, as given in ..."). CORE's edition mixes ICORE2026
// with an older portal rank, so it has none; lists with no recorded edition have none.
function editionYear(kind) {
  const e = LIST_EDITIONS[kind]?.edition;
  const m = typeof e === "string" ? e.match(/^(\d{4})(?:$|,)/) : null;
  return m ? Number(m[1]) : null;
}

const SOURCE_BY_KIND = Object.fromEntries(BADGE_SOURCES.map((s) => [s.kind, s]));

/**
 * One entry per ranking system the extension badges: { id, label, source, year, scope }.
 * `id` is the badge kind. `year` is a number or null (never guessed). `scope` is "venue" for lists shown on result
 * rows and "researcher" for the top-2% panel on profile pages, which is never a row badge.
 */
export function rankingSystems() {
  const systems = SYSTEM_ORDER.map(([id, label]) => ({
    id,
    label,
    source: LIST_EDITIONS[id]?.label || SOURCE_BY_KIND[id]?.list || label,
    year: editionYear(id),
    scope: "venue",
  }));
  systems.push({
    id: "top2pct",
    label: "Top 2% scientists",
    source: "Ioannidis/Elsevier science-wide author databases of standardized citation indicators",
    year: TOP2PCT_YEAR,
    scope: "researcher",
  });
  return systems;
}

const VENUE_IDS = new Set(SYSTEM_ORDER.map(([id]) => id));

/**
 * The choices for the options page's "Ranking lists shown on each result" pickers: [{ value, label }]. The business
 * group comes first, then every list a result row can show (not the top-2% panel, which is about researchers).
 */
export function rankingPrefChoices() {
  return [
    { value: BUSINESS_GROUP, label: "First business list that has the venue (ABS, ABDC, VHB, FNEGE, FT50, UTD24)" },
    ...rankingSystems()
      .filter((s) => s.scope === "venue")
      .map((s) => ({ value: s.id, label: s.source && s.source !== s.label ? `${s.label}: ${s.source}${s.year ? ` ${s.year}` : ""}` : s.label })),
  ];
}

/** The stored preference cleaned up: known ids (or the business group), no repeats, at most two; else the default. */
export function normalizePrefs(prefs) {
  if (!Array.isArray(prefs)) return [...DEFAULT_PRIMARY];
  const out = [];
  for (const p of prefs) {
    const id = typeof p === "string" ? p.trim() : "";
    if (!(VENUE_IDS.has(id) || id === BUSINESS_GROUP) || out.includes(id)) continue;
    out.push(id);
    if (out.length === MAX_PRIMARY) break;
  }
  return out.length ? out : [...DEFAULT_PRIMARY];
}

// Strength of a badge on a common 0-1 scale, for the fallback when no preferred list matches. Grades are spread so the
// top grade of every graded list sits at 1; membership lists sit where their members usually rank.
const GRADE = {
  quartile: { Q1: 0.85, Q2: 0.6, Q3: 0.35, Q4: 0.15 },
  jcr: { Q1: 0.8, Q2: 0.55, Q3: 0.3, Q4: 0.1 },
  abs: { "4*": 1, 4: 0.9, 3: 0.7, 2: 0.4, 1: 0.2 },
  abdc: { "A*": 1, A: 0.8, B: 0.5, C: 0.3, D: 0.1 },
  vhb: { "A+": 1, A: 0.85, B: 0.6, C: 0.4, D: 0.2, E: 0.1 },
  fnege: { "1*": 1, 1: 0.85, 2: 0.6, 3: 0.4, 4: 0.2 },
  core: { "A*": 1, A: 0.8, B: 0.5, C: 0.3 },
  ccf: { A: 1, B: 0.7, C: 0.4 },
  norwegian: { 2: 0.85, 1: 0.4 },
};

function gradeOf(badge) {
  const m = badge?.metadata || {};
  const text = String(badge?.text || "").trim();
  switch (badge?.kind) {
    case "quartile": return String(m.quartile || text).toUpperCase();
    case "jcr": return String(m.quartile || text.split(/\s+/).pop() || "").toUpperCase();
    case "norwegian": return String(m.level || text.replace(/^Level\s*/i, ""));
    default: return String(m.rank || text.replace(/^\S+\s+/, "")).toUpperCase();
  }
}

/** Strength of one badge, 0 (unknown) to 1. Exported for tests and for ordering the popover. */
export function badgeStrength(badge) {
  const kind = badge?.kind;
  if (GRADE[kind]) return GRADE[kind][gradeOf(badge)] ?? 0;
  switch (kind) {
    case "ft50": case "utd24": return 1;
    case "h5": { const h = Number(badge.metadata?.h5); return Number.isFinite(h) && h > 0 ? Math.min(0.9, h / 150) : 0; }
    case "if": { const v = Number(badge.metadata?.impact); return Number.isFinite(v) && v > 0 ? Math.min(0.9, v / 12) : 0; }
    case "era": return 0.3;
    case "kci": return 0.3; // indexed or not, not a rank
    case "tssci": return badge.metadata?.tier === 1 ? 0.4 : 0.3; // both tiers are core journals
    case "custom": return 0.5;
    default: return 0;
  }
}

/**
 * Split a row's badges (the array qualityBadgesForVenue builds, after the qualityBadgeKinds filter) into
 * { primary, rest, status }. The same badge objects come back, never copies.
 * - primary: at most two ranking badges, one per preferred system, in preference order. A system with several badges
 *   (JCR: JIF, JCI, AIS, 5Y) gives its first. "business" takes the first of BUSINESS_LISTS the venue is on. When no
 *   preferred system matches, primary is the single strongest ranking badge (ties: the earlier badge).
 * - rest: every other ranking badge, in the order given (for the popover).
 * - status: pre-print and ACL Findings labels. Not rankings; show them inline next to primary, outside the cap.
 */
export function splitBadges(badges, prefs) {
  const list = Array.isArray(badges) ? badges.filter((b) => b && typeof b === "object" && b.kind) : [];
  const status = list.filter((b) => STATUS_KINDS.has(b.kind));
  const ranking = list.filter((b) => !STATUS_KINDS.has(b.kind));
  const used = new Set();
  const primary = [];
  const take = (kind) => {
    const b = ranking.find((x) => x.kind === kind && !used.has(x));
    if (b) { used.add(b); primary.push(b); }
    return !!b;
  };
  for (const id of normalizePrefs(prefs)) {
    if (primary.length >= MAX_PRIMARY) break;
    if (id === BUSINESS_GROUP) BUSINESS_LISTS.some((k) => take(k));
    else take(id);
  }
  if (!primary.length && ranking.length) {
    let best = ranking[0];
    for (const b of ranking) if (badgeStrength(b) > badgeStrength(best)) best = b;
    used.add(best);
    primary.push(best);
  }
  return { primary, rest: ranking.filter((b) => !used.has(b)), status };
}

// The list name and year a tooltip opens with. Imported SJR or JCR files report their own year through `meta`.
function listLabel(kind, meta) {
  const sys = rankingSystems().find((s) => s.id === kind);
  let year = sys?.year ?? null;
  if (kind === "quartile") year = quartileListYear(meta?.quartilesMeta);
  if (kind === "jcr" && meta?.jcrMeta?.year) year = meta.jcrMeta.year;
  const name = kind === "jcr" ? "Journal Citation Reports" : kind === "h5" ? "Google Scholar Metrics" : sys?.source || "";
  if (kind === "quartile" && !year) return `${name} (year not recorded)`;
  return year ? `${name} ${year}` : name;
}

/**
 * One plain sentence for a badge's hover text, from what is already on the badge:
 * "SCImago Journal Rank 2024: Q1, the best quartile across the journal's subject categories".
 * SJR badges carry no subject category, so none is named; a JCR badge names its category when the import had one.
 * `meta` ({ quartilesMeta, jcrMeta }) is optional, for the year of an imported file.
 */
export function badgeTooltip(badge, meta = {}) {
  if (!badge || typeof badge !== "object") return "";
  const m = badge.metadata || {};
  const text = String(badge.text || "").trim();
  const kind = badge.kind;
  let body;
  switch (kind) {
    case "quartile":
      body = m.userCorrected
        ? `Your correction: ${gradeOf(badge)}. ${listLabel(kind, meta)} lists ${m.listQuartile}`
        : `${listLabel(kind, meta)}: ${gradeOf(badge)}, the best quartile across the journal's subject categories`;
      break;
    case "jcr": {
      const measure = String(m.system || "").replace(/^JCR\s+/, "") || "indicator";
      const cat = m.jcrData?.category ? ` in ${m.jcrData.category}` : "";
      body = `${listLabel(kind, meta)}: ${gradeOf(badge)}${cat} (${measure})`;
      break;
    }
    case "abs": case "abdc": case "vhb": case "fnege": case "core": case "ccf":
      body = `${listLabel(kind, meta)}: rank ${gradeOf(badge)}`;
      break;
    case "norwegian":
      body = `${listLabel(kind, meta)}: Level ${gradeOf(badge)}`;
      break;
    case "ft50": case "utd24": case "era":
      body = `${listLabel(kind, meta)}: listed`;
      break;
    case "kci":
      body = `${listLabel(kind, meta)}: ${m.status || "Listed"}. An index status, not a rank`;
      break;
    case "tssci":
      body = `${listLabel(kind, meta)}: ${m.index || "core journal"}, Tier ${m.tier}`;
      break;
    case "h5":
      body = `${listLabel(kind, meta)}: h5-index ${m.h5 ?? text.replace(/^h5:\s*/i, "")}`;
      break;
    case "if": {
      const v = Number(m.impact);
      body = `${listLabel(kind, meta)}: ${Number.isFinite(v) ? v.toFixed(1) : text.replace(/^IF\s*/i, "")}`;
      break;
    }
    case "custom":
      body = `Your list${m.listName ? ` "${m.listName}"` : ""}: ${text}`;
      break;
    case "preprint":
      body = `${text}: a pre-print server, not a peer-reviewed venue`;
      break;
    case "findings":
      body = "ACL Findings: peer reviewed and archival, but a companion track, not the main conference program";
      break;
    default:
      body = m.system ? `${m.system}: ${text}` : text;
  }
  if (m.nearMatch) {
    body += m.nearMatchVetted
      ? `. Listed as "${m.nearMatch}"`
      : `. Close match, not exact: the list entry is "${m.nearMatch}"`;
  }
  return body;
}

/** Below this size (in percent) the Emerging comparison is too weak to label. */
export const EMERGING_MIN_PCT = 10;

/**
 * Plain wording for the Emerging score that used to read "Emerging ~-29%". The score is not a trend over time: it
 * compares this paper's citations with the median paper from the same venue and year (content.js getEmergingMetrics:
 * (citations - expected) / expected; when only a yearly rate is known, citations per year against the median rate).
 *
 * `value` is the percent (-29), or { pct, basis: "total" | "rate", source: "local" | "openalex", lowConfidence }.
 * The comparison group is papers seen on Scholar pages (local, the default) or OpenAlex's venue-year set; the wording
 * names which, since a local median can rest on a handful of papers.
 * Returns { short, explain }. `short` is null when the difference is under EMERGING_MIN_PCT or not a number.
 */
export function emergingText(value) {
  const v = value && typeof value === "object" ? value : { pct: value };
  const pct = typeof v.pct === "number" ? v.pct : Number.NaN;
  if (!Number.isFinite(pct)) return { short: null, explain: "" };
  const rate = v.basis === "rate";
  const above = pct > 0;
  const size = Math.abs(pct);
  const peers = v.source === "openalex"
    ? "the median paper OpenAlex lists for the same venue and year"
    : "the median of the papers from the same venue and year seen on Scholar pages";
  const small = v.lowConfidence ? ", and only a few such papers have been seen so far" : "";
  let explain;
  if (pct <= -100 && !rate) {
    explain = `This paper has no citations yet, while ${peers} has some${small}.`;
  } else if (above && size >= 100) {
    const times = (1 + pct / 100).toFixed(1).replace(/\.0$/, "");
    explain = rate
      ? `This paper gains citations about ${times} times as fast per year as ${peers}${small}.`
      : `This paper has about ${times} times as many citations as ${peers}${small}.`;
  } else {
    const n = Math.round(size);
    explain = rate
      ? `This paper gains citations ${n}% ${above ? "faster" : "slower"} per year than ${peers}${small}.`
      : `This paper has ${n}% ${above ? "more" : "fewer"} citations than ${peers}${small}.`;
  }
  const short = size < EMERGING_MIN_PCT ? null : above ? "Cited more than peers" : "Cited less than peers";
  return { short, explain };
}
