// Venue quality index helpers.
// Everything here is local-only; no network calls.
import { buildConferenceIndex, cleanListName, foldLatin, looksLikeConference, matchAcronym, matchConference, sharedAcronyms, MAX_VENUE, SEPARATE_VOLUME } from "./conference-match.js";

// Big annual CS/ML conferences (NeurIPS, ICML-style "Nth Annual Conference on X")
// spell the ordinal out in their official proceedings title instead of using a
// digit ("The Fortieth Annual Conference on..." not "The 40th Annual..."), and
// it changes every year. Matched as a whole leading word (or "tens ones" pair,
// since non-letters were already turned into spaces above) so it only strips
// the ordinal itself, the same as the digit-ordinal rule below strips "30th".
const ORDINAL_ONES = "first|second|third|fourth|fifth|sixth|seventh|eighth|ninth";
const ORDINAL_TEENS = "tenth|eleventh|twelfth|thirteenth|fourteenth|fifteenth|sixteenth|seventeenth|eighteenth|nineteenth";
const ORDINAL_TENS = "twentieth|thirtieth|fortieth|fiftieth|sixtieth|seventieth|eightieth|ninetieth";
const ORDINAL_TENS_WORD = "twenty|thirty|forty|fifty|sixty|seventy|eighty|ninety";
const LEADING_WORD_ORDINAL_ANNUAL = new RegExp(
  `^(?:${ORDINAL_ONES}|${ORDINAL_TEENS}|${ORDINAL_TENS}|(?:${ORDINAL_TENS_WORD}) (?:${ORDINAL_ONES}))\\s+annual\\s+`
);

// The same venue names come up again and again (in several bundled lists and on every result), so each normalized
// form is remembered for the page's lifetime. Pure function of its input, so a cached answer is always the same.
const NORMALIZED_VENUE_CACHE = new Map();
const NORMALIZED_VENUE_CACHE_MAX = 250000;
export function normalizeVenueName(s) {
  const key = String(s || "");
  const hit = NORMALIZED_VENUE_CACHE.get(key);
  if (hit !== undefined) return hit;
  const t = normalizeVenueNameUncached(key);
  if (NORMALIZED_VENUE_CACHE.size < NORMALIZED_VENUE_CACHE_MAX) NORMALIZED_VENUE_CACHE.set(key, t);
  return t;
}
const TRAILING_ABBREVS = new Set(["tois", "isr", "isj", "jmis", "misq", "ejis", "jais", "jsis", "dss", "kais", "tkdd", "tocs", "tods", "tis"]);
// True when the string's last character is an ASCII digit. Every trailing-number rule below needs one, so the
// (unanchored, whole-string) regexes only run on names that can match them.
function endsWithDigit(t) {
  const c = t.charCodeAt(t.length - 1);
  return c >= 48 && c <= 57;
}
// Korean, Chinese and Japanese venue names. The ASCII rules below would reduce them to "", so they have their own form.
const CJK_SCRIPT = /[\p{Script=Hangul}\p{Script=Han}\p{Script=Hiragana}\p{Script=Katakana}]/u;
export function hasCjk(s) {
  return CJK_SCRIPT.test(String(s || ""));
}
// Latin words that describe a volume or page range, not a title.
const LOCATOR_WORDS = new Set(["vol", "volume", "issue", "iss", "number", "page", "pages"]);
// A trailing run of volume, issue, page and year numbers, with their markers ("48 3 635 660", "제48권 제3호", "vol 48").
const CJK_TRAILING_LOCATORS = /(?:\s+(?:(?:vol|volume|no|number|issue|iss|pp?)\s+)?(?:[제第]\s*)?\d+(?:\s*[권호집卷号號巻期])?)+$/;

/**
 * The rule for a name that holds any Hangul, Han or Kana (after NFKC, so macOS NFD Hangul and full-width forms agree):
 *  1. If one unbroken stretch of Latin text in it has two or more words of three letters or more, it carries an English
 *     title ("경영학연구 (Korean Management Review)"): the name normalises exactly as an ASCII name always has.
 *  2. Otherwise the CJK letters are kept, with a-z and digits ("KBS 경영연구" stays whole, not "kbs"). Trailing
 *     volume, issue, page and year numbers go, then all spaces (Korean word spacing varies from source to source).
 * Keys from rule 2 are only ever matched exactly (see findBestMatchEntry).
 */
function normalizeCjkVenueName(s) {
  const n = String(s).normalize("NFKC");
  const hasEnglishTitle = n.split(/[\p{Script=Hangul}\p{Script=Han}\p{Script=Hiragana}\p{Script=Katakana}ー]+/u)
    .some((run) => (run.match(/[A-Za-z]{3,}/g) || []).filter((w) => !LOCATOR_WORDS.has(w.toLowerCase())).length >= 2);
  if (hasEnglishTitle) return normalizeLatinVenueName(n);
  let t = n
    .toLowerCase()
    .replace(/&/g, " and ")
    .replace(/[^a-z0-9ー\p{Script=Hangul}\p{Script=Han}\p{Script=Hiragana}\p{Script=Katakana}]+/gu, " ")
    .trim()
    .replace(/^(19|20)\d{2}\s+/, "")
    .replace(CJK_TRAILING_LOCATORS, "");
  const sp = t.lastIndexOf(" ");
  if (sp > 0 && TRAILING_ABBREVS.has(t.slice(sp + 1))) t = t.slice(0, sp);
  return t.replace(/\s+/g, "");
}

function normalizeVenueNameUncached(s) {
  return CJK_SCRIPT.test(s) ? normalizeCjkVenueName(s) : normalizeLatinVenueName(s);
}

// Letters of another alphabet (Cyrillic, Greek, Arabic). Such a name keeps its letters, so that what is left of it after
// dropping them ("журнал MIS" to "mis") cannot be another venue's name. A real English title beside it (two words) wins.
const OTHER_SCRIPT = /[^\P{L}\p{Script=Latin}\p{Script=Common}]/u;

/**
 * The key an accented name had before accents were folded ("Revue française" was "revue fran aise"), or "" when it is the
 * same as today's. The bundled SJR, h5 and Norwegian indexes, imported SJR files and hidden venues hold such keys.
 */
export function legacyVenueKey(s) {
  // eslint-disable-next-line no-control-regex
  if (/^[\x00-\x7f]*$/.test(String(s || ""))) return "";
  const old = normalizeLatinVenueName(CJK_SCRIPT.test(s) ? String(s).normalize("NFKC") : s, false);
  return CJK_SCRIPT.test(s) || old === normalizeVenueName(s) ? "" : old;
}

function normalizeLatinVenueName(s, fold = true) {
  if (fold && !CJK_SCRIPT.test(s) && OTHER_SCRIPT.test(s) && !/[a-z]{3,}[^\p{L}\p{N}]+(?:\p{L}{1,2}[^\p{L}\p{N}]+)*[a-z]{3,}/iu.test(s)) return String(s).normalize("NFKC").toLowerCase().replace(/[^\p{L}\p{M}\p{N}]+/gu, " ").trim().replace(/(?:\s+\d+)+$/, "");
  // After the character-class replace the string holds only a-z, 0-9 and single spaces.
  let t = (fold ? foldLatin(s) : String(s || "").toLowerCase())
    .replace(/&/g, " and ")
    .replace(/[^a-z0-9]+/g, " ")
    .trim();
  // Strip "Proceedings of the" / "Proceedings of" so "Proceedings of the 30th ACM SIGKDD Conference..." matches
  t = t.replace(/^proceedings of the\s+/, "").replace(/^proceedings of\s+/, "").trim();
  // Strip leading "The" so "The China Quarterly" matches "China Quarterly" (e.g. SJR index)
  t = t.replace(/^the\s+/, "").trim();
  // Strip leading ordinal (e.g. "30th ", "1st ") so "30th ACM SIGKDD Conference..." matches "ACM ... Conference..."
  t = t.replace(/^\d+(st|nd|rd|th)\s+/, "").trim();
  // Strip a leading spelled-out ordinal + "annual" (e.g. "Fortieth Annual ", "Thirty Ninth Annual ")
  // so "The Fortieth Annual Conference on Neural Information Processing Systems..." (NeurIPS's own
  // official proceedings title, which spells the ordinal out and changes every year) matches
  // "Conference on Neural Information Processing Systems".
  t = t.replace(LEADING_WORD_ORDINAL_ANNUAL, "").trim();
  // Strip leading year so "2019 IEEE International Conference..." matches "IEEE International Conference..."
  t = t.replace(/^(19|20)\d{2}\s+/, "").trim();
  if (endsWithDigit(t)) {
    // Strip a trailing letter-prefixed article number ("Heliyon, e12345", "Results in Engineering, e113331"): journals
    // that number articles instead of pages. Needs 4+ digits so a name ending in a short code is left alone.
    t = t.replace(/\s+e\d{4,}(?=(?:\s+\d+)*$)/, "").trim();
    // Strip trailing page/date fragment ", N-N" or ", N N" so "Conference (AMCIS), 1-10" matches
    t = t.replace(/\s+\d+\s*-\s*\d+$/, "").trim();
    // Strip trailing number pairs (pages, then volume/issue) so "IEEE Internet of Things Journal 7 (9), 9128 - 9143" → "ieee internet of things journal"
    while (endsWithDigit(t) && /^\S.*\s+\d+\s+\d+$/.test(t)) {
      t = t.replace(/\s+\d+\s+\d+$/, "").trim();
    }
    // Strip trailing single number (e.g. volume "59" in "Hawaii ... 59 516 525" after pages stripped)
    if (endsWithDigit(t)) t = t.replace(/\s+\d+$/, "").trim();
  }
  // Strip trailing parenthetical abbreviation (TOIS), (ISR), etc. so "ACM Transactions on Information Systems (TOIS) 27 (2), 1-19" → "acm transactions on information systems"
  const sp = t.lastIndexOf(" ");
  if (sp > 0 && TRAILING_ABBREVS.has(t.slice(sp + 1))) t = t.slice(0, sp).trim();
  return t;
}

// Volume and issue numbers, page ranges and the publisher after "·": what follows a venue's name on a Scholar line.
const LOCATOR = String.raw`(?:pp?\.?\s*)?[A-Za-z]{0,3}-?\d[\d.]*(?:e\d+)?(?:\s*[-–]\s*[A-Za-z]{0,3}-?\d[\d.]*(?:e\d+)?)?`;
const TRAILING_PAGES = new RegExp(String.raw`(?:,\s*${LOCATOR})+\s*$`);
// What stands in brackets after a volume number: "41 (1)", "12 (Suppl 2)", "81 (PB)". "2024 (Workshops)" is not that.
const ISSUE = /\s*\b(\d+)\s*\(([^)]*)\)/g;
/** The pages at the end, and the volume a line without an issue leaves in front of them ("Nature 521, 436-444"). A year belongs to the name. */
function stripPages(text) {
  const rest = text.replace(TRAILING_PAGES, "");
  return rest === text ? text : rest.replace(/(?<!\b(?:volume|vol|v|part|series|section|type|no|number|issue|iss)\.?)\s+(?!(?:19|20)\d{2}\b)\d{1,4}$/i, "");
}
const isHost = (p) => /^\S+\.[a-z]{2,}$/i.test(p);
/**
 * Text left out of the venue (after a year, a middle dot or a later dash) may still say that the paper is in a separate
 * volume: a word for one, "Industry Track", or another acronym in brackets, "(ICSE-SEIP)". Kept for the conference rules.
 */
const LEFT_OUT = /\b(?:workshops?|wkshps?|companion|adjunct|extended abstracts?|abstracts|posters?|demos?|demonstrations?|tutorials?|treos?|consortium|late[- ]breaking|findings|satellite|challenges?|expo|student|industry|industrial|[a-z]+ (?:track|papers))\b/gi;
const withVolume = (venue, leftOut, between = []) => {
  const text = String(leftOut || "");
  const said = [...between.map((p) => [p.replace(/[()]/g, " ").trim()]), ...text.matchAll(LEFT_OUT), ...text.matchAll(/\([^()]*[A-Z][^()]*[A-Z][^()]*\)/g)].map((m) => m[0].replace(/^\(|\)$/g, "")).filter((t) => t && !venue.toLowerCase().includes(t.toLowerCase()));
  return said.length ? `${venue} ${said.map((t) => `(${t})`).join(" ")}` : venue;
};
function stripLocators(text) {
  const dot = text.search(/\s*·/);
  return stripPages(dot > 0 ? withVolume(text.slice(0, dot), text.slice(dot)) : text)
    // The \b keeps the V of "ICCV 2021", "ECCV 2020" and "WACV 2021" (they read as "ICC", "ECC", "WAC").
    .replace(ISSUE, (all, volume, issue) => {
      if (SEPARATE_VOLUME.test(issue)) return all;
      return /^(?:19|20)\d{2}$/.test(volume) && (!/\d/.test(issue) || /[A-Z]{3}/.test(issue)) ? all : "";
    })
    .replace(/\s*\(\d+\)/g, "")
    // "(Volume 1: Long Papers)" describes the book, and stays for the conference rules to read.
    .replace(/(^|[^(])\s*\b(?:Vol\.?|Volume|V\.?)\s*\d+/gi, "$1")
    .replace(/\s*\b(?:No\.?|Number|Issue|Iss\.?)\s*\d+/gi, "")
    .replace(/[\s,]+$/, "")
    .trim();
}

/**
 * The venue on a Scholar line. A search result reads "A Author, B Author - Journal Name, 2019 - publisher.com", an author
 * profile "Journal Name 41 (1), 236-265, 2024". The venue may hold " - " itself ("Journal of X - Part B").
 */
export function extractVenueFromAuthorsVenue(authorsVenue) {
  // The venue is at the end, behind the authors.
  const line = String(authorsVenue || "").replace(/\s+/g, " ").slice(-2 * MAX_VENUE)
    .replace(/\s*Cited by \d+\s*/gi, "")
    .replace(/\s*All \d+ versions?\s*/gi, "")
    .trim();
  if (!line) return "";
  const parts = line.split(" - ").map((p) => p.trim()).filter(Boolean);
  let venue = parts[0] || "";
  let leftOut = "";
  let between = [];
  // "..., 9128 - 9143, 2020" is one profile line, not authors and a venue.
  if (parts.length === 2 && /^[A-Za-z]?\d+(?:,\s*(?:19|20)\d{2})?$/.test(parts[1]) && !/^(?:19|20)\d{2}$/.test(parts[1])) venue = parts.join("-");
  // "Revista Direito e Sociedade - REDES 9 (2), 139, 2021" is a profile line too: no initials in front, no publisher after.
  else if (parts.length === 2 && /,\s*(?:19|20)\d{2}$/.test(parts[1]) && /\S\s+\S+\s+\S/.test(parts[0]) && !/(?:^|,\s*|…\s*)\p{Lu}{1,5}(?:-\p{Lu})?\s+\p{L}/u.test(parts[0])) venue = parts.join(" - ");
  // "Procedia - Social and Behavioral Sciences 2 (2), 2794-2802, 2010": a volume or pages, and no initials in front.
  else if (parts.length === 2 && /\d,\s*(?:19|20)\d{2}$/.test(parts[1]) && TRAILING_PAGES.test(parts[1].replace(/,\s*(?:19|20)\d{2}$/, "")) && !/(?:^|,\s*|…\s*)\p{Lu}{1,5}(?:-\p{Lu})?\s+\p{L}/u.test(parts[0])) venue = parts.join(" - ");
  else if (parts.length > 1) {
    // Up to the part that ends in the year; without a year, only the part after the authors.
    let end = 1;
    for (let i = 1; i < parts.length; i++) if (/(?:^|,\s*)(?:19|20)\d{2}$/.test(parts[i])) { end = i; break; }
    venue = parts.slice(1, end + 1).join(" - ");
    // Scholar puts only the publisher or host behind the venue. Anything between the two names a volume:
    // "..., 2023 - ICSE-SEIP - ieeexplore.ieee.org".
    const behind = parts.slice(end + 1);
    const publisher = behind.pop() || "";
    between = behind.filter((p) => !isHost(p) && /\p{L}{2}/u.test(p));
    leftOut = [...behind, publisher].filter((p) => !isHost(p)).join(" ");
  }
  // The year at the end, or before what a line without a separator adds after it.
  const dated = venue.match(/^(.+),\s*(?:19|20)\d{2}\s*$/) || venue.match(/^(.+?),\s*(?:19|20)\d{2}\b/);
  if (dated) {
    const tail = venue.slice(dated[1].length);
    venue = dated[1];
    leftOut = `${tail} ${leftOut}`;
    // "..., 2023 SEIP"
    const said = stripPages(tail.replace(/^,\s*\d{4}[\s,:;]*/, ""));
    if (/\p{L}{2}/u.test(said) && !/^\W*(?:online|print|in press|early access|forthcoming)\W*$/i.test(said) && !isHost(said)) between = [said, ...between];
  }
  // Only a year or a web host: this line names no venue.
  if (/^(?:19|20)\d{2}$/.test(venue) || /^[a-z0-9-]+(?:\.[a-z0-9-]+)*\.[a-z]{2,}$/.test(venue)) return "";
  return withVolume(stripLocators(venue), leftOut, between);
}

function parseLines(s) {
  return String(s || "")
    .split(/\r?\n/g)
    .map((l) => l.trim())
    .filter((l) => l && !l.startsWith("#"));
}

function addSynonymsToSet(set, name) {
  for (const syn of cleanListName(name).split("|")) {
    const n = normalizeVenueName(syn);
    if (n) set.add(n);
  }
}

function addSynonymsToMap(map, name, value) {
  for (const syn of cleanListName(name).split("|")) {
    const n = normalizeVenueName(cleanListName(syn));
    if (n) map.set(n, String(value || "").trim());
  }
}

// Lists write some journals with a subtitle that Scholar leaves off: ABS has "MIS Quarterly: Management Information
// Systems", Scholar shows "MIS Quarterly". The part before the colon is the name to match on.
// "Journal of Physics: Part B", "American Economic Review: Insights": what follows the colon names another journal.
const SEPARATE_SERIES = /^\s*(?:(?:part|section|series|volume|letters?|supplements?|insights|workshops?|companion|conference series)\b|[a-z]\b(?!\s+[a-z]))/i;
function subtitleHead(rawName) {
  const i = String(rawName || "").indexOf(":");
  if (i <= 0 || SEPARATE_SERIES.test(String(rawName).slice(i + 1))) return "";
  const head = normalizeVenueName(String(rawName).slice(0, i));
  return head.includes(" ") || head.length >= 8 ? head : "";
}

export function normalizeVhbRank(raw) {
  let r = String(raw || "").trim().toUpperCase();
  if (!r) return "";
  r = r.replace(/\*/g, "+");
  const m = r.match(/A\+?|[BCDE]/);
  return m ? m[0] : "";
}

// ── Your own SJR quartile ────────────────────────────────────────────────────
// A correction is one `journal,Q2` row in settings.qualityQuartiles, the text of the "Quartiles CSV" box in Options.
// These helpers change only the rows that name one journal and leave every other line, comment and blank as it was.

/** One row of the Quartiles box as compileQualityIndex reads it, or null for a comment or a line it skips. */
function quartileRow(line) {
  const t = String(line || "").trim();
  if (!t || t.startsWith("#")) return null;
  const idx = t.lastIndexOf(",");
  if (idx <= 0 || idx >= t.length - 1) return null;
  const q = t.slice(idx + 1).trim();
  if (!/^Q[1-4]$/i.test(q)) return null;
  return { names: t.slice(0, idx).trim().split("|"), q: q.toUpperCase() };
}

const namesKey = (row, key) => !!row && row.names.some((n) => normalizeVenueName(n) === key);

/** Journal key -> quartile as the rows in `text` leave it (a later row wins). */
function quartileRowValues(text) {
  const out = new Map();
  for (const line of String(text || "").split("\n")) {
    const row = quartileRow(line);
    if (!row) continue;
    for (const name of row.names) {
      const key = normalizeVenueName(name);
      if (key) out.set(key, row.q);
    }
  }
  return out;
}

/**
 * Pure: `text` with the quartile for `key` set to `quartile`. The last row naming the journal is rewritten in place
 * when it names nothing else; a row with synonyms (`A|B,Q1`) is left alone and a row of its own goes after it.
 * Older one-name rows for the same journal are dropped.
 */
export function setQuartileRow(text, key, quartile) {
  const lines = String(text || "").split("\n");
  const hits = lines.map((line, i) => (namesKey(quartileRow(line), key) ? i : -1)).filter((i) => i >= 0);
  const single = (i) => quartileRow(lines[i]).names.length === 1;
  const last = hits.length && single(hits[hits.length - 1]) ? hits[hits.length - 1] : -1;
  const drop = new Set(hits.filter((i) => i !== last && single(i)));
  if (last >= 0) {
    const cr = lines[last].endsWith("\r") ? "\r" : "";
    lines[last] = `${lines[last].slice(0, lines[last].lastIndexOf(",") + 1)}${quartile}${cr}`;
  }
  const kept = lines.filter((_, i) => !drop.has(i)).join("\n");
  if (last >= 0) return kept;
  const row = `${key},${quartile}`;
  if (!kept) return row;
  return kept.endsWith("\n") ? `${kept}${row}\n` : `${kept}\n${row}`;
}

/** Pure: `text` without a quartile for `key`. A row with synonyms keeps its other names. */
export function removeQuartileRow(text, key) {
  const out = [];
  for (const line of String(text || "").split("\n")) {
    const row = quartileRow(line);
    if (!namesKey(row, key)) { out.push(line); continue; }
    const names = row.names.filter((n) => normalizeVenueName(n) !== key);
    if (names.length) out.push(`${names.join("|")}${line.slice(line.lastIndexOf(","))}`);
  }
  return out.join("\n");
}

/**
 * Pure: what Options should save for the Quartiles box. `base` is the stored text the box started from, `mine` the
 * box, `theirs` the stored text now. A journal changed in storage meanwhile (a correction or an undo on a Scholar
 * page) is carried into the box's text unless the box changed that journal too; then the box wins and the journal is
 * listed in `replaced`.
 */
export function mergeQuartileText(base, mine, theirs) {
  const done = (text) => ({ text, replaced: [] });
  if (mine === theirs || base === theirs) return done(mine);
  if (mine === base) return done(theirs);
  const was = quartileRowValues(base);
  const have = quartileRowValues(mine);
  const now = quartileRowValues(theirs);
  let text = mine;
  const replaced = [];
  for (const key of new Set([...was.keys(), ...now.keys()])) {
    if (was.get(key) === now.get(key)) continue;
    if (have.get(key) === was.get(key)) text = now.has(key) ? setQuartileRow(text, key, now.get(key)) : removeQuartileRow(text, key);
    else if (have.get(key) !== now.get(key)) replaced.push(key);
  }
  return { text, replaced };
}

/**
 * Pure: what the popover can offer for one badge, or null. Only an SJR badge whose matched journal is in the SJR
 * index itself, so a row never adds a new name to the titles that near matching knows, and only when the venue
 * matched one entry (changing one of several that agree would take the badge away).
 */
export function quartileCorrection(badge, qIndex) {
  if (badge?.kind !== "quartile") return null;
  const m = badge.metadata || {};
  const key = m.venueMatched;
  if (!key || normalizeVenueName(key) !== key || !qIndex?.listQuartiles?.has(key)) return null;
  const corrected = !!m.userCorrected;
  if (!corrected && m.nearMatchCount > 1) return null;
  const current = String(badge.text || "").toUpperCase();
  return { key, current, listQuartile: corrected ? m.listQuartile : current, corrected };
}

/** A badge's text for a list or an export, saying when the quartile is the reader's own. */
export function badgeLabel(badge) {
  return badge?.metadata?.userCorrected ? `${badge.text} (your correction)` : badge?.text;
}

export function parseCsv(text) {
  // Minimal CSV parser (quotes + delimiter detection). Returns { headers, rows }.
  const lines = String(text || "")
    .replace(/^\uFEFF/, "")
    .split(/\r?\n/g)
    .filter((l) => l.trim().length > 0);
  if (!lines.length) return { headers: [], rows: [] };

  const headerLine = lines[0];
  const delims = [",", ";", "\t"];
  let delim = ",";
  let best = -1;
  for (const d of delims) {
    const c = (headerLine.match(new RegExp(`\\${d}`, "g")) || []).length;
    if (c > best) {
      best = c;
      delim = d;
    }
  }

  const parseLine = (line) => {
    const out = [];
    let cur = "";
    let inQ = false;
    for (let i = 0; i < line.length; i++) {
      const ch = line[i];
      if (inQ) {
        if (ch === "\"") {
          const next = line[i + 1];
          if (next === "\"") {
            cur += "\"";
            i++;
          } else {
            inQ = false;
          }
        } else {
          cur += ch;
        }
      } else {
        if (ch === "\"") inQ = true;
        else if (ch === delim) {
          out.push(cur);
          cur = "";
        } else cur += ch;
      }
    }
    out.push(cur);
    return out.map((s) => String(s || "").trim());
  };

  const headers = parseLine(lines[0]);
  const rows = [];
  for (const line of lines.slice(1)) {
    rows.push(parseLine(line));
  }
  return { headers, rows };
}

// ── SCImago (SJR) files ─────────────────────────────────────────────────────

// meta.source of the list that ships with the extension (sw.js tests for the same text).
const BUNDLED_QUARTILES_SOURCE = "SCImago Journal Rank (CSV export)";
export const isBundledQuartiles = (meta) => meta?.source === BUNDLED_QUARTILES_SOURCE;

/**
 * The year of the SJR list in use, as text; null when an imported list does not record one. The bundled list, and a
 * missing meta, give the bundled edition.
 */
export function quartileListYear(meta) {
  if (meta?.year) return String(meta.year);
  return !meta || isBundledQuartiles(meta) ? LIST_EDITIONS.quartile.edition : null;
}

function quartileListName(meta) {
  const year = quartileListYear(meta);
  return `${LIST_EDITIONS.quartile.label}${year ? ` ${year}` : " (year not recorded)"}`;
}

// Two rows for one name keep the better quartile, as scripts/build_scimago_quartiles.py does.
function keepBest(map, name, quartile) {
  const had = map.get(name);
  if (!had || quartile < had) map.set(name, quartile);
}

/**
 * Header and data rows of a SCImago export as { index, rowCount, year }, or null without Title and Best Quartile
 * columns. `year` comes from the "Total Docs. (2024)" header ("(3years)" is another column) and is null without one.
 */
export function scimagoFromRows(headers, rows) {
  const norm = headers.map((h) => String(h || "").trim().toLowerCase());
  const idxTitle = norm.findIndex((h) => h === "title" || h.includes("journal title"));
  const idxBest = norm.findIndex((h) => h.includes("best quartile"));
  if (idxTitle < 0 || idxBest < 0) return null;

  const years = new Set(norm.map((h) => h.match(/^total docs\.?\s*\(\s*((?:19|20)\d\d)\s*\)$/)?.[1]).filter(Boolean));
  const best = new Map();
  let rowCount = 0;
  for (const row of rows) {
    const title = String(row[idxTitle] || "").trim();
    const quartile = String(row[idxBest] || "").trim().toUpperCase();
    if (!title || !/^Q[1-4]$/.test(quartile)) continue;
    keepBest(best, normalizeVenueName(title), quartile);
    rowCount++;
  }
  return { index: Object.fromEntries(best), rowCount, year: years.size === 1 ? Number([...years][0]) : null };
}

export function parseScimagoCsv(text) {
  if (!String(text || "").trim()) return { index: {}, rowCount: 0, year: null };
  const { headers, rows } = parseCsv(String(text).trim());
  const parsed = scimagoFromRows(headers, rows);
  if (!parsed) throw new Error("CSV missing columns: Title and Best Quartile.");
  return parsed;
}

/** The year in an export's file name ("scimagojr 2024.csv"), or null when there is none or it is not clear which. */
export function scimagoFileYear(filename) {
  const name = String(filename || "").toLowerCase();
  const years = new Set(name.match(/(?<!\d)(?:1999|20\d\d)(?!\d)/g));
  if (years.size === 1) return Number([...years][0]);
  const after = name.match(/scimagojr[\s_-]*(1999|20\d\d)(?!\d)/);
  return after ? Number(after[1]) : null;
}

// Both lists under today's venue names. A name is normalized until it stops changing, so a key stored already
// normalized and the same key from the bundled file always meet.
function byVenueName(index) {
  const map = new Map();
  for (const [key, quartile] of Object.entries(index || {})) {
    let name = normalizeVenueName(key);
    for (let next = normalizeVenueName(name); next !== name; next = normalizeVenueName(name)) name = next;
    if (name) keepBest(map, name, quartile);
  }
  return map;
}

/**
 * An imported index against the bundled file ({ index, meta }): journals with a different quartile, journals only in
 * the import and bundled journals the import lacks. Throws when the bundled file holds no list.
 */
export function compareQuartileLists(imported, bundled) {
  const mine = byVenueName(imported);
  const theirs = byVenueName(bundled?.index);
  if (!theirs.size) throw new Error("The built-in list is empty.");
  let changed = 0;
  let added = 0;
  for (const [name, quartile] of mine) {
    if (!theirs.has(name)) added++;
    else if (theirs.get(name) !== quartile) changed++;
  }
  return { year: quartileListYear(bundled.meta), changed, added, absent: theirs.size - (mine.size - added) };
}

/** The sentences Options shows about the list in use. `comparison` is null when it could not be made. */
export function quartileListSummary(index, meta, comparison) {
  if (!Object.keys(index || {}).length) {
    return "No SJR list is loaded. The built-in list returns after the next extension or browser update.";
  }
  const year = quartileListYear(meta);
  if (isBundledQuartiles(meta)) return `Quartiles in use: the built-in SCImago Journal Rank list, ${year}.`;
  const what = meta?.source === "SCImago (download)" ? "a downloaded SCImago list" : "your imported SCImago file";
  const out = [`Quartiles in use: ${what}, ${year || "year not recorded"}.`];
  if (comparison) {
    const { changed, added, absent } = comparison;
    const n = (x) => x.toLocaleString("en-US");
    out.push(`Compared with the built-in ${comparison.year} list, ${n(changed)} ${changed === 1 ? "journal has" : "journals have"} a different quartile, ${n(added)} ${added === 1 ? "is" : "are"} new and ${n(absent)} built-in ${absent === 1 ? "journal is" : "journals are"} not in this list.`);
  } else {
    out.push("It could not be compared with the built-in list.");
  }
  const when = String(meta?.importedAt || "").slice(0, 10);
  if (when) out.push(`Imported ${when}.`);
  out.push("Rows in the Quartiles CSV box override it.");
  return out.join(" ");
}

export function compileQualityIndex(settings, extra = {}) {
  const ft50 = new Set();
  const utd24 = new Set();
  const abdc = new Map(); // venue -> A*/A/B/C/D
  const vhb = new Map(); // venue -> A+/A/B/C/D/E
  const fnege = new Map(); // venue -> 1*/1/2/3/4
  const quartiles = new Map(); // venue -> Q1/Q2/Q3/Q4
  const core = new Map(); // venue -> A*/A/B/C or similar (includes ICORE)
  const ccf = new Map(); // venue -> A/B/C (CCF rankings)
  const jcr = new Map(); // venue -> { jifQ, jciQ, aisQ, fiveYJifQ, ... }
  const impact = new Map(); // venue -> impact factor (numeric)
  const abs = new Map(); // venue -> 4*/4/3/2/1 (ABS 2024 AJG)

  // map -> (subtitle head -> value, or CONFLICT when two subtitled entries with that head disagree). Added as exact
  // keys at the end, and only where no list entry already has that name.
  const subtitleAliases = new Map();
  const CONFLICT = Symbol("conflict");
  // Name without its subtitle -> the full names seen with it, in any list. The bundled SJR, h5 and Norwegian indexes have
  // lost the colon, so they learn from the other lists where a subtitle begins.
  const subtitled = new Map();
  const noteAlias = (map, name, value) => {
    for (const syn of String(name || "").split("|")) {
      const head = subtitleHead(syn);
      if (!head) continue;
      const full = normalizeVenueName(syn);
      if (!subtitled.has(head)) subtitled.set(head, new Set());
      subtitled.get(head).add(full);
      if (!map) continue;
      if (!subtitleAliases.has(map)) subtitleAliases.set(map, new Map());
      const pending = subtitleAliases.get(map);
      const v = String(value || "").trim();
      pending.set(head, pending.has(head) && pending.get(head) !== v ? CONFLICT : v);
    }
  };

  const VALID_ABDC = /^A\*?$|^[BCD]$/i;
  const VALID_ABS = /^4\*?$|^[1234]$/i;
  const VALID_VHB = /^A\+?$|^[BCDE]$/i;
  const VALID_FNEGE = /^1\*?$|^[234]$/i;
  const VALID_QUARTILE = /^Q[1-4]$/i;
  const VALID_CORE = /^A\*?$|^[ABC]$/i;
  const VALID_CCF = /^[ABC]$/i;

  for (const line of parseLines(settings.qualityFt50List || "")) addSynonymsToSet(ft50, line);
  for (const line of parseLines(settings.qualityUtd24List || "")) addSynonymsToSet(utd24, line);
  for (const line of parseLines(settings.qualityAbdcRanks || "")) {
    const idx = line.lastIndexOf(",");
    if (idx <= 0 || idx >= line.length - 1) continue;
    const name = line.slice(0, idx).trim();
    const rank = line.slice(idx + 1).trim();
    if (!name || !rank || !VALID_ABDC.test(rank)) continue;
    addSynonymsToMap(abdc, name, rank);
    noteAlias(abdc, name, rank);
  }
  const extraVhb = extra?.vhbIndex;
  if (extraVhb && typeof extraVhb === "object") {
    const entries = extraVhb instanceof Map ? extraVhb.entries() : Object.entries(extraVhb);
    for (const [name, rank] of entries) {
      const n = normalizeVenueName(name);
      const r = normalizeVhbRank(rank);
      if (n && r && VALID_VHB.test(r)) vhb.set(n, r);
    }
  }

  for (const line of parseLines(settings.qualityVhbRanks || "")) {
    const idx = line.lastIndexOf(",");
    if (idx <= 0 || idx >= line.length - 1) continue;
    const name = line.slice(0, idx).trim();
    const rankRaw = line.slice(idx + 1).trim();
    const rank = normalizeVhbRank(rankRaw);
    if (!name || !rank || !VALID_VHB.test(rank)) continue;
    addSynonymsToMap(vhb, name, rank);
    noteAlias(vhb, name, rank);
  }

  for (const line of parseLines(settings.qualityFnegeRanks || "")) {
    const idx = line.lastIndexOf(",");
    if (idx <= 0 || idx >= line.length - 1) continue;
    const name = line.slice(0, idx).trim();
    const rank = line.slice(idx + 1).trim().replace(/\s+/g, "");
    if (!name || !rank || !VALID_FNEGE.test(rank)) continue;
    addSynonymsToMap(fnege, name, rank);
    noteAlias(fnege, name, rank);
  }

  // Large-scale quartiles can be supplied as a prebuilt index (already normalized keys).
  // We load these first, then apply user overrides from settings.qualityQuartiles below.
  // This keeps user-specified values authoritative.
  const extraQuartiles = extra?.quartilesIndex || null;
  if (extraQuartiles && typeof extraQuartiles === "object") {
    for (const [name, q] of Object.entries(extraQuartiles)) {
      const n = normalizeVenueName(name);
      const v = String(q || "").trim();
      if (n && v && VALID_QUARTILE.test(v)) quartiles.set(n, v);
    }
  }

  // MDPI journals are in SJR as "Applied Sciences (Switzerland)", while Scholar writes "Applied Sciences", which is
  // also the name of a different, smaller journal. Where the two quartiles differ the bare name is ambiguous: no
  // quartile, and no near match to either journal's other badges.
  const ambiguousTitles = new Set();
  for (const key of [...quartiles.keys()]) {
    if (!key.endsWith(" switzerland")) continue;
    const bare = key.slice(0, -" switzerland".length);
    if (quartiles.has(bare) && quartiles.get(bare) !== quartiles.get(key)) {
      quartiles.delete(bare);
      ambiguousTitles.add(bare);
    }
  }

  const extraJcr = extra?.jcrIndex || null;
  if (extraJcr && typeof extraJcr === "object") {
    for (const [name, obj] of Object.entries(extraJcr)) {
      const n = normalizeVenueName(name);
      if (!n) continue;
      if (!obj || typeof obj !== "object") continue;
      jcr.set(n, obj);
    }
  }

  const extraImpact = extra?.impactIndex || null;
  if (extraImpact && typeof extraImpact === "object") {
    const entries = extraImpact instanceof Map ? extraImpact.entries() : Object.entries(extraImpact);
    for (const [name, value] of entries) {
      const n = normalizeVenueName(name);
      // A plain number only: "<0.1", "1-2" and "2024: 5.2" say something else.
      const text = String(value ?? "").trim();
      const num = /^\d+(?:\.\d+)?$/.test(text) ? Number(text) : NaN;
      if (n && Number.isFinite(num) && num > 0) impact.set(n, num);
    }
  }

  const ownRows = parseLines(settings.qualityQuartiles || "");
  // The imported or bundled index as it stands before the reader's rows, so a correction can name the list's value.
  const listQuartiles = ownRows.length ? new Map(quartiles) : quartiles;
  for (const line of ownRows) {
    const idx = line.lastIndexOf(",");
    if (idx <= 0 || idx >= line.length - 1) continue;
    const name = line.slice(0, idx).trim();
    const q = line.slice(idx + 1).trim();
    if (!name || !q || !VALID_QUARTILE.test(q)) continue;
    addSynonymsToMap(quartiles, name, q);
    noteAlias(quartiles, name, q);
  }

  // key -> the entry's own title (before the first "|"). The CORE portal searches titles, not the other names a row
  // carries, so the "Check at the source" search asks for this one.
  const coreTitles = new Map();
  // Every row as the list prints it, those without a letter rank too: they still share an acronym with others.
  const conferenceRows = { core: [], ccf: [], ccfJournals: [] };
  const ccfJournals = new Map(); // the journals of the CCF list, by exact name
  // The setting holds the old CORE portal's list and then ICORE2026; the header line repeated in the middle tells them apart.
  let coreEdition = 0;
  for (const line of parseLines(settings.qualityCoreRanks || "")) {
    const idx = line.lastIndexOf(",");
    if (idx <= 0 || idx >= line.length - 1) continue;
    const name = line.slice(0, idx).trim();
    const rank = line.slice(idx + 1).trim();
    if (name === "Venue" && rank === "Rank") coreEdition += 1;
    else if (name && rank) conferenceRows.core.push([name, rank, coreEdition]);
    if (!name || !rank || !VALID_CORE.test(rank)) continue;
    addSynonymsToMap(core, name, rank);
    noteAlias(core, name, rank);
    const title = cleanListName(name.split("|")[0]);
    for (const syn of name.split("|")) {
      coreTitles.set(normalizeVenueName(syn), title);
      const head = subtitleHead(syn);
      if (head && !coreTitles.has(head)) coreTitles.set(head, title);
    }
  }

  // CCF ranks journals and conferences, some under one name (World Wide Web, Computer Supported Cooperative Work). The bundled
  // list puts them under "# Conferences" and "# Journals", journals last, so that a name both have ends at the journal.
  let underJournals = false;
  for (const raw of String(settings.qualityCcfRanks || "").split(/\r?\n/)) {
    const heading = raw.match(/^\s*#\s*(conferences|journals)\s*$/i);
    if (heading) underJournals = /^j/i.test(heading[1]);
    const line = raw.trim();
    if (!line || line.startsWith("#")) continue;
    const idx = line.lastIndexOf(",");
    if (idx <= 0 || idx >= line.length - 1) continue;
    const name = line.slice(0, idx).trim();
    const rank = line.slice(idx + 1).trim();
    if (name && rank && name !== "Venue") conferenceRows[underJournals ? "ccfJournals" : "ccf"].push([name, rank]);
    if (!name || !rank || !VALID_CCF.test(rank)) continue;
    addSynonymsToMap(ccf, name, rank);
    if (underJournals) addSynonymsToMap(ccfJournals, name, rank);
    noteAlias(ccf, name, rank);
  }

  // ERA 2023, Norwegian Register, ABS 2024: supplied via extra (loaded from src/data/ in content script)
  const era = extra?.eraSet instanceof Set ? extra.eraSet : new Set();
  const norwegian = extra?.norwegianMap instanceof Map ? extra.norwegianMap : new Map();
  const extraAbs = extra?.absIndex;
  if (extraAbs && typeof extraAbs === "object") {
    const entries = extraAbs instanceof Map ? extraAbs.entries() : Object.entries(extraAbs);
    for (const [name, rank] of entries) {
      const n = normalizeVenueName(name);
      const v = String(rank || "").trim();
      if (n && v && VALID_ABS.test(v)) {
        abs.set(n, v);
        noteAlias(abs, name, v);
      }
    }
  }

  // H5-index (Google Scholar 5-year h-index for venues) from extra.h5Index { normalizedName: number }
  const h5 = new Map();
  const extraH5 = extra?.h5Index;
  if (extraH5 && typeof extraH5 === "object") {
    for (const [name, num] of Object.entries(extraH5)) {
      const n = normalizeVenueName(name);
      const val = typeof num === "number" && num > 0 ? num : 0;
      if (n && val > 0) h5.set(n, val);
    }
  }

  for (const [map, pending] of subtitleAliases) {
    for (const [head, value] of pending) {
      if (value !== CONFLICT && !map.has(head)) map.set(head, value);
    }
  }

  // ERA is a set of titles; the same Map shape lets it share findBestMatchEntry's near-match rules.
  // Head -> its one full name; dropped where two full names share it, or where both are journals of their own in SJR.
  const subtitles = new Map(); // head -> its full names
  const subtitleHeads = new Map(); // full name -> head
  const pairNames = (head, full) => {
    if (full === head || subtitleHeads.has(full) || (quartiles.has(head) && quartiles.has(full))) return;
    subtitleHeads.set(full, head);
    if (!subtitles.has(head)) subtitles.set(head, []);
    subtitles.get(head).push(full);
  };
  // The register's own table was checked against ISSNs (scripts/build_norwegian_compact.mjs).
  for (const [full, head] of Object.entries(extra?.subtitleNames || {})) pairNames(head, full);
  for (const [head, fulls] of subtitled) if (fulls.size === 1) pairNames(head, [...fulls][0]);

  const eraMap = new Map();
  for (const entry of era) eraMap.set(entry, "listed");

  const quartileOverrides = new Map(); // venue -> the list's quartile, where a row of the reader's differs
  if (ownRows.length) {
    for (const [key, value] of listQuartiles) {
      const own = quartiles.get(key);
      if (own && own.toUpperCase() !== value.toUpperCase()) quartileOverrides.set(key, value.toUpperCase());
    }
  }
  return { ft50, utd24, abdc, vhb, fnege, quartiles, core, ccf, ccfJournals, jcr, impact, era, eraMap, norwegian, abs, h5, ambiguousTitles, coreTitles, conferenceRows, subtitles, subtitleHeads, listQuartiles, quartileOverrides, quartileListName: quartileListName(extra.quartilesMeta) };
}


// ── One journal, several spellings ──────────────────────────────────────────
// A name is another journal's as soon as it has another word in it ("Applied Physics Research" is not "Applied Physics"),
// so a complete name is looked up as it stands. What may differ is only what does not name anything: a subtitle, the
// journal's own acronym, "special issue", an edition mark. Only a name Scholar cut short is looked up by its beginning.

const NAME_STOPWORDS = new Set(["of", "the", "and", "in", "on", "for", "a", "an", "to"]);
/** True when `tail` spells the initials of `name`: "afa" after "annals of functional analysis". */
function isOwnAcronym(name, tail) {
  const letters = tail.replace(/ and /g, "").replace(/ /g, "");
  if (letters.length < 2 || letters.length > 12 || tail.split(" ").length > 4) return false;
  const words = name.split(" ");
  const all = words.map((w) => w[0]).join("");
  const main = words.filter((w) => !NAME_STOPWORDS.has(w)).map((w) => w[0]).join("");
  // "Proceedings of the" is not part of a key: PNAS is "national academy of sciences ...".
  if (letters.length >= 4 && letters[0] === "p" && main.startsWith(letters.slice(1))) return true;
  return letters === all || letters === main || (letters.length >= 4 && (all.endsWith(letters) || main.endsWith(letters)));
}
const PERIODICAL = /\b(?:journal|review|quarterly|magazine|forum|bulletin|publication|periodical|newsletter|organ|revista|revue|rivista|zeitschrift|archiv|casopis|tijdschrift)\b/;
const SUBTITLE_START = /^(?:an?|the|official|devoted|international|journal|quarterly|interdisciplinary|multidisciplinary|bulletin|magazine|revista|revue|rivista|zeitschrift|archiv|casopis|tijdschrift)\b/;
const EDITION_MARK = /^(?:print|online|print online|print edition|online edition)$/;
/** True when a list entry reads `name` plus `tail` and is still the journal called `name`. */
function sameJournalTail(name, tail) {
  return EDITION_MARK.test(tail) || tail.startsWith("including subseries ") || isOwnAcronym(name, tail) || (SUBTITLE_START.test(tail) && tail.includes(" ") && PERIODICAL.test(tail));
}

// A forward match (the entry starts with the venue) and a reverse match (the venue starts with the entry) both need the
// same first word, so a lookup only has to scan the entries that share the venue's first word instead of the whole list
// (20,000-30,000 names for SJR, ERA, Norwegian and the impact factors). Built once per map on first use; buckets keep the
// map's order, so ties resolve exactly as a full scan would. Values are read from the map, and a map whose size changed
// is indexed again.
const FIRST_WORD_INDEX = new WeakMap();
function firstWord(s) {
  const i = s.indexOf(" ");
  return i < 0 ? s : s.slice(0, i);
}
function keysSharingFirstWord(map, venue) {
  let index = FIRST_WORD_INDEX.get(map);
  if (!index || index.size !== map.size) {
    const buckets = new Map();
    for (const key of map.keys()) {
      const w = firstWord(key);
      const bucket = buckets.get(w);
      if (bucket) bucket.push(key);
      else buckets.set(w, [key]);
    }
    index = { size: map.size, buckets };
    FIRST_WORD_INDEX.set(map, index);
  }
  return index.buckets.get(firstWord(venue)) || [];
}

/** The keys under which a list may hold the venue whose key is `v`, most literal first. */
function namesOf(v, venue, qIndex) {
  const names = [v];
  const add = (n) => { if (n && !names.includes(n)) names.push(n); };
  add(venue ? legacyVenueKey(venue) : "");
  for (const n of [...names]) {
    qIndex?.subtitles?.get(n)?.forEach(add);
    add(qIndex?.subtitleHeads?.get(n));
  }
  if (CJK_SCRIPT.test(v) || qIndex?.quartiles?.has?.(v)) return names;
  const special = v.indexOf(" special issue");
  if (special > 0) add(v.slice(0, special));
  const words = v.split(" ");
  for (let n = 1; n <= 2 && words.length - n >= 2; n++) {
    const head = words.slice(0, -n).join(" ");
    if (isOwnAcronym(head, words.slice(-n).join(" "))) add(head);
  }
  return names;
}

/**
 * The [key, value] a list holds for a complete venue name, or null: one of its spellings exactly, else the one entry that
 * adds only a subtitle or the journal's acronym to it. `known` (the SJR titles) are journals of their own, so when the
 * venue is one of them, another of them never stands in for it. Entries that disagree give nothing.
 */
function findEntry(names, map, known = null) {
  if (!map?.size) return null;
  for (const n of names) if (map.has(n)) return [n, map.get(n), 1];
  const v = names[0];
  if (CJK_SCRIPT.test(v) || !v.includes(" ")) return null;
  const venueIsKnown = !!known?.has?.(v);
  let found = null;
  let count = 0;
  for (const key of keysSharingFirstWord(map, v)) {
    if (!key.startsWith(v + " ") || (venueIsKnown && known.has(key)) || !map.has(key)) continue;
    if (!sameJournalTail(v, key.slice(v.length + 1))) continue;
    const value = map.get(key);
    count += 1;
    if (found && JSON.stringify(found[1]) !== JSON.stringify(value)) return null;
    if (!found || key.length < found[0].length) found = [key, value];
  }
  return found && [found[0], found[1], count];
}

// Scholar marks a cut-off venue with "…" (or "...").
const ELLIPSIS = /…|\.\.\./;
function isTruncatedVenue(venue) {
  return ELLIPSIS.test(String(venue || ""));
}

/**
 * The full name behind one Scholar cut short at its end, or "". Every list is searched for names that begin with what is
 * left ("Information Systems …" could be Research, Journal or Frontiers), and only a single journal counts: agreeing
 * ranks would still name the wrong one. A name cut at its start or in the middle says too little.
 */
function completeCutName(venue, maps, heads = null) {
  const m = String(venue || "").match(/^([^…]*?)(\s*)(?:…|\.\.\.)\s*$/);
  if (!m || ELLIPSIS.test(m[1])) return "";
  const v = normalizeVenueName(m[1]);
  // One word is a whole title far more often than the start of a longer one.
  if (!v.includes(" ") || CJK_SCRIPT.test(v)) return "";
  const start = m[2] ? v + " " : v;
  let name = "";
  const hits = new Set();
  for (const map of maps) {
    if (!map?.size) continue;
    for (const key of keysSharingFirstWord(map, v)) if (key.length > v.length && key.startsWith(start)) hits.add(key);
  }
  // Subtitles of one journal ("MIS Quarterly: Management Information Systems", "... Systems Research Center").
  const journals = new Set([...hits].map((key) => heads?.get(key) || key));
  if (journals.size === 1) return [...journals][0];
  for (const key of [...hits].sort((a, b) => a.length - b.length)) {
    if (!name) name = key;
    else if (!key.startsWith(name + " ") || !sameJournalTail(name, key.slice(name.length + 1))) return "";
  }
  return name;
}
const listMaps = (q) => (q ? [q.quartiles, q.abdc, q.abs, q.vhb, q.fnege, q.ft50, q.utd24, q.impact, q.eraMap, q.norwegian, q.h5, q.core, q.ccf, q.jcr] : []);

/**
 * Badge for the user's own venue list, or null. `custom` is { name, map } where `map` is normalised venue to label. The
 * same rules as the built-in lists; `qIndex`, when given, tells which other journals a cut-off name could be. Kept out
 * of compileQualityIndex so editing the list never invalidates its cache.
 */
export function customBadgeForVenue(venue, custom, qIndex = null) {
  if (!custom || !custom.map || !custom.map.size) return null;
  const v = normalizeVenueName(venue);
  if (!v) return null;
  const full = isTruncatedVenue(venue) ? completeCutName(venue, [custom.map, ...listMaps(qIndex)], qIndex?.subtitleHeads) : v;
  if (!full) return null;
  const entry = findEntry(full === v ? namesOf(v, venue, qIndex) : namesOf(full, "", qIndex), custom.map, qIndex?.quartiles);
  if (!entry) return null;
  const metadata = { system: `Your list: ${custom.name || "My list"}`, listName: custom.name || "My list",
    venueShown: String(venue || "").replace(/\s+/g, " ").trim(), venueMatched: entry[0] };
  if (entry[0] !== v) Object.assign(metadata, { nearMatch: entry[0], nearMatchCount: entry[2] || 1, venueRead: v });
  return { kind: "custom", text: String(entry[1]), metadata };
}

// Conference entries of a list, indexed on first use (see conference-match.js). A list without its own rows (h5, the
// Norwegian register) gives those of its names that read like a conference.
const CONFERENCE_INDEX = new WeakMap();
const SHARED_ACRONYMS = new WeakMap();
function acronymsShared(qIndex) {
  let hit = SHARED_ACRONYMS.get(qIndex);
  if (!hit) {
    hit = sharedAcronyms(conferenceIndex(qIndex.core, qIndex.conferenceRows?.core), conferenceIndex(qIndex.ccf, qIndex.conferenceRows?.ccf), qIndex.conferenceRows?.ccfJournals);
    SHARED_ACRONYMS.set(qIndex, hit);
  }
  return hit;
}
function conferenceIndex(map, rows, acronyms) {
  if (!map) return null;
  let hit = CONFERENCE_INDEX.get(map);
  if (!hit || hit.size !== map.size) {
    const index = buildConferenceIndex(rows?.length ? rows : [...map].filter(([k]) => looksLikeConference(k)), { knownAcronyms: acronyms });
    hit = { size: map.size, index };
    CONFERENCE_INDEX.set(map, hit);
  }
  return hit.index;
}

// Pre-print server identifiers; display label used for badge. Checked against raw venue string (case-insensitive).
const PREPRINT_PATTERNS = [
  { pattern: /ssrn\.com|paper\.ssrn|\.ssrn\b|\bssrn\b/i, label: "SSRN" },
  { pattern: /arxiv\.org|\barxiv\b/i, label: "arXiv" },
  { pattern: /biorxiv\.org|\bbiorxiv\b/i, label: "bioRxiv" },
  { pattern: /medrxiv\.org|\bmedrxiv\b/i, label: "medRxiv" },
  { pattern: /research\s*square|researchsquare\.com/i, label: "Research Square" },
  { pattern: /socarxiv\.org|\bsocarxiv\b/i, label: "SocArXiv" },
  { pattern: /psyarxiv\.org|\bpsyarxiv\b/i, label: "PsyArXiv" },
  { pattern: /chemrxiv\.org|\bchemrxiv\b/i, label: "ChemRxiv" },
  { pattern: /edarxiv\.org|\bedarxiv\b/i, label: "EdArXiv" },
  { pattern: /osf\.io\/preprints|osf\s*preprints/i, label: "OSF Preprints" },
  { pattern: /preprints\.org|\bpreprints\.org\b/i, label: "Preprints.org" },
  { pattern: /zenodo\.org/i, label: "Zenodo" },
];

function getPreprintBadge(venue) {
  const s = String(venue || "").toLowerCase();
  for (const { pattern, label } of PREPRINT_PATTERNS) {
    if (pattern.test(s)) return { kind: "preprint", text: label, metadata: { source: label, system: "Pre-print server" } };
  }
  return null;
}

/** True if venue is a preprint server (arXiv, SSRN, etc.). Used for version grouping. */
export function isPreprintVenue(venue) {
  const s = String(venue || "").toLowerCase();
  return PREPRINT_PATTERNS.some(({ pattern }) => pattern.test(s));
}

// The ACL, EMNLP, NAACL and EACL "Findings" volumes are a real, peer-reviewed, ACL
// Anthology-indexed companion track for papers that cleared review but didn't get a
// main-conference presentation slot -- not a preprint, but also not the main-track
// bar the CORE/CCF rank on that conference's name describes. No ranking body scores
// Findings itself, so this is informational only, not a rank claim (same spirit as
// the preprint badge above).
const FINDINGS_LEAD = /^\s*findings of (?:the )?/i;
const FINDINGS_ABBR = /^(?:acl|emnlp|naacl|eacl)\b/i;
// Google Scholar truncates long venue strings to a fixed length with "…", and it
// cuts wherever that budget runs out -- for one paper "Conference on Empirical
// Methods in Natural Language Processing" survives intact, for another ("Findings
// of...", which eats extra characters on "Findings of the ") it's chopped down to
// "Natural Language …" before "Processing" ever appears. So the spelled-out names
// are matched by prefix, the same tolerance findBestMatch uses elsewhere in this
// file, instead of requiring the full phrase.
const FINDINGS_FULL_NAMES = [
  "association for computational linguistics",
  "conference on empirical methods in natural language processing",
  "north american chapter of the association for computational linguistics",
  "european chapter of the association for computational linguistics"
];

function getFindingsBadge(venue) {
  const s = String(venue || "");
  const m = s.match(FINDINGS_LEAD);
  if (!m) return null;
  const rest = normalizeVenueName(s.slice(m[0].length));
  if (!rest) return null;
  const isKnown = FINDINGS_ABBR.test(rest)
    || FINDINGS_FULL_NAMES.some((full) => full.startsWith(rest) || rest.startsWith(full + " ") || rest === full);
  if (!isKnown) return null;
  return { kind: "findings", text: "ACL Findings", metadata: {
    system: "ACL Anthology Findings volume: peer-reviewed and archival, but a companion track, not the main conference program."
  } };
}

/**
 * "ACM Transactions on Graphics (TOG)": the name without its own abbreviation, or "". The bracket must be capitals whose
 * letters run through the name in order from the start of a word; "(Basel)", "(London)" or "(II)" tell journals apart.
 */
export function withoutOwnAbbreviation(venue) {
  const m = String(venue || "").slice(0, MAX_VENUE).match(/^(.*[^(\s])\s*\(([A-Z][A-Za-z&/-]{1,11})\)\s*$/);
  if (!m || (m[2].match(/[A-Z]/g) || []).length < 2 || /^[IVX]+$/.test(m[2])) return "";
  const words = m[1].toLowerCase().split(/[^a-z0-9]+/).filter(Boolean);
  const letters = m[2].toLowerCase().replace(/[^a-z]/g, "");
  const runsFrom = (text) => { let i = 0; for (const c of text) if (c === letters[i]) i++; return i === letters.length; };
  return words.some((w, i) => w[0] === letters[0] && runsFrom(words.slice(i).join(""))) ? m[1] : "";
}

export function qualityBadgesForVenue(venue, qIndex) {
  venue = String(venue || "").replace(/\s+/g, " ");
  const bare = withoutOwnAbbreviation(venue);
  if (bare && !looksLikeConference(bare)) {
    const [whole, short] = [normalizeVenueName(venue), normalizeVenueName(bare)];
    const maps = listMaps(qIndex);
    const lists = (name) => maps.filter((m) => m?.has?.(name)).length;
    if (lists(short) > lists(whole)) venue = bare; // a list or two may have the name with its abbreviation
  }
  const v = venue.length > MAX_VENUE ? "" : normalizeVenueName(venue);
  if (!v) return [];

  const badges = [];
  let impactBadge = null;
  // Badge kind -> the list entry a badge came from when its name is not the venue's own, shown on hover.
  const nearMatch = {};
  const truncated = isTruncatedVenue(venue);
  const isConferenceName = looksLikeConference(venue);
  // The journal this is. For a cut-off name, the only journal in any list that it can be the start of, or "".
  // A cut conference name gives nothing: "... Computer Vision and Pattern …" can go on with "Recognition Workshops", and
  // many of the papers under such a name are workshop papers.
  let full = !truncated ? v : completeCutName(venue, listMaps(qIndex), qIndex.subtitleHeads);
  if (truncated && looksLikeConference(full) && !qIndex.quartiles?.has?.(full)) full = "";
  const names = !full ? [] : namesOf(full, truncated ? "" : venue, qIndex);
  const venueIsKnownTitle = !truncated && names.some((n) => qIndex.quartiles?.has?.(n));
  // MDPI's "Applied Sciences" and the smaller journal of that name: only a list that has exactly this name.
  const ambiguous = !!qIndex.ambiguousTitles?.has?.(v);
  const find = (kind, map) => {
    if (!full || !map) return null;
    const entry = ambiguous ? (map.has(v) ? [v, map.get(v), 1] : null) : findEntry(names, map, qIndex.quartiles);
    if (!entry) return null;
    if (entry[0] !== v) nearMatch[kind] = { key: entry[0], count: entry[2] || 1, vetted: !truncated };
    return entry[1];
  };
  const findConference = (kind, map, rows, acronyms) => {
    if (!map || truncated) return null;
    const index = conferenceIndex(map, rows, acronyms);
    const entry = matchConference(venue, index, acronymsShared(qIndex)) || (rows && !venueIsKnownTitle ? matchAcronym(venue, index, acronymsShared(qIndex)) : null);
    if (!entry) return null;
    const key = normalizeVenueName(entry.title);
    if (key !== v) nearMatch[kind] = { key, count: 1, vetted: !entry.assumed };
    return { rank: entry.rank, title: entry.title };
  };

  // Pre-print badge first so it's clearly visible
  const preprint = getPreprintBadge(venue);
  if (preprint) badges.push(preprint);

  const findings = getFindingsBadge(venue);
  if (findings) badges.push(findings);

  const abdc = find("abdc", qIndex.abdc);
  const VALID_ABDC = /^A\*?$|^[BCD]$/i;
  if (abdc && VALID_ABDC.test(String(abdc).trim())) {
    const r = String(abdc).trim().toUpperCase();
    badges.push({ kind: "abdc", text: `ABDC ${r}`, metadata: { rank: r, system: listWithEdition("abdc") } });
  }

  const vhb = find("vhb", qIndex.vhb);
  const VALID_VHB = /^A\+?$|^[BCDE]$/i;
  if (vhb && VALID_VHB.test(String(vhb).trim())) {
    const r = String(vhb).trim().toUpperCase().replace("*", "+");
    badges.push({ kind: "vhb", text: `VHB ${r}`, metadata: { rank: r, system: listWithEdition("vhb") } });
  }

  const fnege = find("fnege", qIndex.fnege);
  const VALID_FNEGE = /^1\*?$|^[234]$/i;
  if (fnege && VALID_FNEGE.test(String(fnege).trim())) {
    const r = String(fnege).trim().replace(/\s+/g, "");
    badges.push({ kind: "fnege", text: `FNEGE ${r}`, metadata: { rank: r, system: "FNEGE 2025 (via Harzing JQL 72)" } });
  }

  const abs = find("abs", qIndex.abs);
  const VALID_ABS = /^4\*?$|^[1234]$/i;
  if (abs && VALID_ABS.test(String(abs).trim())) {
    const r = String(abs).trim();
    badges.push({ kind: "abs", text: `ABS ${r}`, metadata: { rank: r, system: listWithEdition("abs") } });
  }

  const VALID_QUARTILE = /^Q[1-4]$/i;
  const jcr = truncated ? null : find("jcr", qIndex.jcr);
  if (jcr) {
    if (jcr.jifQ && VALID_QUARTILE.test(String(jcr.jifQ))) badges.push({ kind: "jcr", text: `JIF ${String(jcr.jifQ).toUpperCase()}`, metadata: { quartile: jcr.jifQ, system: "JCR Journal Impact Factor", jif: jcr.jif, jcrData: jcr } });
    if (jcr.jciQ && VALID_QUARTILE.test(String(jcr.jciQ))) badges.push({ kind: "jcr", text: `JCI ${String(jcr.jciQ).toUpperCase()}`, metadata: { quartile: jcr.jciQ, system: "JCR Journal Citation Indicator", jci: jcr.jci, jcrData: jcr } });
    if (jcr.aisQ && VALID_QUARTILE.test(String(jcr.aisQ))) badges.push({ kind: "jcr", text: `AIS ${String(jcr.aisQ).toUpperCase()}`, metadata: { quartile: jcr.aisQ, system: "JCR Article Influence Score", ais: jcr.ais, jcrData: jcr } });
    if (jcr.fiveYJifQ && VALID_QUARTILE.test(String(jcr.fiveYJifQ)))
      badges.push({ kind: "jcr", text: `5Y ${String(jcr.fiveYJifQ).toUpperCase()}`, metadata: { quartile: jcr.fiveYJifQ, system: "JCR 5-Year Impact Factor", fiveYJif: jcr.fiveYJif, jcrData: jcr } });
  }

  const impact = find("if", qIndex.impact);
  // A plain number only: "1-2" and "2024: 5.1" are not one.
  const impactNum = typeof impact === "number" ? impact : /^\s*\d+(?:\.\d+)?\s*$/.test(String(impact || "")) ? Number(impact) : NaN;
  if (Number.isFinite(impactNum) && impactNum > 0) {
    const display = impactNum < 0.05 ? "<0.1" : impactNum.toFixed(1);
    impactBadge = { kind: "if", text: `IF ${display}`, metadata: { impact: impactNum, system: listWithEdition("if") } };
  }

  // CORE and CCF rank conferences: matched on the conference's own rules, never by the start of a name. A workshop, a
  // companion volume, a TREO or a doctoral consortium has a word more than the conference, and so is not it.
  // A journal in SJR shows neither.
  const isJournal = venueIsKnownTitle && !isConferenceName;
  const coreEntry = isJournal ? null : findConference("core", qIndex.core, qIndex.conferenceRows?.core);
  let ccfEntry = isJournal ? null : findConference("ccf", qIndex.ccf, qIndex.conferenceRows?.ccf);
  // CCF counts full papers only, not the short papers, demos and workshops of the same meeting.
  if (ccfEntry && /\bshort papers?\b/i.test(venue)) ccfEntry = null;
  // CCF also ranks close to 300 journals ("ACM Transactions on Information Systems"): those by their exact name, and never
  // by an abbreviation alone.
  const ccfJournal = !ccfEntry && (isJournal ? qIndex.ccf?.get?.(v) : !truncated && v.includes(" ") ? qIndex.ccfJournals?.get(v) : null);
  if (ccfJournal) ccfEntry = { rank: ccfJournal, title: v, journal: true };
  const core = coreEntry?.rank;
  const ccf = ccfEntry?.rank;
  const isConference = !isJournal && !!(coreEntry || (ccfEntry && !ccfEntry.journal));

  // SJR also has some proceedings, under exactly their own name.
  {
    const q = isConference && !venueIsKnownTitle ? null : find("quartile", qIndex.quartiles);
    if (q && VALID_QUARTILE.test(String(q))) badges.push({ kind: "quartile", text: String(q).toUpperCase(), metadata: { quartile: q, system: `${qIndex.quartileListName || listWithEdition("quartile")}, best quartile across the journal's subject categories` } });
  }

  const topList = (kind, set) => {
    if (!set?.size || !full) return false;
    const entry = names.find((n) => set.has(n));
    if (entry && entry !== v) nearMatch[kind] = { key: entry, count: 1, vetted: !truncated };
    return !!entry;
  };
  if (topList("ft50", qIndex.ft50)) badges.push({ kind: "ft50", text: "FT50", metadata: { system: "Financial Times 50 Top Research Journals" } });
  if (topList("utd24", qIndex.utd24)) badges.push({ kind: "utd24", text: "UTD24", metadata: { system: "UT Dallas Top 100 Business School Research Rankings" } });

  const VALID_CORE = /^A\*?$|^[ABC]$/i;
  const VALID_CCF = /^[ABC]$/i;
  if (core && VALID_CORE.test(String(core).trim())) badges.push({ kind: "core", text: `CORE ${String(core).trim().toUpperCase()}`, metadata: { rank: String(core).trim().toUpperCase(), system: "CORE Conference Rankings (ICORE2026; the older CORE portal rank where ICORE2026 has none)" } });
  if (ccf && VALID_CCF.test(String(ccf).trim())) badges.push({ kind: "ccf", text: `CCF ${String(ccf).trim().toUpperCase()}`, metadata: { rank: String(ccf).trim().toUpperCase(), system: "China Computer Federation Conference Rankings" } });

  // ERA's ~26,000 titles include many short generic ones ("Findings", "Analysis"); findBestMatchEntry's guards keep
  // "Findings of the Conference on Empirical Methods..." (ACL's Findings track) off the unrelated journal "Findings".
  if (find("era", qIndex.eraMap)) {
    badges.push({ kind: "era", text: "ERA 2023", metadata: { system: listWithEdition("era") } });
  }

  const conferenceAcronyms = isConferenceName ? conferenceIndex(qIndex.core, qIndex.conferenceRows?.core)?.byAcronym : null;
  const inList = (kind, map) => find(kind, map) ?? (isConferenceName ? findConference(kind, map, null, conferenceAcronyms)?.rank : null);
  const norLevel = inList("norwegian", qIndex.norwegian);
  if (norLevel === "1" || norLevel === "2") badges.push({ kind: "norwegian", text: `Level ${norLevel}`, metadata: { level: norLevel, system: "Norwegian Register for Scientific Journals" } });

  // The conference first: some of its names in this list carry another count (see the smaller number in conference-match.js).
  const h5Val = (isConferenceName ? findConference("h5", qIndex.h5, null, conferenceAcronyms)?.rank : null) || find("h5", qIndex.h5);
  if (typeof h5Val === "number" && h5Val > 0) {
    badges.push({ kind: "h5", text: `h5: ${h5Val}`, metadata: { h5: h5Val, system: `Google Scholar Metrics ${editionText("h5")}, 5-year h-index` } });
  }

  if (impactBadge) badges.push(impactBadge);
  const venueShown = String(venue || "").replace(/\s+/g, " ").trim();
  for (const b of badges) {
    // What Scholar showed and which list entry it matched, for the popover's "Scholar shows" / "Matched in the list".
    if (b.metadata && BADGE_SOURCE_BY_KIND[b.kind]) {
      b.metadata.venueShown = venueShown;
      b.metadata.venueMatched = nearMatch[b.kind]?.key || v;
      const listed = b.kind === "quartile" && qIndex.quartileOverrides?.get(b.metadata.venueMatched);
      if (listed) {
        // The value is the reader's: do not credit SCImago with it.
        Object.assign(b.metadata, { userCorrected: true, listQuartile: listed, system: `Your correction: ${b.text}. SCImago Journal Rank lists ${listed}` });
      }
      if (b.kind === "core") b.metadata.listTitle = coreEntry?.title || "";
    }
    if (nearMatch[b.kind] && b.metadata) {
      // Vetted: the whole name was read and is this entry's, under another spelling. Not vetted: Scholar cut the name.
      Object.assign(b.metadata, { nearMatch: nearMatch[b.kind].key, nearMatchCount: nearMatch[b.kind].count, venueRead: v, nearMatchVetted: nearMatch[b.kind].vetted });
    }
  }
  return badges;
}

// One row per bundled list: the Options table "Where the built-in badges come from" and the badge popover both read
// this, so the list name and edition a user sees in the two places cannot disagree. `edition` is the edition of the
// bundled file; the SJR year is read from the file's own meta where it is known (options table, imported files).
// The ONE table of editions and sources for every bundled list, keyed by the badge kind (the list id that
// BADGE_SOURCES enumerates). The badge popover, the Options "Where the built-in badges come from" table, the badge
// hover titles and the wrong-match report all read it. `edition: null` means the repo does not record one; the UI then
// says "Edition not recorded" instead of guessing a year. Facts come from the data files, src/data/quality_sources.json
// and the build scripts in scripts/. It lives in this module (not a new file) so no new web-accessible resource is needed.
export const LIST_EDITIONS = {
  quartile: { label: "SCImago Journal Rank", edition: "2024", source: "SCImago Journal Rank CSV export (scripts/build_scimago_quartiles.py)", sourceUrl: "https://www.scimagojr.com/journalrank.php" },
  abdc: { label: "ABDC Journal Quality List", edition: "2025", source: "ABDC Journal Quality List 2025 workbook (abdc.edu.au)", sourceUrl: "https://abdc.edu.au/abdc-journal-quality-list/" },
  abs: { label: "Chartered ABS Academic Journal Guide", edition: "2024", source: "Chartered ABS Academic Journal Guide 2024 (journalranking.org)", sourceUrl: "https://journalranking.org/" },
  vhb: { label: "VHB JOURQUAL", edition: "2024", source: "VHB JOURQUAL 2024, official VHB area-rating PDFs", sourceUrl: "https://www.vhbonline.org/en/services/vhb-rating-2024/rating-structure" },
  fnege: { label: "FNEGE journal ranking", edition: "2025, as given in the Harzing Journal Quality List, 72nd edition", source: "FNEGE 2025 column of the Harzing Journal Quality List, 72nd edition (JQL journal set only)", sourceUrl: "https://harzing.com/resources/journal-quality-list" },
  // FT50: the list as the FT changed it on 29 April 2026. UTD24 is the publisher's current list; its file carries no year.
  ft50: { label: "Financial Times 50 research journals", edition: "April 2026", source: "Financial Times 50 list (ft.com)", sourceUrl: "https://www.ft.com/content/3405a512-5cbb-11e1-8f1f-00144feabdc0" },
  utd24: { label: "UT Dallas 24 journals", edition: null, source: "UT Dallas Top 100 Business School Research Rankings journal list", sourceUrl: "https://jsom.utdallas.edu/the-utd-top-100-business-school-research-rankings/list-of-journals" },
  core: { label: "CORE conference ranking", edition: "ICORE2026, or the older CORE portal rank where ICORE2026 has none", source: "CORE portal conference rankings (ICORE2026 plus the older portal list)", sourceUrl: "https://portal.core.edu.au/conf-ranks/" },
  ccf: { label: "China Computer Federation (CCF) recommended venues", edition: "7th edition, March 2026", source: "CCF recommended journals and conferences, 7th edition: published March 31, 2026, corrected April 9, 2026 (scripts/build_ccf.py)" },
  era: { label: "Excellence in Research for Australia (ERA) journal list", edition: "2023", source: "ERA 2023 journal list workbook (scripts/convert_era_xlsx_to_txt.py)" },
  // The compacted Norwegian register file carries no year; scripts/build_norwegian_compact.mjs does not record one.
  // data.go.kr file 3049043, dated 25 August 2025 (scripts/build_kci.py).
  kci: { label: "KCI journal list (National Research Foundation of Korea)", edition: "25 August 2025", source: "National Research Foundation of Korea, KCI journal information (data.go.kr)", sourceUrl: "https://www.data.go.kr/data/3049043/fileData.do" },
  // The institute's core journal page, saved 26 December 2026 (scripts/build_tssci.py). Used with its permission.
  tssci: { label: "TSSCI and THCI core journals (NSTC, Taiwan)", edition: "2023 to 2025 review lists", source: "Research Institute for the Humanities and Social Sciences, National Science and Technology Council, Taiwan", sourceUrl: "https://www.hss.ntu.edu.tw/zh-tw/thcitssci/50" },
  norwegian: { label: "Norwegian Register for Scientific Journals", edition: null, source: "Norwegian Register for Scientific Journals CSV (scripts/build_norwegian_compact.mjs)", sourceUrl: "https://kanalregister.hkdir.no/" },
  h5: { label: "Google Scholar Metrics, 5-year h-index", edition: "2025", source: "Google Scholar Metrics pages (scripts/scrape_scholar_h5.py)" },
  if: { label: "Journal Impact Factor", edition: "2024", source: "JIF 2024 column of the bundled journal_impact_2024.csv.gz" },
};

export const EDITION_NOT_RECORDED = "Edition not recorded";

/** The edition text for a list id, or "Edition not recorded" when the table has none. */
export function editionText(kind) {
  const e = LIST_EDITIONS[kind]?.edition;
  return e ? String(e) : EDITION_NOT_RECORDED;
}

/** List name with its year where it has a simple one (listWithEdition("vhb")), else the name alone. */
export function listWithEdition(kind) {
  const t = LIST_EDITIONS[kind];
  if (!t) return "";
  return t.edition && /^\d{4}$/.test(t.edition) ? `${t.label} ${t.edition}` : t.label;
}

const BADGE_SOURCE_ROWS = [
  { kind: "quartile", badge: "Q1–Q4", name: "SCImago Journal Rank", list: "SCImago Journal Rank (SJR)", file: "src/data/scimago_2024_quartiles.json.gz", url: "https://www.scimagojr.com/journalrank.php" },
  { kind: "abdc", badge: "ABDC", name: listWithEdition("abdc"), list: "ABDC Journal Quality List", file: "src/data/abdc2025.csv", key: "abdc2025" },
  { kind: "abs", badge: "ABS", name: "Chartered ABS Academic Journal Guide 2024", list: "Chartered ABS Academic Journal Guide", file: "src/data/abs2024.csv", key: "abs2024" },
  { kind: "vhb", badge: "VHB", name: listWithEdition("vhb"), list: "VHB JOURQUAL (VHB Rating)", file: "src/data/vhb2024.csv", key: "vhb2024" },
  { kind: "fnege", badge: "FNEGE", name: "FNEGE 2025, from the Harzing Journal Quality List (72nd edition)", list: "FNEGE journal ranking", file: "src/data/fnege2025.csv", key: "fnege2025" },
  { kind: "ft50", badge: "FT50", name: "Financial Times 50 research journals", list: "Financial Times 50 research journals (FT50)", file: "src/data/ft50.txt", key: "ft50" },
  { kind: "utd24", badge: "UTD24", name: "UT Dallas 24 journals", list: "UT Dallas 24 journals (UTD24)", file: "src/data/utd24.txt", key: "utd24" },
  { kind: "core", badge: "CORE", name: "CORE/ICORE 2026 conference ranking", list: "CORE conference ranking", file: "src/data/core_icore2026.csv", key: "core_icore2026" },
  { kind: "ccf", badge: "CCF", name: "China Computer Federation recommended venues", list: "China Computer Federation (CCF) recommended venues", file: "src/data/ccf_ranks.csv" },
  { kind: "era", badge: "ERA 2023", name: "Excellence in Research for Australia 2023 journal list", list: "Excellence in Research for Australia (ERA) journal list", file: "src/data/era2023.txt.gz" },
  { kind: "kci", badge: "KCI", name: "KCI journal list", list: "KCI journal list (National Research Foundation of Korea)", file: "src/data/kci2025.txt.gz", key: "kci" },
  { kind: "tssci", badge: "TSSCI", name: "TSSCI and THCI core journals", list: "TSSCI and THCI core journals (NSTC, Taiwan)", file: "src/data/tssci2025.txt.gz", key: "tssci" },
  { kind: "norwegian", badge: "Level 1/2", name: "Norwegian Register for Scientific Journals", list: "Norwegian Register for Scientific Journals", file: "src/data/norwegian_compact.json.gz" },
  { kind: "h5", badge: "h5", name: "Google Scholar Metrics 5-year h-index", list: "Google Scholar Metrics, 5-year h-index", file: "src/data/venue_h5_index.json.gz" },
  { kind: "if", badge: "IF", name: "Journal Impact Factor 2024", list: "Journal Impact Factor", file: "src/data/journal_impact_2024.csv.gz" },
  { kind: "jcr", list: "Clarivate Journal Citation Reports (JCR), your imported file" },
  { kind: "custom", list: "Your list" },
];

export const BADGE_SOURCES = BADGE_SOURCE_ROWS.map((r) => {
  const t = LIST_EDITIONS[r.kind];
  if (!t) return r;
  // Names that carry a year are built from the table, so a new edition is changed in one place.
  const name = ["abdc", "abs", "vhb", "era", "if"].includes(r.kind) ? listWithEdition(r.kind) : r.name;
  return { ...r, name, edition: editionText(r.kind), source: t.source, sourceUrl: t.sourceUrl };
});
const BADGE_SOURCE_BY_KIND = Object.fromEntries(BADGE_SOURCES.map((s) => [s.kind, s]));

const QUARTILE_NOT_APPLICABLE = "Not applicable. This badge is a rank on the list, not a quartile.";

/**
 * The four facts a badge popover states: which list, which edition, the subject category behind a quartile, and the
 * venue Scholar showed against the list entry it matched. `meta` holds the stored file meta for imported indexes
 * ({ quartilesMeta, jcrMeta }), so an imported SJR or JCR file reports its own year. Returns null for badges that are
 * not from a ranking list (pre-print server, ACL Findings).
 */
export function explainBadge(badge, meta = {}) {
  const src = BADGE_SOURCE_BY_KIND[badge?.kind];
  if (!src) return null;
  const m = badge.metadata || {};
  let list = src.list;
  let edition = src.edition || EDITION_NOT_RECORDED;
  let category = QUARTILE_NOT_APPLICABLE;
  if (badge.kind === "quartile") {
    edition = quartileListYear(meta.quartilesMeta) || EDITION_NOT_RECORDED;
    category = "Not recorded. SJR ranks a journal in each of its subject categories; this badge is the best of those quartiles.";
  } else if (badge.kind === "jcr") {
    const jm = meta.jcrMeta;
    edition = jm?.year ? String(jm.year) : "Not recorded in your imported file";
    const cat = m.jcrData?.category;
    category = cat ? String(cat) : "Not recorded in your imported file";
  } else if (badge.kind === "kci") {
    category = "Not applicable. KCI says whether a journal is indexed (Excellent, Listed or Candidate), not how it ranks.";
  } else if (badge.kind === "tssci") {
    category = "Not recorded. Taiwan reviews each field every three years; core journals are the ones placed in Tier 1 or Tier 2.";
  } else if (badge.kind === "custom") {
    list = `Your list: ${m.listName || String(m.system || "").replace(/^Your list:\s*/, "") || "My list"}`;
    edition = "Your own list, imported in Options";
  }
  const shown = m.venueShown || m.venueRead || "";
  const matched = m.nearMatch || m.venueMatched || "";
  const same = normalizeVenueName(shown) === normalizeVenueName(matched);
  return {
    list,
    edition,
    source: src.source || "",
    category,
    venueShown: shown || "Not available",
    venueMatched: matched ? (same ? `${matched} (exact match)` : matched) : "Not available",
  };
}

export const BADGE_EXPLANATION_LABELS = [
  ["list", "List"],
  ["edition", "Edition"],
  ["source", "Source"],
  ["category", "Subject category"],
  ["venueShown", "Scholar shows"],
  ["venueMatched", "Matched in the list"],
];

/** The popover's source block as a <dl>, built with textContent only (venue strings come from the page). */
export function renderBadgeExplanation(doc, badge, meta = {}) {
  const info = explainBadge(badge, meta);
  if (!info || !doc?.createElement) return null;
  const dl = doc.createElement("dl");
  dl.className = "su-badge-source";
  for (const [field, label] of BADGE_EXPLANATION_LABELS) {
    const dt = doc.createElement("dt");
    dt.textContent = label;
    const dd = doc.createElement("dd");
    dd.textContent = info[field];
    dd.setAttribute("data-field", field);
    dl.appendChild(dt);
    dl.appendChild(dd);
  }
  return dl;
}

// "Wrong journal matched?" link in the badge popover: a prefilled new-issue page on the public repo. Only the venue strings, the
// list, its edition, the rank shown and the extension version go in; never the page URL, the query, a paper title,
// author names or anything that identifies the user. Each value is capped so the URL stays far below ~2000 characters.
export const WRONG_MATCH_ISSUE_BASE = "https://github.com/BenAmpel/ScholarUtilityBelt/issues/new";
// Caps are in URL-encoded characters (a non-ASCII letter takes 6 or more), so the whole URL stays under ~1500.
export const WRONG_MATCH_URL_MAX = 1800;

/** encodeURIComponent, plus the few characters it leaves alone (! ' ( ) *). */
function encodeAll(s) {
  return encodeURIComponent(s).replace(/[!'()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`);
}

/** Collapse whitespace and cut by code point until the encoded form fits `maxEncoded`. */
function capField(value, maxEncoded) {
  let chars = Array.from(String(value ?? "").replace(/\s+/g, " ").trim());
  if (!chars.length) return "Not available";
  if (encodeAll(chars.join("")).length <= maxEncoded) return chars.join("");
  while (chars.length && encodeAll(`${chars.join("")}…`).length > maxEncoded) chars = chars.slice(0, -1);
  return `${chars.join("")}…`;
}

/** Pure: the GitHub new-issue URL for reporting a badge that matched the wrong venue. */
export function buildWrongMatchIssueUrl({ scholarVenue, matchedVenue, listName, edition, rank, extensionVersion } = {}) {
  const title = `Wrong match: "${capField(scholarVenue, 120)}" on ${capField(listName, 120)}`;
  const body = [
    "A ranking badge seems to match the wrong venue.",
    "",
    `Scholar shows: ${capField(scholarVenue, 240)}`,
    `Matched in the list: ${capField(matchedVenue, 240)}`,
    `List: ${capField(listName, 120)}`,
    `Edition: ${capField(edition, 120)}`,
    `Rank shown: ${capField(rank, 60)}`,
    `Extension version: ${capField(extensionVersion, 30)}`,
    "",
    "What is the correct venue or rank (optional)?",
    "",
  ].join("\n");
  return `${WRONG_MATCH_ISSUE_BASE}?title=${encodeAll(title)}&body=${encodeAll(body)}`;
}

/** The popover's "Wrong journal matched?" link, built with DOM APIs only. Null for badges that are not from a ranking list. */
export function renderWrongMatchLink(doc, badge, meta = {}) {
  const info = explainBadge(badge, meta);
  if (!info || !doc?.createElement) return null;
  const m = badge.metadata || {};
  const href = buildWrongMatchIssueUrl({
    scholarVenue: m.venueShown || m.venueRead || "",
    matchedVenue: m.nearMatch || m.venueMatched || "",
    // A user's own list name stays out of a public issue.
    listName: badge.kind === "custom" ? "Your own list (name not sent)" : info.list,
    edition: info.edition,
    // A quartile the reader set stays here: the report carries the list's own.
    rank: (m.userCorrected ? m.listQuartile : badge.text || m.rank || m.quartile) || "",
    extensionVersion: meta.extensionVersion || "",
  });
  const wrap = doc.createElement("div");
  wrap.className = "su-badge-report";
  const a = doc.createElement("a");
  a.setAttribute("href", href);
  a.setAttribute("target", "_blank");
  a.setAttribute("rel", "noopener noreferrer");
  a.textContent = "Wrong journal matched? Report it on GitHub";
  wrap.appendChild(a);
  return wrap;
}

// "Rank looks different elsewhere": the second choice in the badge popover, for a right journal with a rank the reader
// saw differently somewhere else. It explains in place, with no issue and no request, and ends in one link to the
// list's own site that loads nothing until the reader activates it.

// Lists whose text box in Options (Quality Badges) the index is built from, so a newer copy can be pasted there.
const PASTE_BOXES = {
  ft50: "FT50 journals",
  utd24: "UTD24 journals",
  abdc: "ABDC journal ranks",
  vhb: "VHB JOURQUAL 2024 ranks",
  fnege: "FNEGE 2025 ranks",
  core: "CORE/ICORE conference ranks",
  ccf: "CCF conference ranks",
};
const ANNUAL_LISTS = new Set(["quartile", "if", "h5"]);

/** Pure: the sentences of the note for one badge. Empty for badges that are not from a ranking list. */
export function rankDiffersText(badge) {
  const kind = badge?.kind;
  if (!BADGE_SOURCE_BY_KIND[kind]) return [];
  if (kind === "custom") {
    return [
      "This badge is the label from your own list.",
      "To change it, load a new file in Options, under Your own journal list.",
    ];
  }
  if (kind === "jcr") {
    return [
      "This badge comes from the JCR file you imported. JCR is published every year, so a newer or older file can differ.",
      "If you have a newer JCR export, use Import JCR CSVs in Options, under Quality Badges.",
    ];
  }
  const out = [];
  if (!LIST_EDITIONS[kind]?.edition) {
    out.push("The edition of the list behind this badge is not recorded. Lists are revised, so another copy can differ.");
  } else {
    const list = ANNUAL_LISTS.has(kind) ? "a yearly list" : "a list that is revised from time to time";
    // The note is shown where there is an Edition row and where there is none (the "+N" panel): point at neither.
    out.push(`This badge comes from one edition of ${list}. A newer or older edition can differ.`);
  }
  if (kind === "quartile") {
    out.push("SJR ranks a journal in each subject category. The badge shows the best of those quartiles.");
    out.push("If you have a newer SJR export, use Import SJR Export in Options, under Quality Badges.");
  } else if (Object.hasOwn(PASTE_BOXES, kind)) {
    out.push(`To use a newer copy, replace the text in the ${PASTE_BOXES[kind]} box in Options, under Quality Badges, then save.`);
  } else {
    out.push("Options cannot load a newer copy of this list, so the badge follows the bundled edition. Your own journal list in Options can add your label beside it.");
    if (kind === "kci") out.push("KCI says whether a journal is indexed, not how it ranks.");
    if (kind === "if") out.push("Importing JCR CSVs adds separate JCR badges. It does not change this one.");
  }
  return out;
}

// Who runs the page behind each list's sourceUrl, as the link names it.
const SOURCE_SITE_NAMES = {
  quartile: "SCImago",
  abdc: "ABDC",
  abs: "journalranking.org",
  vhb: "VHB",
  fnege: "Harzing",
  ft50: "Financial Times",
  utd24: "UT Dallas",
  kci: "data.go.kr",
  tssci: "NSTC, Taiwan",
  core: "CORE",
  norwegian: "Norwegian Register",
};

// Lists whose site has a search address that was checked to show the venue. The others get the list's page.
// CORE wants every word to appear, in any order, so punctuation and "and" are left out: its titles write "and" or "&".
const SOURCE_SEARCHES = {
  core: (venue) => {
    const words = venue.toLowerCase().replace(/[^\p{L}\p{M}\p{N}]+/gu, " ").replace(/\band\b/g, " ").replace(/\s+/g, " ").trim();
    return words && `https://portal.core.edu.au/conf-ranks/?search=${encodeURIComponent(words)}&by=all&source=all`;
  },
};

/**
 * Pure: the "Check at the source" link for one badge, or null where there is no page to name (no sourceUrl, the
 * reader's own list, an imported JCR file). `search` says whether it searches for the venue or opens the list's page.
 * Only the venue goes into the address: the title of the list entry the badge matched, else the venue Scholar showed.
 */
export function sourceCheckLink(badge) {
  const kind = badge?.kind;
  const page = LIST_EDITIONS[kind]?.sourceUrl;
  const site = SOURCE_SITE_NAMES[kind];
  if (!site || !/^https:\/\//.test(page || "")) return null;
  const m = badge.metadata || {};
  const venue = String(m.listTitle || m.nearMatch || m.venueMatched || m.venueShown || m.venueRead || "").trim();
  const searchUrl = venue ? SOURCE_SEARCHES[kind]?.(venue) : "";
  return searchUrl
    ? { href: searchUrl, search: true, text: `Check at the source: search ${site} for this venue` }
    : { href: page, search: false, text: `Check at the source: open the ${site} list page` };
}

let rankNoteSeq = 0;

// A click inside the popover must not reach Scholar's row behind it.
function onClick(button, action) {
  button.addEventListener("click", (e) => {
    e.preventDefault();
    e.stopPropagation();
    // Safari and Firefox on a Mac do not focus a clicked button; Escape and focusout need the focus in here.
    button.focus?.();
    action();
  });
}

/**
 * "Set your own quartile" inside the note: Q1 to Q4 for this journal, and one button back to the list's value.
 * `correction` is quartileCorrection()'s answer plus `meta` (of the SJR list, for its year) and
 * `onChoose(quartile or null)`, which saves it and may return a promise.
 */
function renderQuartileFix(doc, { key, current, listQuartile, corrected, meta, onChoose }) {
  const list = `SJR ${quartileListYear(meta) || "(year not recorded)"}`;
  const make = (tag, className, textContent) => {
    const node = doc.createElement(tag);
    node.className = className;
    if (textContent) node.textContent = textContent;
    return node;
  };
  const wrap = make("div", "su-quartile-fix");
  const status = make("p", "su-quartile-fix-status", corrected
    ? `Your correction: ${current}. ${list} lists ${listQuartile}. Saved in this browser only.`
    : `If ${current} looks wrong, set your own quartile for this journal. It is saved in this browser only.`);
  status.id = `su-quartile-fix-${++rankNoteSeq}`;
  const failed = make("p", "su-quartile-fix-error", "Could not save. Reload the page and try again.");
  failed.setAttribute("role", "alert");
  failed.hidden = true;
  const choose = async (quartile) => {
    failed.hidden = true;
    try {
      await onChoose(quartile);
    } catch {
      failed.hidden = false;
    }
  };
  const button = (textContent, label, action) => {
    const b = make("button", "", textContent);
    b.setAttribute("type", "button");
    b.setAttribute("aria-label", label);
    b.setAttribute("aria-describedby", status.id);
    onClick(b, action);
    return b;
  };
  const group = make("div", "su-quartile-fix-choices");
  group.setAttribute("role", "group");
  group.setAttribute("aria-label", `Your quartile for ${key}`);
  group.appendChild(make("span", "su-quartile-fix-label", "Your quartile:"));
  for (const quartile of ["Q1", "Q2", "Q3", "Q4"]) {
    // Choosing the list's own value is the same as undoing.
    const b = button(quartile, `${quartile} for ${key}`, () => {
      if (quartile !== current) choose(quartile === listQuartile ? null : quartile);
    });
    b.setAttribute("data-q", quartile);
    b.setAttribute("aria-pressed", quartile === current ? "true" : "false");
    group.appendChild(b);
  }
  wrap.appendChild(status);
  wrap.appendChild(group);
  if (corrected) {
    const undo = button(`Undo: use SJR's ${listQuartile}`, `Undo: use SJR's ${listQuartile} for ${key}`, () => choose(null));
    undo.className = "su-quartile-fix-undo";
    wrap.appendChild(undo);
  }
  wrap.appendChild(failed);
  return wrap;
}

/**
 * The "Rank looks different elsewhere" button and the note it shows, built with DOM APIs only. `onOpenOptions` adds an
 * "Open Options" button to the note; `onToggle` runs after the note is shown or hidden, so the caller can place the
 * popover again. Null for badges that are not from a ranking list.
 */
export function renderRankDiffers(doc, badge, { onOpenOptions, onToggle, correction } = {}) {
  const sentences = rankDiffersText(badge);
  if (!sentences.length || !doc?.createElement) return null;
  const wrap = doc.createElement("div");
  wrap.className = "su-badge-differs";
  const toggle = doc.createElement("button");
  toggle.setAttribute("type", "button");
  toggle.className = "su-badge-differs-toggle";
  toggle.textContent = "Rank looks different elsewhere";
  const note = doc.createElement("div");
  note.className = "su-badge-differs-note";
  note.id = `su-rank-note-${++rankNoteSeq}`;
  note.hidden = true;
  toggle.setAttribute("aria-expanded", "false");
  toggle.setAttribute("aria-controls", note.id);
  for (const sentence of sentences) {
    const p = doc.createElement("p");
    p.textContent = sentence;
    note.appendChild(p);
  }
  const check = sourceCheckLink(badge);
  if (check) {
    const a = doc.createElement("a");
    a.className = "su-badge-differs-source";
    a.setAttribute("href", check.href);
    a.setAttribute("target", "_blank");
    a.setAttribute("rel", "noopener noreferrer");
    a.textContent = check.text;
    // Kept from Scholar's row behind the popover; the link still opens.
    a.addEventListener("click", (e) => e.stopPropagation());
    note.appendChild(a);
  }
  onClick(toggle, () => {
    note.hidden = !note.hidden;
    toggle.setAttribute("aria-expanded", note.hidden ? "false" : "true");
    onToggle?.();
  });
  // After the source link: check there first, then set your own.
  const fix = correction ? renderQuartileFix(doc, correction) : null;
  if (fix) note.appendChild(fix);
  if (onOpenOptions) {
    const open = doc.createElement("button");
    open.setAttribute("type", "button");
    open.className = "su-badge-differs-options";
    open.textContent = "Open Options";
    onClick(open, onOpenOptions);
    note.appendChild(open);
  }
  wrap.appendChild(toggle);
  wrap.appendChild(note);
  return wrap;
}

let rowChoicesSeq = 0;

/**
 * The two popover choices for one row of the "+N" panel, behind one quiet "Wrong or different?" toggle so that several
 * rows stay calm. `meta` is what renderWrongMatchLink gets from the badge popover. Each control's accessible name adds
 * the badge and list, because every row repeats the visible labels. `onToggle(shown, control)` runs after something is
 * shown or hidden, so the caller can place the panel again. Null for badges that are not from a ranking list.
 */
export function renderRowChoices(doc, badge, { meta = {}, onOpenOptions, onToggle, correction } = {}) {
  const info = explainBadge(badge, meta);
  if (!info || !doc?.createElement) return null;
  const name = (el) => el.setAttribute("aria-label", `${el.textContent}: ${badge.text}, ${info.list}`);
  const wrap = doc.createElement("div");
  wrap.className = "su-row-choices";
  const toggle = doc.createElement("button");
  toggle.setAttribute("type", "button");
  toggle.className = "su-row-choices-toggle";
  toggle.textContent = "Wrong or different?";
  const body = doc.createElement("div");
  body.className = "su-row-choices-body";
  body.id = `su-row-choices-${++rowChoicesSeq}`;
  body.hidden = true;
  name(toggle);
  toggle.setAttribute("aria-expanded", "false");
  toggle.setAttribute("aria-controls", body.id);
  toggle.addEventListener("click", (e) => {
    e.preventDefault();
    e.stopPropagation();
    toggle.focus?.();
    body.hidden = !body.hidden;
    toggle.setAttribute("aria-expanded", body.hidden ? "false" : "true");
    onToggle?.(body, toggle);
  });
  const report = renderWrongMatchLink(doc, badge, meta);
  name(report.children[0]);
  let differs = null;
  differs = renderRankDiffers(doc, badge, { onOpenOptions, correction, onToggle: () => onToggle?.(differs, differs.children[0]) });
  const [differsToggle, note] = differs.children;
  name(differsToggle);
  for (const control of note.children) {
    if (control.className === "su-badge-differs-source" || control.className === "su-badge-differs-options") name(control);
  }
  body.appendChild(report);
  body.appendChild(differs);
  wrap.appendChild(toggle);
  wrap.appendChild(body);
  return wrap;
}

let badgePopoverSeq = 0;

/**
 * Make a badge that owns a details popover usable from the keyboard. The badge becomes focusable, Enter or
 * Space opens the popover, Escape closes it and puts focus back on the badge, and moving focus out of the badge
 * (and its popover) closes it. open() and close() do the showing; hover stays wired by the caller. Returns
 * setOpen(bool), which the caller runs from every open and close path so aria-expanded stays true to the screen.
 */
export function makeBadgePopoverAccessible(badge, popover, { open, close }) {
  if (!popover.id) popover.id = `su-badge-popover-${++badgePopoverSeq}`;
  badge.setAttribute("tabindex", "0");
  badge.setAttribute("role", "button");
  badge.setAttribute("aria-expanded", "false");
  badge.setAttribute("aria-controls", popover.id);
  let expanded = false;
  const setOpen = (value) => {
    expanded = !!value;
    badge.setAttribute("aria-expanded", expanded ? "true" : "false");
  };
  badge.addEventListener("keydown", (e) => {
    if (e.key === "Escape") {
      if (!expanded) return;
      e.preventDefault();
      e.stopPropagation();
      close();
      badge.focus();
      return;
    }
    // Keys pressed on the links and buttons inside the popover keep their normal job.
    if (e.target !== badge) return;
    if (e.key === "Enter" || e.key === " ") {
      e.preventDefault();
      open();
    }
  });
  badge.addEventListener("focusout", (e) => {
    const next = e.relatedTarget;
    if (next && badge.contains(next)) return;
    if (expanded) close();
  });
  return setOpen;
}

/**
 * What the citation-spike badge should do with this paper's stored snapshot.
 *  seed   no usable snapshot: store today's count as the baseline
 *  keep   baseline is younger than the window: leave it, so it can age to a full window
 *  rebase window elapsed, growth under the threshold: store today's count as the new baseline
 *  badge  window elapsed and growth over the threshold: show the badge, then rebase
 * @param {{citations:number,date:string}|undefined} snap
 * @param {number} citations - current count
 * @param {Date} now
 * @param {{citationSpikeThresholdPct?:number, citationSpikeMonths?:number}} settings
 * @returns {{action:"seed"|"keep"|"rebase"|"badge", pct?:number, monthsAgo?:number}}
 */
/**
 * The baseline the spike badge compares against. The Emerging badge re-stamps the shared snapshot every
 * 30 days, so the spike badge keeps its own baseline in snap.spike. Entries saved before that existed fall
 * back to the oldest history point, then to the snapshot itself.
 */
export function spikeBaselineOf(snap) {
  if (!snap || typeof snap !== "object") return null;
  const ok = (e) => e && typeof e.citations === "number" && e.citations >= 1 && e.date && Number.isFinite(Date.parse(e.date));
  if (ok(snap.spike)) return snap.spike;
  const hist = Array.isArray(snap.history) ? snap.history.filter(ok) : [];
  if (hist.length) return hist.reduce((a, b) => (Date.parse(b.date) < Date.parse(a.date) ? b : a));
  return ok(snap) ? { citations: snap.citations, date: snap.date } : null;
}

export function citationSpikeDecision(snap, citations, now, settings = {}) {
  const thresholdPct = Math.max(0, Number(settings.citationSpikeThresholdPct) || 50);
  const months = Math.max(1, Math.min(24, Number(settings.citationSpikeMonths) || 6));
  const base = spikeBaselineOf(snap);
  if (!base) return { action: "seed" };
  const prevDate = new Date(base.date);
  const monthsAgo = (now.getFullYear() - prevDate.getFullYear()) * 12 + (now.getMonth() - prevDate.getMonth());
  if (monthsAgo < Math.max(1, months - 1)) return { action: "keep", monthsAgo, base };
  if (citations <= base.citations * (1 + thresholdPct / 100)) return { action: "rebase", monthsAgo, base };
  return { action: "badge", monthsAgo, base, pct: Math.round(((citations - base.citations) / base.citations) * 100) };
}
