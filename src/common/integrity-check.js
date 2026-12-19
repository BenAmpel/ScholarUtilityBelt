// Library integrity check: pure logic. No DOM, no chrome.* APIs, no network.
//
// The Library page's "Integrity check" runs every saved paper through three things:
//   1. the retraction filter bundled with the extension (a Bloom filter built from a Retraction Watch export),
//   2. Crossref update notices for papers that have a DOI (corrections, retractions, expressions of concern,
//      withdrawals), fetched one request at a time and kept for 30 days,
//   3. the bundled list of "tortured phrases" (the same list and the same substring match the result badge uses).
// This file decides what a Crossref record means, which papers need a request, how a report is built, how two
// reports differ and how a report is written out. The page (src/library/integrity-check.js) does the I/O.
//
// Wording rule: the report says what a list or a record contains ("found in"). It never says a paper is
// fraudulent, and a correction is not a retraction.

import { csvCell } from "./bibtex.js";
import { extractDois } from "./biblio-check.js";
import { capRecordCount } from "./storage.js";

export const REPORTS_KEY = "integrityReports";
export const CACHE_KEY = "integrityCrossrefCache";

export const CACHE_TTL_MS = 30 * 24 * 60 * 60 * 1000;
export const CACHE_KEEP_MS = 90 * 24 * 60 * 60 * 1000;
export const CACHE_MAX_ENTRIES = 6000;
export const RUN_CAP = 300;
// Crossref's polite pool asks for a mailto and modest request rates. One request at a time, never closer than this.
export const MIN_GAP_MS = 1100;
export const BACKOFF_BASE_MS = 20_000;
export const MAX_BACKOFF_RETRIES = 3;
export const MAX_CONSECUTIVE_ERRORS = 5;
export const MAX_REPORTS = 10;
export const MAX_ROWS_PER_REPORT = 3000;
export const TITLE_MAX = 200;

// The same placeholder address the other Crossref calls in this extension send (content.js, data-loader.js).
export const CROSSREF_MAILTO = "scholar-extension@local";

const DOI_SHAPE = /^10\.\d{4,9}\/\S+$/;

// ---------------------------------------------------------------------------
// DOIs and URLs
// ---------------------------------------------------------------------------

/** Lower-case DOI from a DOI, a doi.org URL or "doi:" text; "" when there is none. */
export function normalizeDoi(raw) {
  const found = extractDois(String(raw || ""));
  return found.length ? found[0] : "";
}

/** The DOI of a saved paper: its doi field, else a DOI in its url. */
export function paperDoi(paper) {
  return normalizeDoi(paper?.doi) || normalizeDoi(paper?.url);
}

/** Link to a DOI at doi.org. Brackets and parentheses are escaped so it survives Markdown. */
export function doiLink(doi) {
  const d = normalizeDoi(doi);
  if (!d) return "";
  return `https://doi.org/${encodeURI(d).replace(/\(/g, "%28").replace(/\)/g, "%29")}`;
}

export function crossrefWorkUrl(doi) {
  return `https://api.crossref.org/works/${encodeURIComponent(doi)}?mailto=${CROSSREF_MAILTO}`;
}

/**
 * Turn what the worker's fetchExternal answered into a lookup status. The worker reports a bad status
 * as the text "HTTP <status>".
 */
export function interpretFetchFailure(error) {
  const text = String(error || "");
  if (/\bHTTP 404\b/.test(text)) return { status: "not-found" };
  if (/\bHTTP (?:429|503)\b/.test(text)) return { status: "rate-limited" };
  return { status: "error", message: text || "no response" };
}

// ---------------------------------------------------------------------------
// Crossref update types
// ---------------------------------------------------------------------------

/** What a Crossref update type means for the reader. Types that are not one of these (addendum, new version) are ignored. */
const TYPE_KIND = {
  retraction: "retracted",
  partial_retraction: "retracted",
  withdrawal: "withdrawn",
  removal: "withdrawn",
  expression_of_concern: "concern",
  correction: "corrected",
  corrigendum: "corrected",
  erratum: "corrected"
};

export function classifyUpdateType(type) {
  const t = String(type || "").trim().toLowerCase().replace(/[\s-]+/g, "_");
  return TYPE_KIND[t] || null;
}

export const KIND_ORDER = ["retracted", "withdrawn", "concern", "corrected", "notice", "phrase"];

const KIND_LABEL = {
  retracted: "Retraction",
  withdrawn: "Withdrawal",
  concern: "Expression of concern",
  corrected: "Correction",
  notice: "Is a notice for another paper",
  phrase: "Possible paper-mill phrase"
};

export function kindLabel(kind) {
  return KIND_LABEL[kind] || String(kind || "");
}

function dateFromParts(parts) {
  const p = Array.isArray(parts?.["date-parts"]?.[0]) ? parts["date-parts"][0] : null;
  if (p && Number.isInteger(p[0]) && p[0] > 0) {
    const pad = (n) => String(n).padStart(2, "0");
    if (Number.isInteger(p[1]) && p[1] >= 1 && p[1] <= 12) {
      return Number.isInteger(p[2]) && p[2] >= 1 && p[2] <= 31 ? `${p[0]}-${pad(p[1])}-${pad(p[2])}` : `${p[0]}-${pad(p[1])}`;
    }
    return String(p[0]);
  }
  const ts = Number(parts?.timestamp);
  if (Number.isFinite(ts) && ts > 0) return new Date(ts).toISOString().slice(0, 10);
  return "";
}

function readUpdates(list) {
  const out = [];
  for (const u of Array.isArray(list) ? list : []) {
    const kind = classifyUpdateType(u?.type);
    if (!kind) continue;
    const doi = normalizeDoi(u?.DOI);
    if (!DOI_SHAPE.test(doi)) continue;
    out.push({
      kind,
      type: String(u.type).trim().toLowerCase().replace(/[\s-]+/g, "_"),
      doi,
      date: dateFromParts(u.updated),
      label: typeof u.label === "string" ? u.label.slice(0, 80) : "",
      source: typeof u.source === "string" ? u.source.slice(0, 40) : ""
    });
  }
  return out;
}

/**
 * Read a Crossref works record (the JSON body of api.crossref.org/works/<doi>).
 *   updated-by: notices that Crossref lists for THIS paper (this is what the report is after).
 *   update-to:  this record is itself a notice about another paper.
 * Returns the small cache entry: only what the report needs.
 */
export function parseCrossrefWork(body, now = Date.now()) {
  const msg = body && typeof body === "object" ? body.message : null;
  if (!msg || typeof msg !== "object") return { at: now, status: "error-shape", notices: [], noticeFor: [] };
  return {
    at: now,
    status: "ok",
    notices: readUpdates(msg["updated-by"]),
    noticeFor: readUpdates(msg["update-to"])
  };
}

// ---------------------------------------------------------------------------
// Cache freshness and selecting what to ask
// ---------------------------------------------------------------------------

/** True while a cached Crossref answer is less than `ttl` old. A time in the future (clock change) is not fresh. */
export function isFresh(entry, now = Date.now(), ttl = CACHE_TTL_MS) {
  const at = Number(entry?.at);
  if (!(at > 0) || (entry.status !== "ok" && entry.status !== "not-found")) return false;
  const age = now - at;
  return age >= 0 && age < ttl;
}

/**
 * Decide which DOIs need a request this run.
 * `papers` is the savedPapers map (or an array). A DOI used by several papers is asked once.
 * Never-asked DOIs go first, then the stalest. At most `cap` requests; the rest are `deferred` for the next run.
 */
export function selectPapersToCheck(papers, cache, now = Date.now(), opts = {}) {
  const { cap = RUN_CAP, ttl = CACHE_TTL_MS } = opts;
  const list = Array.isArray(papers) ? papers : Object.values(papers || {});
  const byDoi = new Map();
  let withoutDoi = 0;
  for (const p of list) {
    if (!p || typeof p !== "object") continue;
    const doi = paperDoi(p);
    if (!doi) { withoutDoi++; continue; }
    byDoi.set(doi, (byDoi.get(doi) || 0) + 1);
  }
  const fresh = [];
  const stale = [];
  const never = [];
  for (const doi of byDoi.keys()) {
    const entry = cache?.[doi];
    if (isFresh(entry, now, ttl)) fresh.push(doi);
    else if (entry && Number(entry.at) > 0) stale.push(doi);
    else never.push(doi);
  }
  stale.sort((a, b) => Number(cache[a].at) - Number(cache[b].at) || a.localeCompare(b));
  never.sort();
  const queue = never.concat(stale);
  const toFetch = queue.slice(0, Math.max(0, cap));
  return {
    papers: list.length,
    withoutDoi,
    withDoi: list.length - withoutDoi,
    uniqueDois: byDoi.size,
    fresh,
    toFetch,
    deferred: queue.slice(toFetch.length)
  };
}

/** Merge new answers into the cache, drop answers older than 90 days, keep at most `max` (newest first). */
export function mergeCache(cache, results, now = Date.now(), max = CACHE_MAX_ENTRIES) {
  const next = {};
  for (const [doi, e] of Object.entries(cache || {})) {
    if (e && Number(e.at) > 0 && now - Number(e.at) < CACHE_KEEP_MS) next[doi] = e;
  }
  const entries = results instanceof Map ? results.entries() : Object.entries(results || {});
  for (const [doi, e] of entries) next[doi] = e;
  return capRecordCount(next, max, (e) => Number(e?.at) || 0);
}

// ---------------------------------------------------------------------------
// Running the Crossref lookups
// ---------------------------------------------------------------------------

/**
 * Ask Crossref about `dois`, one at a time, never closer than `gapMs`. Everything outside the loop is injected,
 * so tests run it with a fake fetcher and a fake clock.
 *   fetchOne(doi) -> { status: "ok", body } | { status: "not-found" } | { status: "rate-limited" } | { status: "error", message }
 *   onResult(doi, entry) is called for each answer worth keeping, so the page can save as it goes.
 *   sleep(ms, shouldCancel) -> Promise (the page's sleep returns early when shouldCancel() turns true)
 * A 429 backs off 20 s, 40 s, 80 s and then stops the run; five errors in a row also stop it. Errors are not cached.
 * Returns { results: Map(doi -> cache entry), stopped: "" | "cancelled" | "rate-limited" | "errors", attempted, errors }.
 */
export async function runCrossrefBatch(dois, opts = {}) {
  const {
    fetchOne,
    sleep,
    now = () => Date.now(),
    shouldCancel = () => false,
    onProgress = () => {},
    onResult = () => {},
    onWait = () => {},
    gapMs = MIN_GAP_MS,
    backoffMs = BACKOFF_BASE_MS,
    maxRetries = MAX_BACKOFF_RETRIES,
    maxConsecutiveErrors = MAX_CONSECUTIVE_ERRORS
  } = opts;
  const results = new Map();
  let stopped = "";
  let attempted = 0;
  let errors = 0;
  let consecutive = 0;
  outer: for (let i = 0; i < dois.length; i++) {
    if (shouldCancel()) { stopped = "cancelled"; break; }
    const doi = dois[i];
    let r;
    for (let retry = 0; ; retry++) {
      r = await fetchOne(doi);
      attempted++;
      if (r.status !== "rate-limited") break;
      if (retry >= maxRetries) { stopped = "rate-limited"; break outer; }
      const wait = backoffMs * 2 ** retry;
      onWait(wait, "rate-limited");
      await sleep(wait, shouldCancel);
      if (shouldCancel()) { stopped = "cancelled"; break outer; }
    }
    if (r.status === "ok") {
      const entry = parseCrossrefWork(r.body, now());
      if (entry.status === "ok") { results.set(doi, entry); onResult(doi, entry); consecutive = 0; }
      else { errors++; consecutive++; }
    } else if (r.status === "not-found") {
      const entry = { at: now(), status: "not-found", notices: [], noticeFor: [] };
      results.set(doi, entry);
      onResult(doi, entry);
      consecutive = 0;
    } else {
      errors++;
      consecutive++;
    }
    await onProgress(i + 1, dois.length, doi);
    if (consecutive >= maxConsecutiveErrors) { stopped = "errors"; break; }
    if (i < dois.length - 1) await sleep(gapMs, shouldCancel);
  }
  return { results, stopped, attempted, errors };
}

// ---------------------------------------------------------------------------
// Building a report
// ---------------------------------------------------------------------------

/** Phrase from the bundled list found in a paper's title or abstract, or "". Same substring match as the result badge. */
export function findTorturedPhrase(paper, phrases) {
  if (!Array.isArray(phrases) || !phrases.length) return "";
  const text = `${paper?.title || ""} ${paper?.abstract || paper?.snippet || ""}`.toLowerCase();
  if (text.length <= 20) return "";
  return phrases.find((ph) => text.includes(ph)) || "";
}

function trimTitle(title) {
  const t = String(title || "").replace(/\s+/g, " ").trim();
  return t.length > TITLE_MAX ? `${t.slice(0, TITLE_MAX - 1)}…` : t || "(untitled)";
}

/**
 * Findings for one paper. Rows are grouped by kind: a bundled-list match and a Crossref notice of the same
 * kind become one row with two sources.
 * ctx: { isRetractedDoi(doi) | null, bundled: {built, source, count} | null, phrases | null }
 */
export function classifyPaper(paper, entry, ctx = {}) {
  const doi = paperDoi(paper);
  const byKind = new Map();
  const add = (kind, source) => {
    if (!byKind.has(kind)) byKind.set(kind, []);
    byKind.get(kind).push(source);
  };
  const crossrefLive = entry && entry.status === "ok";
  if (entry && entry.status === "ok") {
    for (const n of entry.notices || []) {
      add(n.kind, { type: "crossref", noticeDoi: n.doi, noticeDate: n.date, noticeType: n.type, label: n.label, via: n.source, checkedAt: entry.at });
    }
    for (const n of entry.noticeFor || []) {
      add("notice", { type: "crossref", noticeFor: n.doi, noticeDate: n.date, noticeType: n.type, label: n.label, via: n.source, checkedAt: entry.at });
    }
  }
  if (doi && typeof ctx.isRetractedDoi === "function" && ctx.isRetractedDoi(doi)) {
    const confirmed = crossrefLive && (entry.notices || []).some((n) => n.kind === "retracted" || n.kind === "withdrawn");
    add("retracted", {
      type: "bundled",
      built: ctx.bundled?.built || "",
      list: ctx.bundled?.source || "",
      // A Bloom filter can answer "yes" for a DOI that is not in the list. When Crossref was asked and lists no
      // retraction or withdrawal, say so rather than leave the match standing alone.
      unconfirmed: !!crossrefLive && !confirmed
    });
  }
  const phrase = findTorturedPhrase(paper, ctx.phrases);
  if (phrase) add("phrase", { type: "phrase", phrase });
  const rows = [];
  for (const kind of KIND_ORDER) {
    const sources = byKind.get(kind);
    if (sources) rows.push({ key: paper.key, title: trimTitle(paper.title), doi, kind, sources });
  }
  return rows;
}

/**
 * Build one report from the saved papers and what is known about them.
 * input: { papers, cache, isRetractedDoi, bundled, phrases, phrasesChecked, crossrefAsked, run, now }
 *   run: result of runCrossrefBatch (or null)
 */
export function buildReport(input) {
  const { papers, cache = {}, isRetractedDoi = null, bundled = null, phrases = null, crossrefAsked = true, run = null, now = Date.now() } = input;
  const list = Array.isArray(papers) ? papers : Object.values(papers || {});
  const ctx = { isRetractedDoi, bundled, phrases };
  const rows = [];
  const dois = new Set();
  const noEntry = new Set();
  const stale = new Set();
  const notFound = new Set();
  let withoutDoi = 0;
  for (const p of list) {
    if (!p || typeof p !== "object" || !p.key) continue;
    const doi = paperDoi(p);
    if (!doi) withoutDoi++;
    else {
      dois.add(doi);
      const e = cache[doi];
      if (!e || !(Number(e.at) > 0)) noEntry.add(doi);
      else if (!isFresh(e, now)) stale.add(doi);
      if (e && e.status === "not-found") notFound.add(doi);
    }
    rows.push(...classifyPaper(p, doi ? cache[doi] : null, ctx));
  }
  rows.sort((a, b) => KIND_ORDER.indexOf(a.kind) - KIND_ORDER.indexOf(b.kind) || a.title.localeCompare(b.title));
  const capped = rows.slice(0, MAX_ROWS_PER_REPORT);
  const flaggedKeys = new Set(rows.map((r) => r.key));
  const counts = {};
  for (const k of KIND_ORDER) counts[k] = rows.filter((r) => r.kind === k).length;
  return {
    version: 1,
    id: String(now),
    at: new Date(now).toISOString(),
    bundled: bundled ? { built: bundled.built || "", source: bundled.source || "", count: Number(bundled.count) || 0 } : null,
    phrasesChecked: !!phrases,
    crossrefAsked: !!crossrefAsked,
    papers: list.length,
    withDoi: list.length - withoutDoi,
    withoutDoi,
    uniqueDois: dois.size,
    crossrefNotAsked: noEntry.size,
    crossrefStale: stale.size,
    crossrefNotFound: notFound.size,
    fetchedThisRun: run ? run.results.size : 0,
    errorsThisRun: run ? run.errors : 0,
    stopped: run ? run.stopped : "",
    flaggedPapers: flaggedKeys.size,
    counts,
    truncated: rows.length > capped.length,
    rows: capped
  };
}

/** Newest first, at most `max` reports. A second report with the same id replaces the first. */
export function addReport(reports, report, max = MAX_REPORTS) {
  const rest = (Array.isArray(reports) ? reports : []).filter((r) => r && r.id !== report.id);
  return [report, ...rest].sort((a, b) => String(b.at).localeCompare(String(a.at))).slice(0, max);
}

// ---------------------------------------------------------------------------
// What changed since the previous report
// ---------------------------------------------------------------------------

const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

/** "12 Dec" (this year) or "12 Dec 2025" (another year), in the viewer's time zone. */
export function shortDate(iso, now = Date.now()) {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return "";
  const base = `${d.getDate()} ${MONTHS[d.getMonth()]}`;
  return d.getFullYear() === new Date(now).getFullYear() ? base : `${base} ${d.getFullYear()}`;
}

/** The report's date as YYYY-MM-DD in the viewer's time zone (matches the "12 Dec" wording elsewhere). */
export function reportDate(iso) {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return "";
  const pad = (n) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
}

/** A Crossref notice date ("2024-03-09", "2024-03" or "2024") as "9 Mar 2024". Read as written, with no time zone shift. */
export function noticeDateText(date) {
  const m = /^(\d{4})(?:-(\d{2})(?:-(\d{2}))?)?$/.exec(String(date || ""));
  if (!m) return String(date || "");
  const mon = m[2] ? MONTHS[Number(m[2]) - 1] : "";
  if (!mon) return m[1];
  return m[3] ? `${Number(m[3])} ${mon} ${m[1]}` : `${mon} ${m[1]}`;
}

function rowId(r) {
  return `${r.key}|${r.kind}`;
}

/**
 * Compare a report with the one before it. `currentKeys` (optional Set of saved-paper keys) separates a finding that
 * went away from a paper that was deleted from the library.
 */
export function diffReports(prev, cur, currentKeys = null) {
  if (!prev || !cur) return null;
  const before = new Map((prev.rows || []).map((r) => [rowId(r), r]));
  const after = new Map((cur.rows || []).map((r) => [rowId(r), r]));
  const added = [];
  const resolved = [];
  let removedFromLibrary = 0;
  let unchanged = 0;
  for (const [id, r] of after) {
    if (before.has(id)) unchanged++;
    else added.push(r);
  }
  for (const [id, r] of before) {
    if (after.has(id)) continue;
    if (currentKeys && !currentKeys.has(r.key)) removedFromLibrary++;
    else resolved.push(r);
  }
  const prevComplete = !(prev.crossrefNotAsked > 0 || prev.stopped || !prev.crossrefAsked);
  return { since: prev.at, added, resolved, removedFromLibrary, unchanged, previousComplete: prevComplete };
}

/** One or two plain sentences for the top of a report. */
export function describeDiff(diff, now = Date.now()) {
  if (!diff) return "This is the first saved report, so there is nothing to compare it with.";
  const when = shortDate(diff.since, now);
  const sameDay = when === shortDate(new Date(now).toISOString(), now);
  const parts = [sameDay ? `New since the earlier report today: ${diff.added.length}.` : `New since ${when}: ${diff.added.length}.`];
  if (diff.resolved.length) parts.push(`No longer listed: ${diff.resolved.length}.`);
  if (diff.removedFromLibrary) parts.push(`Left the library: ${diff.removedFromLibrary}.`);
  if (!diff.previousComplete) parts.push(`The earlier report did not cover every DOI, so some of the new items may already have been there.`);
  return parts.join(" ");
}

// ---------------------------------------------------------------------------
// Describing sources, and writing a report out
// ---------------------------------------------------------------------------

/** Plain text for one source. `now` only decides whether the year is shown. */
export function describeSource(src) {
  if (src.type === "bundled") {
    const edition = src.built ? `built ${src.built}` : "edition date unknown";
    const base = `Found in the bundled retraction list (${edition})`;
    return src.unconfirmed
      ? `${base}. Crossref lists no retraction for this DOI, so this match may be a false alarm; confirm it at Crossref or Retraction Watch`
      : `${base}. A match can be a false alarm; confirm it at Crossref or Retraction Watch`;
  }
  if (src.type === "phrase") return `Phrase "${src.phrase}" from the bundled list found in the title or abstract. This is a text signal, not a finding about the paper`;
  const bits = ["Found in Crossref"];
  const typeText = src.noticeType ? src.noticeType.replace(/_/g, " ") : "";
  if (src.noticeDoi) bits.push(`notice ${src.noticeDoi}${src.noticeDate ? `, ${noticeDateText(src.noticeDate)}` : ""}`);
  else if (src.noticeFor) bits.push(`this record is a ${typeText || "notice"} for ${src.noticeFor}${src.noticeDate ? `, ${noticeDateText(src.noticeDate)}` : ""}`);
  if (typeText && src.noticeDoi) bits.push(`type ${typeText}`);
  if (src.via) bits.push(`via ${src.via}`);
  return bits.join("; ");
}

/** Doi that a source's link should point at, or "". */
export function sourceLinkDoi(src) {
  return src.noticeDoi || src.noticeFor || "";
}

const CSV_HEADER = ["Paper", "DOI", "Found", "Source", "Notice DOI", "Notice date", "Notice link", "Detail", "Report date"];

function sourceName(src) {
  return src.type === "bundled" ? "Bundled retraction list" : src.type === "phrase" ? "Bundled phrase list" : "Crossref";
}

/** CSV: one line per source of each finding, CRLF, leading byte order mark (same as the other exports). */
export function reportToCsv(report, now = Date.now()) {
  const lines = [CSV_HEADER];
  for (const r of report.rows || []) {
    for (const s of r.sources) {
      const noticeDoi = sourceLinkDoi(s);
      lines.push([
        r.title,
        r.doi,
        kindLabel(r.kind),
        sourceName(s),
        noticeDoi,
        s.noticeDate || "",
        noticeDoi ? doiLink(noticeDoi) : "",
        describeSource(s, now),
        reportDate(report.at)
      ]);
    }
  }
  return "\uFEFF" + lines.map((l) => l.map(csvCell).join(",")).join("\r\n") + "\r\n";
}

function mdCell(text) {
  return String(text ?? "").replace(/\\/g, "\\\\").replace(/\|/g, "\\|").replace(/[\r\n]+/g, " ").trim();
}

/** Plain-text lines that sit above the table in the page, the CSV-adjacent Markdown and the summary. */
export function summaryLines(report) {
  const lines = [];
  lines.push(`${report.papers} saved paper${report.papers === 1 ? "" : "s"} checked: ${report.withDoi} with a DOI, ${report.withoutDoi} without.`);
  if (report.withoutDoi) lines.push(`Papers without a DOI were checked against the bundled data only (retraction list${report.phrasesChecked ? " and phrase list" : ""}); Crossref was not asked about them.`);
  if (report.bundled) {
    const b = report.bundled;
    lines.push(`Bundled retraction list: ${b.source || "Retraction Watch export"}${b.built ? `, built ${b.built}` : ""}${b.count ? `, ${b.count.toLocaleString("en-US")} DOIs` : ""}. Retractions recorded after that date are not in it.`);
  } else {
    lines.push("The bundled retraction list could not be loaded, so that check did not run.");
  }
  if (!report.phrasesChecked) lines.push("The phrase list was not used in this run.");
  if (!report.crossrefAsked) lines.push("Crossref was not asked in this run; Crossref notices shown come from earlier answers kept on this computer.");
  if (report.crossrefAsked || report.uniqueDois) {
    const bits = [];
    if (report.fetchedThisRun) bits.push(`${report.fetchedThisRun} DOI${report.fetchedThisRun === 1 ? "" : "s"} asked this run`);
    if (report.crossrefStale) bits.push(`${report.crossrefStale} answer${report.crossrefStale === 1 ? " is" : "s are"} older than 30 days`);
    if (report.crossrefNotAsked) bits.push(`${report.crossrefNotAsked} DOI${report.crossrefNotAsked === 1 ? " has" : "s have"} not been asked yet`);
    if (report.crossrefNotFound) bits.push(`${report.crossrefNotFound} not found at Crossref`);
    if (bits.length) lines.push(`Crossref: ${bits.join("; ")}.`);
  }
  if (report.crossrefNotAsked || report.crossrefStale) lines.push(`Each run asks Crossref about at most ${RUN_CAP} DOIs. Run the check again to continue.`);
  if (report.stopped === "cancelled") lines.push("The run was stopped before it finished.");
  if (report.stopped === "rate-limited") lines.push("Crossref asked for fewer requests, so the run stopped. Try again later.");
  if (report.stopped === "errors") lines.push("Several requests in a row failed, so the run stopped.");
  if (report.errorsThisRun) lines.push(`${report.errorsThisRun} request${report.errorsThisRun === 1 ? "" : "s"} failed and will be tried again next run.`);
  if (report.truncated) lines.push(`Only the first ${MAX_ROWS_PER_REPORT} findings are listed.`);
  lines.push("A match means the paper was found in a list or a Crossref record. It does not say why, and a correction is not a retraction. Check each notice before you act on it.");
  return lines;
}

/** Markdown version of a report. `diff` is optional (see diffReports). */
export function reportToMarkdown(report, diff = null, now = Date.now()) {
  const out = [];
  out.push(`# Library integrity check, ${reportDate(report.at)}`);
  out.push("");
  for (const l of summaryLines(report)) out.push(l, "");
  if (diff) out.push(describeDiff(diff, now), "");
  const counts = KIND_ORDER.filter((k) => report.counts?.[k]).map((k) => `${kindLabel(k)}: ${report.counts[k]}`);
  out.push(counts.length ? `Findings: ${counts.join("; ")}.` : "Nothing was found in the bundled data or in the Crossref answers kept for these papers.");
  out.push("");
  if (report.rows?.length) {
    out.push("| Paper | Found | Source | Notice |", "| --- | --- | --- | --- |");
    for (const r of report.rows) {
      const src = r.sources.map((s) => describeSource(s, now)).join("; ");
      const notices = r.sources
        .map((s) => sourceLinkDoi(s))
        .filter(Boolean)
        .map((d) => `[${mdCell(d)}](${doiLink(d)})`)
        .join(", ");
      const paper = r.doi ? `${mdCell(r.title)} (${mdCell(r.doi)})` : `${mdCell(r.title)} (no DOI)`;
      out.push(`| ${paper} | ${mdCell(kindLabel(r.kind))} | ${mdCell(src)} | ${notices} |`);
    }
    out.push("");
  }
  return out.join("\n");
}
