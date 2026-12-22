// Search coverage check. Pure functions, no DOM, no chrome.* calls, no network.
//
// A researcher pastes papers they already know are relevant. While a check is active, the Scholar result pages they
// open for a query are compared with that list. This module parses the list, matches result rows to it, accumulates
// what was seen across pages and queries, compares two queries and writes the table as CSV or Markdown.
// It only knows about rows it was given: it never asks Scholar for more.

import { parseReferences, detectReferenceFormat } from "./reference-import.js";
import { normalizeTitleForMatch } from "./library-merge.js";
import { cleanDoi } from "./scholar-links.js";
import { csvCell } from "./bibtex.js";

export const COVERAGE_KEY = "coverageChecks";
export const MAX_CHECKS = 20;
export const MAX_PAPERS = 50;
export const MAX_QUERIES = 10;
export const MAX_PAGES_PER_QUERY = 100;
export const MAX_INPUT_CHARS = 200_000;
export const MAX_TITLE_CHARS = 300;
export const MAX_NAME_CHARS = 80;
export const MAX_QUERY_CHARS = 300;
/** Share of title words two titles must have in common (Dice) before they count as a possible match. */
export const POSSIBLE_THRESHOLD = 0.9;
/** A fuzzy or truncated-title match needs at least this many words, so short generic titles never match loosely. */
export const MIN_FUZZY_WORDS = 4;

const FOLD = { "ß": "ss", "ø": "o", "ł": "l", "æ": "ae", "œ": "oe", "đ": "d", "ð": "d", "þ": "th", "ı": "i" };

// ------------------------------------------------------------------ normalizing

/** Lower-case, accent-folded title with punctuation removed and "&" read as "and". */
export function normalizeTitle(title) {
  const s = String(title ?? "")
    .toLowerCase()
    .replace(/[ßøłæœđðþı]/g, (c) => FOLD[c])
    .replace(/&/g, " and ");
  return normalizeTitleForMatch(s);
}

/** A bare lower-case DOI, or "" when `raw` holds none. */
export function normalizeDoi(raw) {
  const d = cleanDoi(raw);
  return d ? d.toLowerCase() : "";
}

/**
 * The key two result pages share when they came from the same q= value. Case is kept: Scholar reads an upper-case OR as
 * an operator, so "a OR b" and "a or b" are different searches. Only the spacing around the words is ignored.
 */
export function queryKey(q) {
  return String(q ?? "").trim().replace(/\s+/g, " ").slice(0, MAX_QUERY_CHARS);
}

function cleanText(s, max) {
  // eslint-disable-next-line no-control-regex
  return String(s ?? "").replace(/[\u0000-\u001f\u007f]+/g, " ").replace(/\s+/g, " ").trim().slice(0, max);
}

function yearOf(raw) {
  const m = String(raw ?? "").match(/\b(1[5-9]\d{2}|20\d{2})\b/);
  return m ? m[1] : "";
}

function yearsFar(a, b) {
  const ya = parseInt(a, 10);
  const yb = parseInt(b, 10);
  return Number.isFinite(ya) && Number.isFinite(yb) && Math.abs(ya - yb) > 1;
}

// ------------------------------------------------------------------ the pasted list

const NUMBER_PREFIX = /^\s*(?:\[\d{1,3}\]|\(?\d{1,3}[.)])\s+/;
const DOI_RE = /(?:https?:\/\/(?:dx\.)?doi\.org\/|doi:\s*)?10\.\d{4,9}\/[^\s"'<>]+/i;

function parseLine(raw) {
  let line = cleanText(raw, 2000).replace(NUMBER_PREFIX, "");
  if (!line) return null;
  const m = line.match(DOI_RE);
  const doi = m ? normalizeDoi(m[0]) : "";
  if (m) line = line.replace(m[0], " ");
  line = line.replace(/https?:\/\/\S+/gi, " ").replace(/\s+/g, " ").trim();
  let title = line;
  // A quoted title inside a longer reference ("Smith, J. (2020). "Title," Journal"); a title that merely contains quotes stays whole.
  const quoted = line.match(/["“]([^"”]{6,}?)[,.]?["”]/);
  const quoteUsed = !!quoted && quoted.index >= 6 && /[.,)]$/.test(line.slice(0, quoted.index).trimEnd());
  if (quoteUsed) title = quoted[1];
  let year = "";
  const tail = title.match(/[\s,.(]+\(?((?:19|20)\d{2})\)?[.\s]*$/);
  if (tail && title.length > 12) {
    year = tail[1];
    title = title.slice(0, tail.index);
  }
  title = title.replace(/^[\s\-–—*•]+|[\s.,;:\-–—]+$/g, "").trim();
  if (!title && !doi) return null;
  return { title, doi, year: year || yearOf(quoteUsed ? line : "") };
}

/** The lines of `text` that are not part of a BibTeX or RIS entry (PubMed text is read whole, so none are returned). */
function linesOutsideEntries(text, format) {
  const out = [];
  const lines = text.replace(/\r\n?/g, "\n").split("\n");
  if (format === "medline") return out;
  let depth = 0;
  let inRis = false;
  for (const line of lines) {
    if (format === "bibtex") {
      if (depth <= 0 && /^\s*@\w+\s*[{(]/.test(line)) depth = 0;
      else if (depth <= 0) { if (!/^\s*[%@]/.test(line)) out.push(line); continue; }
      depth += (line.match(/\{/g) || []).length - (line.match(/\}/g) || []).length;
      if (depth < 0) depth = 0;
    } else {
      if (/^\s*TY {2}- /.test(line)) inRis = true;
      if (!inRis) out.push(line);
      if (/^\s*ER {2}-/.test(line)) inRis = false;
    }
  }
  return out;
}

/**
 * Reads the pasted list. A BibTeX, RIS or PubMed export is read as such; anything else is one paper per line:
 * a DOI, a DOI URL, a title, or a short reference with a DOI in it. Repeats (same DOI or same title) are dropped.
 * @returns {{ papers: {id:string,title:string,doi:string,year:string}[], format:string, total:number, duplicates:number, skipped:number, truncated:boolean }}
 */
export function parseKnownPapers(text, { max = MAX_PAPERS } = {}) {
  const src = String(text ?? "").slice(0, MAX_INPUT_CHARS);
  const format = detectReferenceFormat(src);
  let items = [];
  let skipped = 0;
  let plain = src;
  if (format === "ris" || format === "bibtex" || format === "medline") {
    const parsed = parseReferences(src);
    items = parsed.records.map((r) => ({ title: r.title, doi: normalizeDoi(r.doi), year: yearOf(r.year) }));
    skipped = parsed.skipped;
    // DOIs and titles pasted next to the entries are kept too.
    plain = linesOutsideEntries(src, format).join("\n");
  }
  for (const line of plain.replace(/\r\n?/g, "\n").split("\n")) {
    if (!line.trim()) continue;
    const it = parseLine(line);
    if (it) items.push(it); else skipped++;
  }
  const papers = [];
  const byDoi = new Map();
  const byTitle = new Map();
  let duplicates = 0;
  let total = 0;
  for (const it of items) {
    const title = cleanText(it.title, MAX_TITLE_CHARS);
    const doi = it.doi || "";
    const tkey = normalizeTitle(title);
    const prior = (doi && byDoi.get(doi)) || (tkey && byTitle.get(tkey)) || null;
    if (prior) {
      duplicates++;
      if (!prior.doi && doi) { prior.doi = doi; byDoi.set(doi, prior); }
      if (!prior.title && title) { prior.title = title; if (tkey) byTitle.set(tkey, prior); }
      continue;
    }
    total++;
    if (papers.length >= max) continue;
    const p = { id: `p${papers.length + 1}`, title, doi, year: it.year || "" };
    papers.push(p);
    if (doi) byDoi.set(doi, p);
    if (tkey) byTitle.set(tkey, p);
  }
  return { papers, format: format || "lines", total, duplicates, skipped, truncated: total > papers.length };
}

// ------------------------------------------------------------------ matching

const NUMERAL = /^(\d+|i{1,3}|iv|v|vi{0,3}|ix|x)$/;

function words(norm) {
  return norm ? norm.split(" ") : [];
}

function dice(a, b) {
  if (!a.length || !b.length) return 0;
  const counts = new Map();
  for (const w of a) counts.set(w, (counts.get(w) || 0) + 1);
  let common = 0;
  for (const w of b) {
    const n = counts.get(w);
    if (n) { common++; counts.set(w, n - 1); }
  }
  return (2 * common) / (a.length + b.length);
}

/** Words in one title and not the other, as a list. A part number or year among them marks a different paper. */
function differingWords(a, b) {
  const counts = new Map();
  for (const w of a) counts.set(w, (counts.get(w) || 0) + 1);
  const only = [];
  for (const w of b) {
    const n = counts.get(w);
    if (n) counts.set(w, n - 1); else only.push(w);
  }
  for (const [w, n] of counts) for (let i = 0; i < n; i++) only.push(w);
  return only;
}

/** Indexes the known papers once. Pass the result to matchRow for every result row. */
export function buildMatcher(papers) {
  const list = (papers || []).map((p) => {
    const norm = normalizeTitle(p.title);
    return { paper: p, doi: normalizeDoi(p.doi), norm, words: words(norm) };
  });
  const byDoi = new Map();
  const byNorm = new Map();
  for (const e of list) {
    if (e.doi && !byDoi.has(e.doi)) byDoi.set(e.doi, e);
    if (e.norm && !byNorm.has(e.norm)) byNorm.set(e.norm, e);
  }
  return { list, byDoi, byNorm };
}

/**
 * Compares one result row with the known papers. A DOI or an identical title is an exact match. A title that is the
 * same to within a word or two is only a possible match, which the user must check. Near misses return null.
 * @param {ReturnType<typeof buildMatcher>} matcher
 * @param {{title?:string, doi?:string, year?:string}} row
 * @returns {{ paperId:string, kind:"exact"|"possible", via:"doi"|"title"|"similar title"|"cut-off title" } | null}
 */
export function matchRow(matcher, row) {
  const doi = normalizeDoi(row?.doi);
  if (doi) {
    const hit = matcher.byDoi.get(doi);
    if (hit) return { paperId: hit.paper.id, kind: "exact", via: "doi" };
  }
  const rawTitle = String(row?.title ?? "").trim();
  const cutOff = /(?:…|\.{3})\s*$/.test(rawTitle);
  const norm = normalizeTitle(rawTitle);
  if (!norm) return null;
  const rowYear = yearOf(row?.year);

  const same = !cutOff ? matcher.byNorm.get(norm) : null;
  if (same) {
    // The same title with years far apart is more often a different item (an editorial, a column) than the same paper.
    return { paperId: same.paper.id, kind: yearsFar(rowYear, same.paper.year) ? "possible" : "exact", via: "title" };
  }

  const rw = words(norm);
  if (rw.length < MIN_FUZZY_WORDS) return null;
  let best = null;
  for (const e of matcher.list) {
    if (e.words.length < MIN_FUZZY_WORDS) continue;
    if (doi && e.doi && doi !== e.doi) continue;
    if (yearsFar(rowYear, e.paper.year)) continue;
    if (cutOff) {
      // Scholar shortens long titles with an ellipsis: the row's words must open the known title.
      if (rw.length >= MIN_FUZZY_WORDS + 2 && rw.length < e.words.length && rw.every((w, i) => e.words[i] === w)) {
        if (!best || best.score < 1) best = { e, score: 1, via: "cut-off title" };
      }
      continue;
    }
    const score = dice(rw, e.words);
    if (score < POSSIBLE_THRESHOLD) continue;
    if (differingWords(rw, e.words).some((w) => NUMERAL.test(w))) continue;
    if (!best || score > best.score) best = { e, score, via: "similar title" };
  }
  return best ? { paperId: best.e.paper.id, kind: "possible", via: best.via } : null;
}

// ------------------------------------------------------------------ accumulating

function sanitizePapers(papers) {
  const out = [];
  for (const p of Array.isArray(papers) ? papers : []) {
    if (!p || typeof p !== "object") continue;
    const title = cleanText(p.title, MAX_TITLE_CHARS);
    const doi = normalizeDoi(p.doi);
    if (!title && !doi) continue;
    out.push({ id: `p${out.length + 1}`, title, doi, year: yearOf(p.year) });
    if (out.length >= MAX_PAPERS) break;
  }
  return out;
}

export function emptyState() {
  return { checks: [], activeId: "" };
}

function sanitizeCheck(c) {
  if (!c || typeof c !== "object" || typeof c.id !== "string" || !c.id) return null;
  const papers = Array.isArray(c.papers)
    ? c.papers.filter((p) => p && typeof p.id === "string" && typeof p.title === "string").slice(0, MAX_PAPERS)
    : [];
  if (!papers.length) return null;
  const ids = new Set(papers.map((p) => p.id));
  const queries = (Array.isArray(c.queries) ? c.queries : [])
    .filter((q) => q && typeof q.key === "string" && typeof q.q === "string")
    .slice(0, MAX_QUERIES)
    .map((q) => ({
      key: q.key,
      q: cleanText(q.q, MAX_QUERY_CHARS),
      pages: [...new Set((Array.isArray(q.pages) ? q.pages : []).filter((n) => Number.isInteger(n) && n > 0))].sort((a, b) => a - b).slice(0, MAX_PAGES_PER_QUERY),
    }));
  const keys = new Set(queries.map((q) => q.key));
  const hits = (Array.isArray(c.hits) ? c.hits : [])
    .filter((h) => h && ids.has(h.paperId) && keys.has(h.queryKey) && (h.kind === "exact" || h.kind === "possible") && Number.isInteger(h.rank) && Number.isInteger(h.page))
    .map((h) => ({ paperId: h.paperId, queryKey: h.queryKey, kind: h.kind, via: cleanText(h.via, 20), page: h.page, rank: h.rank, resultTitle: cleanText(h.resultTitle, MAX_TITLE_CHARS) }));
  return {
    id: c.id,
    name: cleanText(c.name, MAX_NAME_CHARS),
    createdAt: typeof c.createdAt === "string" ? c.createdAt : "",
    papers,
    queries,
    hits,
  };
}

/** Whatever was in storage, made safe: unknown shapes are dropped and every cap is applied again. */
export function normalizeState(raw) {
  const checks = (raw && Array.isArray(raw.checks) ? raw.checks : []).map(sanitizeCheck).filter(Boolean).slice(0, MAX_CHECKS);
  const activeId = raw && typeof raw.activeId === "string" && checks.some((c) => c.id === raw.activeId) ? raw.activeId : "";
  return { checks, activeId };
}

function newId(now, state) {
  let n = Math.floor(now.getTime() / 1000).toString(36);
  const ids = new Set(state.checks.map((c) => c.id));
  while (ids.has(`c${n}`)) n += "x";
  return `c${n}`;
}

/** Adds a check and makes it the active one. Returns { state, check } or { state, error }. */
export function createCheck(state, { name = "", papers = [], now = new Date() } = {}) {
  const list = sanitizePapers(papers);
  if (!list.length) return { state, error: "Add at least one paper: a DOI, a title, or a BibTeX or RIS entry." };
  if (state.checks.length >= MAX_CHECKS) return { state, error: `You can keep ${MAX_CHECKS} checks. Delete one to add another.` };
  const check = { id: newId(now, state), name: cleanText(name, MAX_NAME_CHARS), createdAt: now.toISOString(), papers: list, queries: [], hits: [] };
  return { state: { checks: [...state.checks, check], activeId: check.id }, check };
}

export function deleteCheck(state, id) {
  const checks = state.checks.filter((c) => c.id !== id);
  return { checks, activeId: state.activeId === id ? "" : state.activeId };
}

export function setActive(state, id) {
  return { checks: state.checks, activeId: id && state.checks.some((c) => c.id === id) ? id : "" };
}

export function renameCheck(state, id, name) {
  return { ...state, checks: state.checks.map((c) => (c.id === id ? { ...c, name: cleanText(name, MAX_NAME_CHARS) } : c)) };
}

/** Forgets what was seen (queries, pages, matches) but keeps the list of known papers. */
export function resetResults(state, id) {
  return { ...state, checks: state.checks.map((c) => (c.id === id ? { ...c, queries: [], hits: [] } : c)) };
}

export function checkLabel(check) {
  if (check.name) return check.name;
  const first = check.papers[0]?.title || check.papers[0]?.doi || "";
  const short = first.length > 40 ? `${first.slice(0, 40)}...` : first;
  return `${check.papers.length} ${check.papers.length === 1 ? "paper" : "papers"}${short ? `, starting "${short}"` : ""}`;
}

function betterHit(a, b) {
  // true when `a` should replace `b`: exact beats possible, then the higher position (lower rank) wins.
  if (a.kind !== b.kind) return a.kind === "exact";
  return a.rank < b.rank;
}

/**
 * Records one results page (or several appended pages) for a query. `rows` are the rows the user can see, each with
 * its absolute rank in the result list (1 is the first result of the query). Returns a new check; the input is not
 * changed. Reading the same page again changes nothing.
 * @param {object} check
 * @param {{ query:string, perPage?:number, rows:{title?:string,doi?:string,year?:string,rank:number}[] }} page
 * @returns {{ check: object, added: number, ignored: boolean }}
 */
export function recordPage(check, { query, perPage = 10, rows = [] } = {}) {
  const key = queryKey(query);
  if (!key || !rows.length) return { check, added: 0, ignored: false };
  const size = Number.isInteger(perPage) && perPage > 0 ? perPage : 10;
  let queries = check.queries.map((q) => ({ ...q, pages: [...q.pages] }));
  let q = queries.find((x) => x.key === key);
  if (!q) {
    if (queries.length >= MAX_QUERIES) return { check, added: 0, ignored: true };
    q = { key, q: cleanText(query, MAX_QUERY_CHARS), pages: [] };
    queries = [...queries, q];
  }
  const matcher = buildMatcher(check.papers);
  const hits = check.hits.map((h) => ({ ...h }));
  let added = 0;
  for (const row of rows) {
    const rank = row?.rank;
    if (!Number.isInteger(rank) || rank < 1) continue;
    const page = Math.floor((rank - 1) / size) + 1;
    if (!q.pages.includes(page) && q.pages.length < MAX_PAGES_PER_QUERY) q.pages.push(page);
    const m = matchRow(matcher, row);
    if (!m) continue;
    const next = { paperId: m.paperId, queryKey: key, kind: m.kind, via: m.via, page, rank, resultTitle: cleanText(row.title, MAX_TITLE_CHARS) };
    const at = hits.findIndex((h) => h.paperId === m.paperId && h.queryKey === key);
    if (at === -1) { hits.push(next); added++; }
    else if (betterHit(next, hits[at])) { hits[at] = next; added++; }
  }
  q.pages.sort((a, b) => a - b);
  return { check: { ...check, queries, hits }, added, ignored: false };
}

// ------------------------------------------------------------------ reading the results

/** "page 2", "pages 1-3", "pages 1-3, 5". */
export function formatPages(pages) {
  const p = [...new Set(pages)].sort((a, b) => a - b);
  if (!p.length) return "no pages";
  const runs = [];
  for (let i = 0; i < p.length;) {
    let j = i;
    while (j + 1 < p.length && p[j + 1] === p[j] + 1) j++;
    runs.push(j > i ? `${p[i]}-${p[j]}` : String(p[i]));
    i = j + 1;
  }
  return `${p.length === 1 ? "page" : "pages"} ${runs.join(", ")}`;
}

/** One entry per known paper: status "found", "possible" or "missing", the best hit, and every hit. */
export function coverageRows(check) {
  return check.papers.map((paper) => {
    const mine = check.hits.filter((h) => h.paperId === paper.id);
    const exact = mine.filter((h) => h.kind === "exact");
    const pool = exact.length ? exact : mine;
    const best = pool.length ? pool.reduce((a, b) => (b.rank < a.rank ? b : a)) : null;
    const status = exact.length ? "found" : mine.length ? "possible" : "missing";
    const qName = (h) => check.queries.find((q) => q.key === h.queryKey)?.q || h.queryKey;
    return {
      paper,
      status,
      best: best ? { query: qName(best), page: best.page, rank: best.rank, via: best.via, resultTitle: best.resultTitle, kind: best.kind } : null,
      hits: mine.map((h) => ({ query: qName(h), queryKey: h.queryKey, page: h.page, rank: h.rank, kind: h.kind, via: h.via, resultTitle: h.resultTitle })),
    };
  });
}

/** Totals and the plain-language headline. The headline says what it covers: only the pages that were opened. */
export function summarize(check) {
  const rows = coverageRows(check);
  const found = rows.filter((r) => r.status === "found").length;
  const possible = rows.filter((r) => r.status === "possible").length;
  const total = rows.length;
  const allPages = check.queries.reduce((n, q) => n + q.pages.length, 0);
  let covers;
  if (!check.queries.length) covers = "";
  else if (check.queries.length === 1) covers = ` (${formatPages(check.queries[0].pages)})`;
  else covers = ` (${check.queries.length} queries, ${allPages} ${allPages === 1 ? "page" : "pages"})`;
  let headline;
  if (!check.queries.length) headline = "No result pages opened yet. Search Google Scholar and open the pages you want to test.";
  else headline = `Found ${found} of ${total} on the pages you opened${covers}.${possible ? ` ${possible} more ${possible === 1 ? "is a possible match" : "are possible matches"} to check.` : ""}`;
  return { total, found, possible, missing: total - found - possible, headline, queries: check.queries.map((q) => ({ key: q.key, q: q.q, pages: q.pages, pagesText: formatPages(q.pages) })) };
}

/**
 * Which known papers each of two queries found. A paper counts as found by a query when it has an exact or a possible
 * match on a page of that query that was opened.
 */
export function compareQueries(check, keyA, keyB) {
  const rows = coverageRows(check);
  const kindFor = (r, key) => {
    const hs = r.hits.filter((h) => h.queryKey === key);
    return hs.some((h) => h.kind === "exact") ? "exact" : hs.length ? "possible" : "";
  };
  const out = { a: check.queries.find((q) => q.key === keyA) || null, b: check.queries.find((q) => q.key === keyB) || null, onlyA: [], onlyB: [], both: [], neither: [] };
  for (const r of rows) {
    const ka = kindFor(r, keyA);
    const kb = kindFor(r, keyB);
    const item = { paper: r.paper, kindA: ka, kindB: kb };
    if (ka && kb) out.both.push(item);
    else if (ka) out.onlyA.push(item);
    else if (kb) out.onlyB.push(item);
    else out.neither.push(item);
  }
  return out;
}

// ------------------------------------------------------------------ export

export const EXPORT_COLUMNS = ["Known paper", "DOI", "Year", "Status", "Best query", "Page", "Rank", "Matched by", "Result title", "Found by queries"];

const STATUS_LABEL = { found: "Found", possible: "Possible match", missing: "Not found yet" };

function exportRows(check) {
  return coverageRows(check).map((r) => [
    r.paper.title || "(DOI only)",
    r.paper.doi,
    r.paper.year,
    STATUS_LABEL[r.status],
    r.best ? r.best.query : "",
    r.best ? r.best.page : "",
    r.best ? r.best.rank : "",
    r.best ? r.best.via : "",
    r.best && r.best.kind === "possible" ? r.best.resultTitle : "",
    [...new Set(r.hits.map((h) => h.query))].join(" | "),
  ]);
}

/** CSV with a header row, CRLF line ends and a leading byte order mark so Excel reads accents. */
export function toCsv(check) {
  const lines = [EXPORT_COLUMNS].concat(exportRows(check));
  return "\uFEFF" + lines.map((l) => l.map(csvCell).join(",")).join("\r\n") + "\r\n";
}

function mdCell(v) {
  return String(v ?? "").replace(/\\/g, "\\\\").replace(/\|/g, "\\|").replace(/[\r\n]+/g, " ").trim();
}

export function toMarkdown(check, { date = new Date() } = {}) {
  const s = summarize(check);
  const lines = [`# Search coverage check${check.name ? `: ${check.name}` : ""}`, ""];
  lines.push(`Date: ${date.toISOString().slice(0, 10)}`, "", s.headline, "");
  if (check.queries.length) {
    lines.push("Queries and the pages opened:", "");
    for (const q of s.queries) lines.push(`- \`${q.q.replace(/`/g, "'")}\`: ${q.pagesText}`);
    lines.push("");
  }
  lines.push("This table covers only the result pages that were opened. A paper marked not found may be on a page that was not opened.", "");
  lines.push(`| ${EXPORT_COLUMNS.join(" | ")} |`, `| ${EXPORT_COLUMNS.map(() => "---").join(" | ")} |`);
  for (const r of exportRows(check)) lines.push(`| ${r.map(mdCell).join(" | ")} |`);
  return lines.join("\n") + "\n";
}
