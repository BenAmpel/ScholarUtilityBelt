/**
 * Query memory: "New since your last visit" for repeated Scholar searches.
 *
 * Pure functions, no DOM and no storage access. The caller reads and writes the memory under
 * QUERY_MEMORY_KEY in chrome.storage.local; it never leaves this device.
 *
 * The rules, in full:
 *   1. A search is identified by its normalised text (lowercase, single spaces) plus the URL settings
 *      that change which papers Scholar returns: the year range, sort by date, review articles only,
 *      citations and patents switches, and the "cited by" or "versions" target. Two searches that differ
 *      only in those settings are remembered separately.
 *   2. For each search the memory keeps the result keys seen for it, on any page, and which pages
 *      (Scholar's start offset) have been visited. Keys are the ones seen-markers.js uses: "cid:<cluster
 *      id>" when the row has one, else "t:<normalised title>". A row may be passed with both.
 *   3. A row is new when none of its keys is in the stored set for that search.
 *   4. Nothing is new on a first visit: not the first time a search is run, and not the first time a
 *      given page of it is opened (page 2 of a known search would otherwise look entirely new).
 *   5. A visit is recorded once per page load. The caller works out what is new before recording, so
 *      redrawing the page, or loading more rows, does not clear the markers it already showed.
 *   6. Caps: at most QUERY_MEMORY_MAX_QUERIES searches (the least recently visited are dropped) and
 *      QUERY_MEMORY_MAX_KEYS keys per search (the keys not seen for longest are dropped).
 *
 * Memory shape:
 *   { [queryId]: { keys: string[], pages: number[], firstVisit: ms, lastVisit: ms, visits: n } }
 * keys are kept in order of last sighting, oldest first.
 */

export const QUERY_MEMORY_KEY = "queryMemory";
export const QUERY_MEMORY_MAX_QUERIES = 200;
export const QUERY_MEMORY_MAX_KEYS = 1000;

// URL parameters that change the result set. Language (hl) and page size (num) do not.
const RESULT_PARAMS = ["as_ylo", "as_yhi", "scisbd", "as_rr", "as_vis", "as_sdt", "cites", "cluster"];

/** Lowercase, Unicode-normalised, single spaces, at most 300 characters. Quotes and operators are kept. */
export function normalizeQuery(query) {
  return String(query ?? "")
    .normalize("NFKC")
    .toLowerCase()
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 300);
}

/**
 * The identity a search is remembered under. params is a URLSearchParams, a query string, or a plain
 * object. Returns "" when there is nothing to remember (no text and no "cited by" or "versions" target).
 */
export function queryId(query, params) {
  const text = normalizeQuery(query);
  let get = () => "";
  if (params instanceof URLSearchParams) get = (k) => params.get(k) || "";
  else if (typeof params === "string") { const sp = new URLSearchParams(params); get = (k) => sp.get(k) || ""; }
  else if (params && typeof params === "object") get = (k) => (params[k] == null ? "" : String(params[k]));
  const extras = RESULT_PARAMS.map((k) => [k, get(k).trim()]).filter(([, v]) => v).map(([k, v]) => `${k}=${v}`);
  if (!text && !extras.some((e) => e.startsWith("cites=") || e.startsWith("cluster="))) return "";
  return extras.length ? `${text}|${extras.join("&")}` : text;
}

/** Scholar's start offset as a whole number of results (0 for the first page). */
export function pageStart(params) {
  let raw = "";
  if (params instanceof URLSearchParams) raw = params.get("start") || "";
  else if (typeof params === "string") raw = new URLSearchParams(params).get("start") || "";
  else if (params && typeof params === "object") raw = params.start;
  const n = Math.floor(Number(raw));
  return Number.isFinite(n) && n > 0 ? n : 0;
}

// A queryId passes through unchanged (it is already normalised); plain text is normalised the same way.
function idOf(query) {
  return String(query ?? "").normalize("NFKC").toLowerCase().replace(/\s+/g, " ").trim().slice(0, 600);
}

/** Each row as a list of its keys. A row may be a key string or an array of alternative keys. */
function rowKeyLists(rowKeys) {
  if (!Array.isArray(rowKeys)) return [];
  return rowKeys
    .map((r) => (Array.isArray(r) ? r : [r]).map((k) => String(k ?? "").trim()).filter(Boolean))
    .filter((list) => list.length);
}

function cleanEntry(e) {
  if (!e || typeof e !== "object" || !Array.isArray(e.keys)) return null;
  const keys = e.keys.filter((k) => typeof k === "string" && k);
  const pages = Array.isArray(e.pages) ? e.pages.map(Number).filter((n) => Number.isFinite(n) && n >= 0) : [0];
  const lastVisit = Number(e.lastVisit) || 0;
  const firstVisit = Number(e.firstVisit) || lastVisit;
  const visits = Math.max(1, Math.floor(Number(e.visits)) || 1);
  return { keys, pages, firstVisit, lastVisit, visits };
}

/**
 * The rows that are new since the last visit to this search, as a Set holding each new row's first key.
 * query is a queryId (or plain text, which is normalised). page is the start offset (default 0).
 * Empty on a first visit to the search or to this page of it.
 */
export function newSinceLastVisit(query, rowKeys, memory, page = 0) {
  const out = new Set();
  const id = idOf(query);
  if (!id || !memory || typeof memory !== "object") return out;
  const entry = cleanEntry(memory[id]);
  if (!entry || !entry.pages.includes(Number(page) || 0)) return out;
  const known = new Set(entry.keys);
  for (const list of rowKeyLists(rowKeys)) {
    if (!list.some((k) => known.has(k))) out.add(list[0]);
  }
  return out;
}

/** Keeps the QUERY_MEMORY_MAX_QUERIES most recently visited searches. Returns a new object. */
export function capQueryMemory(memory, max = QUERY_MEMORY_MAX_QUERIES) {
  const entries = [];
  for (const [k, v] of Object.entries(memory && typeof memory === "object" ? memory : {})) {
    const e = cleanEntry(v);
    if (e) entries.push([k, e]);
  }
  entries.sort((a, b) => b[1].lastVisit - a[1].lastVisit);
  const out = {};
  for (const [k, e] of entries.slice(0, Math.max(0, max))) out[k] = e;
  return out;
}

/**
 * Records a visit: adds every key of every row to the search's set, marks the page as visited, and
 * returns the updated memory (a new object; the input is not changed). The result is capped.
 */
export function recordVisit(query, rowKeys, memory, now, page = 0, caps = {}) {
  const maxKeys = caps.maxKeys ?? QUERY_MEMORY_MAX_KEYS;
  const maxQueries = caps.maxQueries ?? QUERY_MEMORY_MAX_QUERIES;
  const base = memory && typeof memory === "object" ? memory : {};
  const id = idOf(query);
  const t = Number(now);
  if (!id || !Number.isFinite(t) || t <= 0) return capQueryMemory(base, maxQueries);
  const prev = cleanEntry(base[id]);
  const seenNow = [];
  for (const list of rowKeyLists(rowKeys)) seenNow.push(...list);
  const fresh = new Set(seenNow);
  // Oldest first; keys seen again move to the end, so the cap drops the ones not seen for longest.
  const keys = [...(prev ? prev.keys.filter((k) => !fresh.has(k)) : []), ...fresh];
  const p = Number(page) || 0;
  const pages = prev ? (prev.pages.includes(p) ? prev.pages : [...prev.pages, p]) : [p];
  const entry = {
    keys: keys.slice(Math.max(0, keys.length - maxKeys)),
    pages: pages.slice(-100),
    firstVisit: prev ? Math.min(prev.firstVisit || t, t) : t,
    lastVisit: t,
    visits: prev ? prev.visits + 1 : 1
  };
  return capQueryMemory({ ...base, [id]: entry }, maxQueries);
}
