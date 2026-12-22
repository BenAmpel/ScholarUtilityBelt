/**
 * Query memory: "New since your last visit" for repeated Scholar searches.
 *
 * Pure functions, no DOM and no storage access. The caller reads and writes the memory under
 * QUERY_MEMORY_KEY in chrome.storage.local; it never leaves this device.
 *
 * The rules, in full:
 *   1. A search is identified by its normalised text (lowercase, single spaces) plus the URL settings
 *      that change which papers Scholar returns: the year range, sort by date, review articles only,
 *      citations and patents switches, and the "cited by" or "versions" target. Default values of those
 *      settings are ignored, so the same search reached two ways is one search.
 *   2. Keys are the ones seen-markers.js uses: "cid:<cluster id>" when the row has one, else
 *      "t:<normalised title>". A row may be passed with both.
 *   3. A visit is a run of page loads of one search with no gap longer than VISIT_GAP_MS (30 minutes).
 *      Reloading, going back from a paper, or paging back and forth stays inside the same visit.
 *   4. For each search the memory keeps a baseline: for each page (Scholar's start offset) an earlier
 *      visit opened, the keys seen on it. Keys seen during the current visit wait in `pending` and join
 *      the baseline when the next visit starts.
 *   5. A row is new when none of its keys is in the baseline of any page of that search. So a row stays marked New for the whole
 *      visit in which it first appears, through reloads, and is not new on the next visit.
 *   6. Nothing is new on a first visit: not while a search has no earlier visit, and not on a page that
 *      no earlier visit opened (page 2 of a known search would otherwise look entirely new).
 *   7. Caps: at most QUERY_MEMORY_MAX_QUERIES searches (the least recently visited are dropped) and
 *      QUERY_MEMORY_MAX_KEYS keys per search. Past that cap whole baseline pages are dropped, the least
 *      recently seen first, so a page is never compared against a baseline that lost part of its keys.
 *
 * Memory shape (page = Scholar's start offset):
 *   { [queryId]: { pages: { [page]: { keys: string[], seen: ms } },   // baseline, earlier visits
 *                  pending: { [page]: string[] },                    // the current visit
 *                  firstVisit: ms, visitStart: ms, lastVisit: ms, visits: n } }
 */

export const QUERY_MEMORY_KEY = "queryMemory";
export const QUERY_MEMORY_MAX_QUERIES = 200;
export const QUERY_MEMORY_MAX_KEYS = 2000;
export const VISIT_GAP_MS = 30 * 60 * 1000;

// URL parameters that change the result set, with the value Scholar uses when the setting is off.
// Language (hl) and page size (num) do not change the set.
const RESULT_PARAMS = { as_ylo: "", as_yhi: "", scisbd: "0", as_rr: "0", as_vis: "0", as_sdt: "0,5", cites: "", cluster: "" };

/** Lowercase, Unicode-normalised, single spaces, at most 300 characters. Quotes and operators are kept. */
export function normalizeQuery(query) {
  return String(query ?? "")
    .normalize("NFKC")
    .toLowerCase()
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 300);
}

function paramGetter(params) {
  if (params instanceof URLSearchParams) return (k) => params.get(k) || "";
  if (typeof params === "string") { const sp = new URLSearchParams(params); return (k) => sp.get(k) || ""; }
  if (params && typeof params === "object") return (k) => (params[k] == null ? "" : String(params[k]));
  return () => "";
}

/**
 * The identity a search is remembered under. params is a URLSearchParams, a query string, or a plain
 * object. Returns "" when there is nothing to remember (no text and no "cited by" or "versions" target).
 */
export function queryId(query, params) {
  const text = normalizeQuery(query);
  const get = paramGetter(params);
  const extras = [];
  for (const [k, off] of Object.entries(RESULT_PARAMS)) {
    const v = get(k).trim();
    if (v && v !== off && !(k === "as_sdt" && v === "0")) extras.push(`${k}=${v}`);
  }
  if (!text && !extras.some((e) => e.startsWith("cites=") || e.startsWith("cluster="))) return "";
  return extras.length ? `${text}|${extras.join("&")}` : text;
}

/** Scholar's start offset as a whole number of results (0 for the first page). */
export function pageStart(params) {
  const n = Math.floor(Number(paramGetter(params)("start")));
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

const strList = (a) => (Array.isArray(a) ? a.filter((k) => typeof k === "string" && k) : []);

function cleanPages(obj, withSeen) {
  const out = {};
  if (!obj || typeof obj !== "object" || Array.isArray(obj)) return out;
  for (const [k, v] of Object.entries(obj)) {
    const n = Math.floor(Number(k));
    if (!Number.isFinite(n) || n < 0) continue;
    if (withSeen) {
      if (!v || typeof v !== "object") continue;
      out[n] = { keys: strList(v.keys), seen: Number(v.seen) || 0 };
    } else {
      out[n] = strList(v);
    }
  }
  return out;
}

function cleanEntry(e) {
  if (!e || typeof e !== "object" || !e.pages || typeof e.pages !== "object") return null;
  const lastVisit = Number(e.lastVisit) || 0;
  const visitStart = Number(e.visitStart) || lastVisit;
  return {
    pages: cleanPages(e.pages, true),
    pending: cleanPages(e.pending, false),
    firstVisit: Number(e.firstVisit) || visitStart,
    visitStart,
    lastVisit,
    visits: Math.max(1, Math.floor(Number(e.visits)) || 1)
  };
}

/**
 * The rows that are new since the last visit to this search, as a Set holding each new row's first key.
 * query is a queryId (or plain text, which is normalised). page is the start offset (default 0).
 * Pass now (ms) when memory was read before this page load was recorded: a visit that ended more than
 * VISIT_GAP_MS before now then counts as an earlier visit, as recordVisit would fold it.
 * Empty on a first visit to the search or to this page of it.
 */
export function newSinceLastVisit(query, rowKeys, memory, page = 0, now = null) {
  const out = new Set();
  const id = idOf(query);
  if (!id || !memory || typeof memory !== "object") return out;
  if (now != null && memory[id]) memory = recordVisit(id, [], { [id]: memory[id] }, now, page);
  const entry = cleanEntry(memory[id]);
  if (!entry || !entry.pages[Number(page) || 0]) return out;
  const known = new Set();
  for (const pg of Object.values(entry.pages)) for (const k of pg.keys) known.add(k);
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

// Appends keys, moving any already present to the end (oldest first, most recently seen last).
const appendKeys = (list, add) => {
  const s = new Set(add);
  return [...list.filter((k) => !s.has(k)), ...s];
};
const countKeys = (pages, pending) =>
  Object.values(pages).reduce((n, pg) => n + pg.keys.length, 0) + Object.values(pending).reduce((n, l) => n + l.length, 0);

/**
 * Records a page load of a search: its rows' keys and its page. Starts a new visit when the last one
 * ended more than VISIT_GAP_MS ago, folding that visit's pages into the baseline. Returns the updated
 * memory (a new object; the input is not changed), capped.
 */
export function recordVisit(query, rowKeys, memory, now, page = 0, caps = {}) {
  const maxKeys = caps.maxKeys ?? QUERY_MEMORY_MAX_KEYS;
  const maxQueries = caps.maxQueries ?? QUERY_MEMORY_MAX_QUERIES;
  const gap = caps.gapMs ?? VISIT_GAP_MS;
  const base = memory && typeof memory === "object" ? memory : {};
  const id = idOf(query);
  const t = Number(now);
  if (!id || !Number.isFinite(t) || t <= 0) return capQueryMemory(base, maxQueries);
  const prev = cleanEntry(base[id]);
  const seenNow = rowKeyLists(rowKeys).flat();
  const p = Number(page) || 0;
  let entry;
  if (prev && t - prev.lastVisit <= gap) {
    // Same visit: the baseline stays as it is.
    entry = { ...prev, pages: { ...prev.pages }, pending: { ...prev.pending }, lastVisit: Math.max(prev.lastVisit, t) };
  } else if (prev) {
    // A new visit: each page the previous visit opened joins the baseline.
    const pages = { ...prev.pages };
    for (const [pg, keys] of Object.entries(prev.pending)) {
      pages[pg] = { keys: appendKeys(pages[pg]?.keys || [], keys), seen: prev.lastVisit };
    }
    entry = { pages, pending: {}, firstVisit: prev.firstVisit, visitStart: t, lastVisit: t, visits: prev.visits + 1 };
  } else {
    entry = { pages: {}, pending: {}, firstVisit: t, visitStart: t, lastVisit: t, visits: 1 };
  }
  entry.pending[p] = appendKeys(entry.pending[p] || [], seenNow).slice(-maxKeys);
  // Cap: drop whole baseline pages, the least recently seen first, so no page keeps a partial baseline.
  const order = Object.keys(entry.pages).sort((a, b) => entry.pages[a].seen - entry.pages[b].seen);
  while (order.length && countKeys(entry.pages, entry.pending) > maxKeys) delete entry.pages[order.shift()];
  return capQueryMemory({ ...base, [id]: entry }, maxQueries);
}
