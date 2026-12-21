/**
 * "New since your last visit" markers on Scholar result rows.
 *
 * One entry point for content.js: applyNewSinceMarkers(rows, query). The rules for what counts as new
 * are in ../common/query-memory.js. The memory lives in chrome.storage.local under "queryMemory" and
 * never leaves this device.
 *
 * Per page load the stored memory is read once and kept as a snapshot. What is new is always worked
 * out against that snapshot, so calling again (after a redraw, or when more rows load) gives the same
 * answer and never clears markers already shown. Each row's keys are recorded once per page load.
 * Reloads within the same visit (see VISIT_GAP_MS) keep showing the same rows as new.
 *
 * The marker is quiet text, "New", with no colour alarm and no animation. One "Hide" button next to the
 * first marker removes them all for the rest of the page. Styles: new-since.css.
 */
import { QUERY_MEMORY_KEY, queryId, pageStart, newSinceLastVisit, recordVisit } from "../common/query-memory.js";
import { seenKeys } from "../common/seen-markers.js";
import { withStorageLock } from "../common/storage.js";

export const NEW_LABEL = "New";
export const NEW_ARIA = "New since your last visit to this search";
export const HIDE_LABEL = "Hide";
export const HIDE_ARIA = "Hide the New markers on this page";

let page = null; // { id, start, snapshot: Promise<object>, recorded: Set, dismissed, wraps: Map<host, wrap> }

/** Clears the per-page state. For tests; a new page load starts fresh anyway. */
export function resetNewSince() {
  page = null;
}

function defaultStorage() {
  const local = typeof chrome !== "undefined" ? chrome?.storage?.local : null;
  return local && typeof local.get === "function" ? local : null;
}

async function readMemory(storage) {
  try {
    const got = await storage.get({ [QUERY_MEMORY_KEY]: {} });
    const m = got?.[QUERY_MEMORY_KEY];
    return m && typeof m === "object" ? m : {};
  } catch {
    return {};
  }
}

function hostOf(row) {
  if (row.host) return row.host;
  const el = row.el;
  if (!el) return null;
  return (typeof el.querySelector === "function" && el.querySelector(".gs_ri")) || el;
}

function dismissAll() {
  if (!page) return;
  page.dismissed = true;
  for (const wrap of page.wraps.values()) if (typeof wrap.remove === "function") wrap.remove();
  page.wraps.clear();
  page.hide = null;
}

// True while the Hide button is still in the page (its row may have been replaced since).
function hideIsLive() {
  const btn = page?.hide;
  if (!btn) return false;
  if (typeof btn.isConnected === "boolean") return btn.isConnected;
  return !!btn.parentNode?.parentNode;
}

function drawMarker(doc, host) {
  const existing = page.wraps.get(host);
  if (existing && existing.parentNode === host) return false;
  const wrap = doc.createElement("span");
  wrap.className = "su-new-since-wrap";
  const chip = doc.createElement("span");
  chip.className = "su-new-since";
  chip.setAttribute("role", "note");
  chip.setAttribute("aria-label", NEW_ARIA);
  chip.title = NEW_ARIA;
  chip.textContent = NEW_LABEL;
  wrap.appendChild(chip);
  if (!hideIsLive()) {
    const hide = doc.createElement("button");
    hide.type = "button";
    hide.className = "su-new-since-hide";
    hide.setAttribute("aria-label", HIDE_ARIA);
    hide.textContent = HIDE_LABEL;
    hide.addEventListener("click", (e) => {
      if (e && typeof e.preventDefault === "function") e.preventDefault();
      dismissAll();
    });
    wrap.appendChild(hide);
    page.hide = hide;
  }
  host.insertAdjacentElement("afterbegin", wrap);
  page.wraps.set(host, wrap);
  return true;
}

/**
 * Marks the rows that are new since the last visit to this search, and records this visit.
 *
 *   rows:  [{ el, clusterId, title, host? }]. el is the result row (.gs_r); the marker goes at the start
 *          of its .gs_ri, or into host when given. clusterId and title are what seenRowInfo(paper) gives.
 *   query: the search text (getScholarSearchQuery()).
 *   opts:  { params, storage, now, doc } for tests; params defaults to location.search.
 *
 * Returns the number of rows marked new (0 on a first visit, or after Hide).
 */
export async function applyNewSinceMarkers(rows, query, opts = {}) {
  const params = opts.params ?? (typeof location !== "undefined" ? location.search : "");
  const storage = opts.storage ?? defaultStorage();
  const doc = opts.doc ?? (typeof document !== "undefined" ? document : null);
  const id = queryId(query, params);
  const start = pageStart(params);
  if (!id || !storage || !doc || !Array.isArray(rows) || !rows.length) return 0;
  if (!page || page.id !== id || page.start !== start) {
    page = { id, start, snapshot: readMemory(storage), recorded: new Set(), dismissed: false, wraps: new Map(), hide: null };
  }
  const current = page;
  const snapshot = await current.snapshot;
  const items = rows
    .map((row) => ({ row, keys: row ? seenKeys(row) : [] }))
    .filter((x) => x.keys.length);
  const now = opts.now ?? Date.now();
  const fresh = newSinceLastVisit(id, items.map((x) => x.keys), snapshot, start, now);

  // Record only rows this page load has not recorded yet; re-read inside the lock so other tabs' visits are kept.
  const toRecord = items.filter((x) => !current.recorded.has(x.keys[0]));
  if (toRecord.length) {
    for (const x of toRecord) current.recorded.add(x.keys[0]);
    try {
      await withStorageLock(QUERY_MEMORY_KEY, async () => {
        const stored = await readMemory(storage);
        await storage.set({ [QUERY_MEMORY_KEY]: recordVisit(id, toRecord.map((x) => x.keys), stored, now, start) });
      });
    } catch {
      // Storage can fail after an extension update; the markers still show for this page.
    }
  }

  if (page !== current || current.dismissed) return 0;
  let marked = 0;
  for (const x of items) {
    if (!fresh.has(x.keys[0])) continue;
    const host = hostOf(x.row);
    if (!host || typeof host.insertAdjacentElement !== "function") continue;
    drawMarker(doc, host);
    marked += 1;
  }
  return marked;
}
