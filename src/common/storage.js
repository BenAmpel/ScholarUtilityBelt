// Centralized storage helpers.
// Design goal: no network calls; everything is derived from the currently loaded Scholar DOM.
import { recordWin } from "./rating-prompt.js";

// ── Write ordering ───────────────────────────────────────────────────────────
// Almost every setter below reads a whole map, changes one entry and writes the map back.
// Run in parallel (the content script saves once per result row), those calls overwrite each
// other: ten parallel writes kept two. Each read-modify-write takes a per-key lock. Web Locks
// order the writers of every Scholar tab; where they are missing a promise chain does the same
// inside one context. (The library page is a different origin, so it is not covered.)
const lockTails = new Map();
export function withStorageLock(name, fn) {
  const locks = typeof navigator !== "undefined" ? navigator.locks : null;
  if (locks && typeof locks.request === "function") {
    return locks.request(`su-storage:${name}`, () => fn());
  }
  const prev = lockTails.get(name) || Promise.resolve();
  const run = prev.then(() => fn(), () => fn());
  const tail = run.catch(() => {});
  lockTails.set(name, tail);
  tail.then(() => { if (lockTails.get(name) === tail) lockTails.delete(name); });
  return run;
}

// ── Reload signal ────────────────────────────────────────────────────────────
// After an extension update an open Scholar tab keeps running the old script, and every write
// fails with "context invalidated". The setters stay quiet so the page does not break, but the
// user must be told that nothing is being saved: this lets the page show a reload banner once.
let invalidatedFired = false;
const invalidatedListeners = [];
export function onContextInvalidated(cb) {
  if (typeof cb !== "function") return;
  if (invalidatedFired) { try { cb(); } catch { /* listener errors must not break storage */ } return; }
  invalidatedListeners.push(cb);
}
function fireInvalidated() {
  if (invalidatedFired) return;
  invalidatedFired = true;
  for (const cb of invalidatedListeners.splice(0)) { try { cb(); } catch { /* ignore */ } }
}

// ── Caps for maps that gain a key per page, paper or author visited ──────────
// unlimitedStorage means a full disk is the only limit, so these used to grow for as long as the
// extension was installed. Each cap keeps the most recent entries; the numbers are far above what a
// person reads in a few months, so normal use never loses anything.
export const PAGE_VISIT_CACHE_MAX = 300;
export const CITATION_SNAPSHOTS_MAX = 5000;
export const AUTHOR_HINDEX_PROFILES_MAX = 200;

/**
 * Returns `map` with at most `max` entries, keeping the ones with the highest `score(entry)` (ties keep
 * the later-inserted key). Returns the same object when it is already small enough, so callers can skip a write.
 */
export function capRecordCount(map, max, score) {
  if (!map || typeof map !== "object") return {};
  const keys = Object.keys(map);
  if (keys.length <= max) return map;
  const ranked = keys.map((key, i) => ({ key, i, s: Number(score ? score(map[key], key) : 0) || 0 }));
  ranked.sort((a, b) => b.s - a.s || b.i - a.i);
  const keep = new Set(ranked.slice(0, max).map((r) => r.key));
  const out = {};
  for (const key of keys) if (keep.has(key)) out[key] = map[key];
  return out;
}

/** True when `everyMs` has passed since `lastMs` (0 or missing means never run). A time in the future (clock change) counts as due. */
export function isDue(lastMs, everyMs = 24 * 60 * 60 * 1000, now = Date.now()) {
  const last = Number(lastMs);
  if (!(last > 0)) return true;
  if (last > now + 60 * 1000) return true;
  return now - last >= everyMs;
}

/** True when the extension was reloaded/updated and chrome.* APIs are no longer valid. */
function isContextInvalidated(e) {
  const hit = contextInvalidatedMessage(e);
  if (hit) fireInvalidated();
  return hit;
}
function contextInvalidatedMessage(e) {
  if (!e) return false;
  const msg = String(e?.message ?? e?.toString?.() ?? "").toLowerCase();
  return (
    msg.includes("context invalidated") ||
    msg.includes("extension context invalidated") ||
    msg.includes("access to storage is not allowed") ||
    msg.includes("cannot read properties of undefined (reading 'local')") ||
    msg.includes("cannot read properties of undefined (reading 'storage')") ||
    msg.includes("chrome is undefined") ||
    msg.includes("chrome.storage is undefined")
  );
}

function sameJsonValue(a, b) {
  try {
    return JSON.stringify(a) === JSON.stringify(b);
  } catch {
    return false;
  }
}

function sameStringArray(a, b) {
  if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

export const DEFAULT_SETTINGS = {
  highlightSaved: true,
  keywordHighlightsCsv: "",
  hideTitleRegex: "",
  hideAuthorsRegex: "",

  // Appearance
  theme: "auto", // "auto" | "light" | "dark"
  badgePalette: "soft", // "soft" | "bold"
  viewMode: "detailed", // "minimal" | "detailed"
  qualityBadgeKinds: {
    quartile: true,
    abdc: true,
    vhb: true,
    fnege: true,
    jcr: true,
    if: true,
    ft50: true,
    utd24: true,
    core: true,
    ccf: true,
    era: true,
    norwegian: true,
    preprint: true,
    h5: true,
    findings: true
  },
  // Ranking lists shown inline on each result, in order (at most two; badge-prefs.js). The rest go in the row's
  // popover. "business" means the first of ABS, ABDC, VHB, FNEGE, FT50, UTD24 that lists the venue.
  primaryRankings: ["quartile", "business"],

  // Quality index: user-pasted lists. Newline separated for lists, CSV for ranks.
  showQualityBadges: true,
  qualityFt50List: "",
  qualityUtd24List: "",
  qualityAbdcRanks: "",
  qualityVhbRanks: "",
  qualityFnegeRanks: "",
  qualityQuartiles: "",
  qualityCoreRanks: "",
  qualityCcfRanks: "",
  // True once a field's saved value no longer matches the bundled default file(s)
  // (a real hand-edit in Options). The background auto-refresh (src/sw.js) only
  // ever overwrites a field whose flag is false, so a bundled dataset update
  // (e.g. a corrected rank, a new alias) reaches everyone who never customized
  // it, without clobbering anyone who did.
  qualityFt50ListCustom: false,
  qualityUtd24ListCustom: false,
  qualityAbdcRanksCustom: false,
  qualityVhbRanksCustom: false,
  qualityFnegeRanksCustom: false,
  qualityCoreRanksCustom: false,
  qualityCcfRanksCustom: false,
  showSemanticExpansion: true,
  showFundingTag: true,
  // Look up open-access, funder, citation and dataset signals for each result in the detailed view.
  // Sends the result's DOI (or arXiv or PubMed id) to public services; see the README host table.
  externalSignalLookups: true,
  showReadingGuide: true,
  showRetractionWatch: true,
  showTorturedPhrases: true,
  // Free "Integrity check" button on the Library page (src/library/integrity-check.js).
  showIntegrityCheck: true,
  showRelatedWorks: true,
  openalexApiKey: "",
  showHoverSummary: true,
  showArtifactBadge: true,
  // Pro features added after launch: each can be switched off here even when unlocked.
  showClaimEvidenceChips: true,
  claimChipMinN: 30, // stated sample sizes below this get a chip
  showReproSignals: true,
  showReadingOrder: true,
  showAgeBiasHeatmap: true,
  showAuthorshipHeatmap: true,
  showSnippetCueEmphasis: true,
  showResearchIntel: true,
  showAdvancedFilters: true,
  showTrendTracker: true,
  top2pctPanel: true, // free top-2% panel on profile pages (src/content/top2pct.js)
  coverageCheck: true, // free search coverage check on result pages (src/content/coverage-check.js)
  groupVersions: true,
  versionOrder: "journal-first", // "journal-first" | "conference-first" | "preprint-first"

  // Power user
  showNewSinceLastVisit: true,
  // Off by default since 1.1.0: clicking Scholar's "Show more" on every profile visit sent extra Scholar requests
  // that could add to a user's chance of a Scholar CAPTCHA. Profiles show stats for the loaded papers and a
  // "Load all for full stats" button instead.
  autoLoadAuthorPapers: false,
  // Off by default since 1.1.0: when the Emerging score had too few similar papers on the page it read up to three
  // neighbouring Scholar pages in the background, which adds to a user's Scholar traffic. It now uses OpenAlex instead.
  emergingSampleScholarPages: false,
  showCitationSpike: true,
  showTopDecileLabels: false, // "Top 10% cited" on author-profile rows; opt-in because strong profiles would have it on most rows
  citationSpikeThresholdPct: 50,
  citationSpikeMonths: 6,
  showEmergingScore: true,
  emergingScoreDataSource: "hybrid", // "local" | "openalex" | "hybrid"
  emergingScoreMinCohort: 5,

  // Author profile stats row visibility (top bar)
  authorStatsVisible: {
    filterQ1: true,
    filterAbdc: true,
    filterVhb: true,
    filterFt50: true,
    filterUtd24: true,
    filterAbs4star: true,
    filterCore: true,
    filterClear: true,
    sortToggle: true,
    positionFilters: true,
    papers: true,
    citations: true,
    firstAuthor: true,
    firstAuthorCites: true,
    solo: true,
    soloCites: true,
    coauthors: true,
    collabShape: true,
    drift: true
  },

  // Seen markers on result pages (opened history is kept only in chrome.storage.local)
  showSeenMarkers: true,
  dimOpenedResults: false,

  // Search string translator: show its links in the popup and the Library header (the page itself stays free)
  showSearchTranslator: true
};

// Search string translator: named searches the user saved on its page. Capped at 50 by the page logic.
const SEARCH_TRANSLATOR_KEY = "searchTranslatorSaved";

export async function getTranslatorSearches() {
  try {
    if (!chrome?.storage?.local?.get) return [];
    const { [SEARCH_TRANSLATOR_KEY]: list } = await chrome.storage.local.get({ [SEARCH_TRANSLATOR_KEY]: [] });
    return Array.isArray(list) ? list : [];
  } catch (e) {
    if (isContextInvalidated(e)) return [];
    throw e;
  }
}

/** Read-modify-write under a lock. `fn` gets the current list and returns the next list; the result is stored and returned. */
export async function updateTranslatorSearches(fn) {
  try {
    return await withStorageLock(SEARCH_TRANSLATOR_KEY, async () => {
      const next = fn(await getTranslatorSearches());
      if (!Array.isArray(next)) return await getTranslatorSearches();
      await chrome.storage.local.set({ [SEARCH_TRANSLATOR_KEY]: next });
      return next;
    });
  } catch (e) {
    if (isContextInvalidated(e)) return [];
    throw e;
  }
}

const DEFAULT_LIBRARY_STATE = {
  collections: [],
  savedSearches: [],
  watchedFolders: [],
  activeCollectionId: "",
  activeSavedSearchId: "",
  showDuplicates: false
};

const TRAJECTORY_VENUE_EXPECTED_KEY = "trajectoryVenueExpected";
const LOCAL_COHORT_CACHE_KEY = "localCohortCacheV1";
const LOCAL_COHORT_CACHE_MAX_KEYS = 4000;
const LOCAL_COHORT_CACHE_MAX_SAMPLES = 24;

/**
 * Batch get multiple storage keys in a single call.
 * @param {Object} defaults - Object with keys and default values
 * @returns {Promise<Object>} - Object with all requested keys
 */
export async function batchGetStorage(defaults) {
  try {
    return await chrome.storage.local.get(defaults || {});
  } catch (e) {
    if (isContextInvalidated(e)) return defaults || {};
    throw e;
  }
}

export async function getSettings() {
  try {
    const { settings } = await chrome.storage.local.get({ settings: DEFAULT_SETTINGS });
    return { ...DEFAULT_SETTINGS, ...(settings || {}) };
  } catch (e) {
    if (isContextInvalidated(e)) return { ...DEFAULT_SETTINGS };
    throw e;
  }
}

export async function setSettings(next) {
  try {
    // Read-merge-write under a lock: quick successive toggles must not overwrite each other.
    await withStorageLock("settings", async () => {
      const current = await getSettings();
      const merged = { ...current, ...next };
      if (sameJsonValue(current, merged)) return;
      await chrome.storage.local.set({ settings: merged });
    });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

/**
 * Change settings from their current value: `change(current)` returns the keys to write, or nothing to leave them.
 * The read and the write happen under one lock, for text that is edited rather than replaced. Unlike setSettings,
 * a failure is thrown, so the caller can say the change was not saved.
 */
export async function updateSettings(change) {
  await withStorageLock("settings", async () => {
    const { settings } = await chrome.storage.local.get("settings");
    const next = change({ ...DEFAULT_SETTINGS, ...(settings || {}) });
    if (!next) return;
    // Written on top of what is stored, not of the defaults merged in above: filled-in defaults would read as changed settings.
    const merged = { ...(settings || {}), ...next };
    if (!sameJsonValue(settings || {}, merged)) await chrome.storage.local.set({ settings: merged });
  });
}

export async function getSavedPapers() {
  try {
    const { savedPapers } = await chrome.storage.local.get({ savedPapers: {} });
    return savedPapers || {};
  } catch (e) {
    if (isContextInvalidated(e)) return {};
    throw e;
  }
}

/** The user's own venue list: { name, uploadedAt, entries: [[venue, label], ...] } or null. */
export async function getCustomVenueList() {
  try {
    const { customVenueList } = await chrome.storage.local.get({ customVenueList: null });
    const list = customVenueList;
    return list && Array.isArray(list.entries) && list.entries.length ? list : null;
  } catch (e) {
    if (isContextInvalidated(e)) return null;
    throw e;
  }
}

export async function setCustomVenueList(list) {
  await chrome.storage.local.set({ customVenueList: list });
}

export async function clearCustomVenueList() {
  await chrome.storage.local.remove("customVenueList");
}

export async function getLibraryState() {
  try {
    const { libraryState } = await chrome.storage.local.get({ libraryState: DEFAULT_LIBRARY_STATE });
    return { ...DEFAULT_LIBRARY_STATE, ...(libraryState || {}) };
  } catch (e) {
    if (isContextInvalidated(e)) return { ...DEFAULT_LIBRARY_STATE };
    throw e;
  }
}

export async function setLibraryState(next) {
  try {
    const current = await getLibraryState();
    const merged = { ...current, ...(next || {}) };
    if (sameJsonValue(current, merged)) return;
    await chrome.storage.local.set({ libraryState: merged });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

export async function upsertPaper(paper) {
  if (!paper || !paper.key) throw new Error("paper.key is required");
  try {
    return await withStorageLock("savedPapers", async () => {
      const savedPapers = await getSavedPapers();
      const existing = savedPapers[paper.key];
      const merged = {
        ...existing,
        ...paper,
        key: paper.key,
        savedAt: existing?.savedAt || paper.savedAt || new Date().toISOString(),
        updatedAt: new Date().toISOString()
      };
      savedPapers[paper.key] = merged;
      await chrome.storage.local.set({ savedPapers });
      // A paper saved for the first time is a success the popup's rating card waits for. Local, never throws.
      if (!existing) recordWin().catch(() => {});
      return merged;
    });
  } catch (e) {
    if (isContextInvalidated(e)) return { ...paper, key: paper.key };
    throw e;
  }
}

const WATCH_LISTS_KEY = "watchLists";

/** Raw watch-list state (items, last-seen state, backoff). Callers pass it through normalizeWatchState. */
export async function getWatchLists() {
  try {
    const { [WATCH_LISTS_KEY]: state } = await chrome.storage.local.get({ [WATCH_LISTS_KEY]: null });
    return state || null;
  } catch (e) {
    if (isContextInvalidated(e)) return null;
    throw e;
  }
}

export async function setWatchLists(state) {
  try {
    await chrome.storage.local.set({ [WATCH_LISTS_KEY]: state });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

const LIBRARY_BACKUP_KEY = "libraryImportBackup";

/** The single pre-import (or pre-merge) backup, or null. Shape: { at, reason, summary, savedPapers, libraryState }. */
export async function getLibraryBackup() {
  try {
    const { [LIBRARY_BACKUP_KEY]: backup } = await chrome.storage.local.get({ [LIBRARY_BACKUP_KEY]: null });
    return backup && typeof backup === "object" && backup.savedPapers ? backup : null;
  } catch (e) {
    if (isContextInvalidated(e)) return null;
    throw e;
  }
}

/** Replace the backup with a copy of the current library. Only one backup is kept. */
export async function saveLibraryBackup(reason, summary) {
  try {
    const savedPapers = await getSavedPapers();
    const libraryState = await getLibraryState();
    const backup = { at: new Date().toISOString(), reason: String(reason || "import"), summary: summary || null, savedPapers, libraryState };
    await chrome.storage.local.set({ [LIBRARY_BACKUP_KEY]: backup });
    return backup;
  } catch (e) {
    if (isContextInvalidated(e)) return null;
    throw e;
  }
}

/** Write papers and library state in one call (used by merge-safe import and by undo). */
export async function replaceLibrary(savedPapers, libraryState) {
  try {
    const items = { savedPapers: savedPapers || {} };
    if (libraryState) items.libraryState = { ...DEFAULT_LIBRARY_STATE, ...libraryState };
    await chrome.storage.local.set(items);
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

export async function clearLibraryBackup() {
  try {
    await chrome.storage.local.remove(LIBRARY_BACKUP_KEY);
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

/**
 * Stores citekeys on saved papers in one write. A paper that already has a citekey is never changed
 * (keys must stay stable across exports), and a paper that has been removed is not recreated.
 * @param {Record<string,string>|Map<string,string>} keys storage key -> citekey
 * @returns {Promise<number>} how many papers received a new key
 */
export async function saveCitekeys(keys) {
  try {
    return await withStorageLock("savedPapers", async () => {
      const entries = keys instanceof Map ? [...keys] : Object.entries(keys || {});
      const savedPapers = await getSavedPapers();
      let n = 0;
      for (const [key, citekey] of entries) {
        const p = savedPapers[key];
        if (!p || p.citekey || !citekey) continue;
        p.citekey = String(citekey);
        n++;
      }
      if (n) await chrome.storage.local.set({ savedPapers });
      return n;
    });
  } catch (e) {
    if (isContextInvalidated(e)) return 0;
    throw e;
  }
}

export async function removePaper(key) {
  try {
    return await withStorageLock("savedPapers", async () => {
      const savedPapers = await getSavedPapers();
      if (!savedPapers[key]) return false;
      delete savedPapers[key];
      await chrome.storage.local.set({ savedPapers });
      return true;
    });
  } catch (e) {
    if (isContextInvalidated(e)) return false;
    throw e;
  }
}

export async function getQualityQuartilesIndex() {
  try {
    const { qualityQuartilesIndex, qualityQuartilesMeta } = await chrome.storage.local.get({
      qualityQuartilesIndex: {},
      qualityQuartilesMeta: null
    });
    return { index: qualityQuartilesIndex || {}, meta: qualityQuartilesMeta || null };
  } catch (e) {
    if (isContextInvalidated(e)) return { index: {}, meta: null };
    throw e;
  }
}

export async function setQualityQuartilesIndex(index, meta) {
  try {
    await chrome.storage.local.set({
      qualityQuartilesIndex: index || {},
      qualityQuartilesMeta: meta || null
    });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

export async function clearQualityQuartilesIndex() {
  try {
    await chrome.storage.local.remove(["qualityQuartilesIndex", "qualityQuartilesMeta"]);
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

export async function getQualityJcrIndex() {
  try {
    const { qualityJcrIndex, qualityJcrMeta } = await chrome.storage.local.get({
      qualityJcrIndex: {},
      qualityJcrMeta: null
    });
    return { index: qualityJcrIndex || {}, meta: qualityJcrMeta || null };
  } catch (e) {
    if (isContextInvalidated(e)) return { index: {}, meta: null };
    throw e;
  }
}

export async function setQualityJcrIndex(index, meta) {
  try {
    await chrome.storage.local.set({
      qualityJcrIndex: index || {},
      qualityJcrMeta: meta || null
    });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

export async function clearQualityJcrIndex() {
  try {
    await chrome.storage.local.remove(["qualityJcrIndex", "qualityJcrMeta"]);
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

const READING_QUEUE_KEY = "readingQueue";

/** @typedef {{ id: string, title: string, link: string, searchQuery: string }} ReadingQueueItem */

export async function getReadingQueue() {
  try {
    if (!chrome?.storage?.local?.get) return [];
    const { [READING_QUEUE_KEY]: queue } = await chrome.storage.local.get({ [READING_QUEUE_KEY]: [] });
    return Array.isArray(queue) ? queue : [];
  } catch (e) {
    if (isContextInvalidated(e)) return [];
    throw e;
  }
}

export async function addToReadingQueue(item) {
  if (!item || typeof item.title !== "string" || typeof item.link !== "string") return null;
  try {
    return await withStorageLock(READING_QUEUE_KEY, async () => {
      const queue = await getReadingQueue();
      const entry = {
        id: item.id || `q:${Date.now()}-${Math.random().toString(36).slice(2, 10)}`,
        title: String(item.title).trim() || "Untitled",
        link: String(item.link).trim(),
        searchQuery: String(item.searchQuery || "").trim()
      };
      queue.push(entry);
      await chrome.storage.local.set({ [READING_QUEUE_KEY]: queue });
      return entry;
    });
  } catch (e) {
    if (isContextInvalidated(e)) return null;
    throw e;
  }
}

export async function clearReadingQueue() {
  try {
    await chrome.storage.local.set({ [READING_QUEUE_KEY]: [] });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

const HIDDEN_PAPERS_KEY = "hiddenPapers";
const HIDDEN_VENUES_KEY = "hiddenVenues";
const HIDDEN_AUTHORS_KEY = "hiddenAuthors";

export async function getHiddenPapers() {
  try {
    const { [HIDDEN_PAPERS_KEY]: list } = await chrome.storage.local.get({ [HIDDEN_PAPERS_KEY]: [] });
    return Array.isArray(list) ? list : [];
  } catch (e) {
    if (isContextInvalidated(e)) return [];
    throw e;
  }
}

export async function getHiddenVenues() {
  try {
    const { [HIDDEN_VENUES_KEY]: list } = await chrome.storage.local.get({ [HIDDEN_VENUES_KEY]: [] });
    return Array.isArray(list) ? list : [];
  } catch (e) {
    if (isContextInvalidated(e)) return [];
    throw e;
  }
}

export async function getHiddenAuthors() {
  try {
    const { [HIDDEN_AUTHORS_KEY]: list } = await chrome.storage.local.get({ [HIDDEN_AUTHORS_KEY]: [] });
    return Array.isArray(list) ? list : [];
  } catch (e) {
    if (isContextInvalidated(e)) return [];
    throw e;
  }
}

export async function addHiddenPaper(key) {
  if (!key) return;
  try {
    return await withStorageLock(HIDDEN_PAPERS_KEY, async () => {
      const list = await getHiddenPapers();
      if (list.includes(key)) return;
      list.push(key);
      await chrome.storage.local.set({ [HIDDEN_PAPERS_KEY]: list });
    });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

export async function addHiddenVenue(venueNormalized) {
  if (!venueNormalized) return;
  try {
    return await withStorageLock(HIDDEN_VENUES_KEY, async () => {
      const list = await getHiddenVenues();
      if (list.includes(venueNormalized)) return;
      list.push(venueNormalized);
      await chrome.storage.local.set({ [HIDDEN_VENUES_KEY]: list });
    });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

export async function addHiddenAuthor(authorNormalized) {
  if (!authorNormalized) return;
  try {
    return await withStorageLock(HIDDEN_AUTHORS_KEY, async () => {
      const list = await getHiddenAuthors();
      if (list.includes(authorNormalized)) return;
      list.push(authorNormalized);
      await chrome.storage.local.set({ [HIDDEN_AUTHORS_KEY]: list });
    });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

export async function removeHiddenPaper(key) {
  try {
    return await withStorageLock(HIDDEN_PAPERS_KEY, async () => {
      const list = await getHiddenPapers();
      const next = list.filter((k) => k !== key);
      if (next.length === list.length) return false;
      await chrome.storage.local.set({ [HIDDEN_PAPERS_KEY]: next });
      return true;
    });
  } catch (e) {
    if (isContextInvalidated(e)) return false;
    throw e;
  }
}

export async function removeHiddenVenue(venueNormalized) {
  try {
    return await withStorageLock(HIDDEN_VENUES_KEY, async () => {
      const list = await getHiddenVenues();
      const next = list.filter((v) => v !== venueNormalized);
      if (next.length === list.length) return false;
      await chrome.storage.local.set({ [HIDDEN_VENUES_KEY]: next });
      return true;
    });
  } catch (e) {
    if (isContextInvalidated(e)) return false;
    throw e;
  }
}

export async function removeHiddenAuthor(authorNormalized) {
  try {
    return await withStorageLock(HIDDEN_AUTHORS_KEY, async () => {
      const list = await getHiddenAuthors();
      const next = list.filter((a) => a !== authorNormalized);
      if (next.length === list.length) return false;
      await chrome.storage.local.set({ [HIDDEN_AUTHORS_KEY]: next });
      return true;
    });
  } catch (e) {
    if (isContextInvalidated(e)) return false;
    throw e;
  }
}

export async function clearHiddenPapers() {
  try {
    await chrome.storage.local.set({ [HIDDEN_PAPERS_KEY]: [] });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

export async function clearHiddenVenues() {
  try {
    await chrome.storage.local.set({ [HIDDEN_VENUES_KEY]: [] });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

export async function clearHiddenAuthors() {
  try {
    await chrome.storage.local.set({ [HIDDEN_AUTHORS_KEY]: [] });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

const PAGE_VISIT_CACHE_KEY = "pageVisitCache";
const CITATION_SNAPSHOTS_KEY = "citationSnapshots";

/** Get cache of last visit per page: { [pageKey]: { seenKeys: string[], timestamp: string } } */
export async function getPageVisitCache() {
  try {
    const { [PAGE_VISIT_CACHE_KEY]: cache } = await chrome.storage.local.get({ [PAGE_VISIT_CACHE_KEY]: {} });
    return cache && typeof cache === "object" ? cache : {};
  } catch (e) {
    if (isContextInvalidated(e)) return {};
    throw e;
  }
}

export async function setPageVisitCacheEntry(pageKey, seenKeys, timestamp) {
  try {
    return await withStorageLock(PAGE_VISIT_CACHE_KEY, async () => {
      const cache = await getPageVisitCache();
      const nextEntry = {
        seenKeys: Array.isArray(seenKeys) ? seenKeys : [],
        timestamp: timestamp || new Date().toISOString()
      };
      const existing = cache[pageKey];
      if (existing && existing.timestamp === nextEntry.timestamp && sameStringArray(existing.seenKeys, nextEntry.seenKeys)) {
        return;
      }
      cache[pageKey] = nextEntry;
      const recent = capRecordCount(cache, PAGE_VISIT_CACHE_MAX, (e) => Date.parse(e && e.timestamp) || 0);
      await chrome.storage.local.set({ [PAGE_VISIT_CACHE_KEY]: recent });
    });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

/** Get citation snapshots for spike detection: { [clusterId]: { citations: number, date: string } } */
export async function getCitationSnapshots() {
  try {
    const { [CITATION_SNAPSHOTS_KEY]: snap } = await chrome.storage.local.get({ [CITATION_SNAPSHOTS_KEY]: {} });
    return snap && typeof snap === "object" ? snap : {};
  } catch (e) {
    if (isContextInvalidated(e)) return {};
    throw e;
  }
}

/** Store only the citation-spike baseline (entry.spike), leaving the shared snapshot and its date alone. */
export async function setCitationSpikeBaseline(clusterId, base) {
  if (!clusterId || !base || typeof base.citations !== "number" || !base.date) return;
  try {
    return await withStorageLock(CITATION_SNAPSHOTS_KEY, async () => {
      const snap = await getCitationSnapshots();
      const entry = snap[clusterId];
      if (!entry || typeof entry !== "object" || entry.spike) return;
      snap[clusterId] = { ...entry, spike: { citations: base.citations, date: base.date } };
      await chrome.storage.local.set({ [CITATION_SNAPSHOTS_KEY]: snap });
    });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

// opts.spike: also make this the citation-spike baseline (entry.spike). Other callers carry it forward unchanged.
export async function setCitationSnapshot(clusterId, citations, date, opts = {}) {
  try {
    return await withStorageLock(CITATION_SNAPSHOTS_KEY, async () => {
      const snap = await getCitationSnapshots();
      const entry = snap[clusterId] && typeof snap[clusterId] === "object" ? snap[clusterId] : {};
      const history = Array.isArray(entry.history) ? entry.history.slice() : [];
      if (entry.citations != null && entry.date && history.length === 0) {
        history.push({ citations: Number(entry.citations), date: entry.date });
      }
      const next = { citations: Number(citations), date: date || new Date().toISOString() };
      const last = history[history.length - 1];
      if (!last || last.citations !== next.citations || last.date !== next.date) {
        history.push(next);
      }
      const trimmed = history.slice(-3);
      const nextEntry = { citations: next.citations, date: next.date, history: trimmed };
      const spike = opts && opts.spike ? next : entry.spike;
      if (spike) nextEntry.spike = spike;
      if (sameJsonValue(entry, nextEntry)) return;
      snap[clusterId] = nextEntry;
      const recent = capRecordCount(snap, CITATION_SNAPSHOTS_MAX, (e) => Date.parse(e && e.date) || 0);
      await chrome.storage.local.set({ [CITATION_SNAPSHOTS_KEY]: recent });
    });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

/** Get cached expected citation benchmarks by venue/year. */
export async function getTrajectoryVenueExpectedCache() {
  try {
    const { [TRAJECTORY_VENUE_EXPECTED_KEY]: cache } = await chrome.storage.local.get({
      [TRAJECTORY_VENUE_EXPECTED_KEY]: {}
    });
    return cache && typeof cache === "object" ? cache : {};
  } catch (e) {
    if (isContextInvalidated(e)) return {};
    throw e;
  }
}

export async function setTrajectoryVenueExpectedCache(cache) {
  try {
    const payload = cache && typeof cache === "object" ? cache : {};
    await chrome.storage.local.set({ [TRAJECTORY_VENUE_EXPECTED_KEY]: payload });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

function normalizeLocalCohortSample(sample) {
  if (!sample || typeof sample !== "object") return null;
  const id = String(sample.id || "").trim();
  const citations = Number(sample.citations);
  const citesPerYear = Number(sample.citesPerYear);
  if (!id || !Number.isFinite(citations) || citations < 0) return null;
  return {
    id,
    citations,
    citesPerYear: Number.isFinite(citesPerYear) && citesPerYear >= 0 ? citesPerYear : null,
    observedAt: Number(sample.observedAt) || 0
  };
}

function pruneLocalCohortCache(cache) {
  if (!cache || typeof cache !== "object") return {};
  const entries = Object.entries(cache).map(([key, entry]) => {
    const rawSamples = Array.isArray(entry?.samples) ? entry.samples : [];
    const sampleMap = new Map();
    for (const rawSample of rawSamples) {
      const sample = normalizeLocalCohortSample(rawSample);
      if (!sample) continue;
      const existing = sampleMap.get(sample.id);
      if (!existing || sample.observedAt >= existing.observedAt) {
        sampleMap.set(sample.id, sample);
      }
    }
    const samples = Array.from(sampleMap.values())
      .sort((a, b) => (b.observedAt || 0) - (a.observedAt || 0))
      .slice(0, LOCAL_COHORT_CACHE_MAX_SAMPLES);
    const updatedAt = Number(entry?.updatedAt) || samples.reduce((acc, sample) => Math.max(acc, sample.observedAt || 0), 0);
    return {
      key,
      updatedAt,
      entry: {
        samples,
        updatedAt
      }
    };
  }).filter((entry) => entry.entry.samples.length > 0);
  if (entries.length <= LOCAL_COHORT_CACHE_MAX_KEYS) {
    return Object.fromEntries(entries.map((entry) => [entry.key, entry.entry]));
  }
  entries.sort((a, b) => b.updatedAt - a.updatedAt);
  return Object.fromEntries(entries.slice(0, LOCAL_COHORT_CACHE_MAX_KEYS).map((entry) => [entry.key, entry.entry]));
}

export async function getLocalCohortCache() {
  try {
    const { [LOCAL_COHORT_CACHE_KEY]: cache } = await chrome.storage.local.get({
      [LOCAL_COHORT_CACHE_KEY]: {}
    });
    return cache && typeof cache === "object" ? cache : {};
  } catch (e) {
    if (isContextInvalidated(e)) return {};
    throw e;
  }
}

export async function setLocalCohortCache(cache) {
  try {
    const pruned = pruneLocalCohortCache(cache || {});
    await chrome.storage.local.set({ [LOCAL_COHORT_CACHE_KEY]: pruned });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

const AUTHOR_HINDEX_SNAPSHOTS_KEY = "authorHIndexSnapshots";
const HINDEX_SNAPSHOT_MAX_AGE_MONTHS = 24;

/** Get h-index history per author profile: { [profileUrl]: [ { date: string, hIndex: number }, ... ] } */
export async function getAuthorHIndexSnapshots() {
  try {
    const { [AUTHOR_HINDEX_SNAPSHOTS_KEY]: data } = await chrome.storage.local.get({
      [AUTHOR_HINDEX_SNAPSHOTS_KEY]: {}
    });
    return data && typeof data === "object" ? data : {};
  } catch (e) {
    if (isContextInvalidated(e)) return {};
    throw e;
  }
}

/** Append one snapshot and prune to last N months */
export async function setAuthorHIndexSnapshot(profileUrl, hIndex) {
  if (!profileUrl || typeof hIndex !== "number") return;
  try {
    return await withStorageLock(AUTHOR_HINDEX_SNAPSHOTS_KEY, async () => {
      const data = await getAuthorHIndexSnapshots();
      const list = Array.isArray(data[profileUrl]) ? data[profileUrl] : [];
      const now = new Date();
      const cutoff = new Date(now.getFullYear(), now.getMonth() - HINDEX_SNAPSHOT_MAX_AGE_MONTHS, 1).toISOString();
      list.push({ date: now.toISOString(), hIndex });
      const pruned = list.filter((e) => e.date >= cutoff).slice(-50);
      data[profileUrl] = pruned;
      const recent = capRecordCount(data, AUTHOR_HINDEX_PROFILES_MAX, (list) => (Array.isArray(list) && list.length ? Date.parse(list[list.length - 1].date) || 0 : 0));
      await chrome.storage.local.set({ [AUTHOR_HINDEX_SNAPSHOTS_KEY]: recent });
    });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

// External signals (Crossref/OpenCitations/DataCite) cache
const EXTERNAL_SIGNAL_CACHE_KEY = "externalSignalCacheV1";
const EXTERNAL_SIGNAL_CACHE_MAX = 1500;

function pruneExternalSignalCache(cache) {
  if (!cache || typeof cache !== "object") return {};
  const entries = Object.entries(cache).map(([doi, data]) => {
    const providers = data && typeof data === "object" ? Object.values(data) : [];
    const latest = providers.reduce((acc, item) => Math.max(acc, Number(item?.ts) || 0), 0);
    return { doi, latest };
  });
  if (entries.length <= EXTERNAL_SIGNAL_CACHE_MAX) return cache;
  entries.sort((a, b) => b.latest - a.latest);
  const keep = new Set(entries.slice(0, EXTERNAL_SIGNAL_CACHE_MAX).map((e) => e.doi));
  const out = {};
  for (const [doi, data] of Object.entries(cache)) {
    if (keep.has(doi)) out[doi] = data;
  }
  return out;
}

export async function getExternalSignalCache() {
  try {
    const { [EXTERNAL_SIGNAL_CACHE_KEY]: data } = await chrome.storage.local.get({
      [EXTERNAL_SIGNAL_CACHE_KEY]: {}
    });
    return data && typeof data === "object" ? data : {};
  } catch (e) {
    if (isContextInvalidated(e)) return {};
    throw e;
  }
}

// The longest per-provider TTL in content.js (ROR, 180 days). Older entries are never read again, so they are dropped.
const EXTERNAL_SIGNAL_MAX_AGE_MS = 180 * 24 * 60 * 60 * 1000;

/**
 * Merge this tab's lookups into what is stored. Each Scholar tab keeps its own copy of the cache and used to write
 * the whole copy back, so two open tabs overwrote each other's lookups and the APIs were asked again. For every DOI
 * and provider the newer entry wins; entries past the longest TTL are dropped.
 */
export function mergeExternalSignalCaches(stored, local, now = Date.now()) {
  const out = {};
  for (const source of [stored, local]) {
    if (!source || typeof source !== "object") continue;
    for (const [key, providers] of Object.entries(source)) {
      if (!providers || typeof providers !== "object") continue;
      for (const [provider, entry] of Object.entries(providers)) {
        const ts = Number(entry?.ts) || 0;
        if (!ts || now - ts > EXTERNAL_SIGNAL_MAX_AGE_MS) continue;
        const have = out[key]?.[provider];
        if (have && (Number(have.ts) || 0) >= ts) continue;
        (out[key] ||= {})[provider] = entry;
      }
    }
  }
  return out;
}

export async function setExternalSignalCache(cache) {
  try {
    return await withStorageLock(EXTERNAL_SIGNAL_CACHE_KEY, async () => {
      const { [EXTERNAL_SIGNAL_CACHE_KEY]: stored } = await chrome.storage.local.get({ [EXTERNAL_SIGNAL_CACHE_KEY]: {} });
      const merged = pruneExternalSignalCache(mergeExternalSignalCaches(stored, cache || {}));
      await chrome.storage.local.set({ [EXTERNAL_SIGNAL_CACHE_KEY]: merged });
      return merged;
    });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

/**
 * Generic get/set for keyed map storage (e.g., per-author-ID settings).
 * Each map is stored as { [storageKey]: { [entryKey]: value, ... } }.
 */
export async function getStorageMapEntry(storageKey, entryKey, defaults) {
  try {
    const stored = await chrome.storage.local.get({ [storageKey]: {} });
    const map = stored[storageKey] || {};
    const entry = map[entryKey] || {};
    return defaults ? { ...defaults, ...entry } : entry;
  } catch (e) {
    if (isContextInvalidated(e)) return defaults ? { ...defaults } : {};
    throw e;
  }
}

export async function setStorageMapEntry(storageKey, entryKey, value) {
  try {
    return await withStorageLock(storageKey, async () => {
      const stored = await chrome.storage.local.get({ [storageKey]: {} });
      const map = stored[storageKey] || {};
      map[entryKey] = value;
      await chrome.storage.local.set({ [storageKey]: map });
    });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

export async function getStorageMap(storageKey) {
  try {
    const stored = await chrome.storage.local.get({ [storageKey]: {} });
    return stored[storageKey] || {};
  } catch (e) {
    if (isContextInvalidated(e)) return {};
    throw e;
  }
}

export async function setStorageMap(storageKey, map) {
  try {
    await chrome.storage.local.set({ [storageKey]: map || {} });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

export async function removeStorageKeys(...keys) {
  try {
    await chrome.storage.local.remove(keys);
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

export async function setStorageValue(key, value) {
  try {
    await chrome.storage.local.set({ [key]: value });
  } catch (e) {
    if (isContextInvalidated(e)) return;
    throw e;
  }
}

export async function getStorageValue(key, defaultValue) {
  try {
    const result = await chrome.storage.local.get({ [key]: defaultValue });
    return result[key] ?? defaultValue;
  } catch (e) {
    if (isContextInvalidated(e)) return defaultValue;
    throw e;
  }
}

export function csvToTags(csv) {
  return String(csv || "")
    .split(",")
    .map((t) => t.trim())
    .filter(Boolean);
}

export function uniqTags(tags) {
  const seen = new Set();
  const out = [];
  for (const t of tags || []) {
    const k = String(t || "").trim();
    if (!k) continue;
    const lk = k.toLowerCase();
    if (seen.has(lk)) continue;
    seen.add(lk);
    out.push(k);
  }
  return out;
}

// ── Claim a time slot, undo it when the work fails ───────────────────────────
// claim() marks the slot used (so other tabs skip it), run() does the work. If run() throws or answers
// { ok: false }, restore() puts the previous value back so the next try is not locked out for the whole period.
export async function runWithSlotClaim({ claim, restore, run }) {
  await claim();
  let res;
  try {
    res = await run();
  } catch (err) {
    await restore();
    throw err;
  }
  if (!res || res.ok !== true) await restore();
  return res;
}

// ── PDF smart-rename metadata ────────────────────────────────────────────────
// url -> { author, year, title, t } in chrome.storage.session, read by the worker's onDeterminingFilename.
// Every Scholar tab adds its own results here; replacing the map would drop the other tabs' PDFs.
export const PDF_METADATA_MAX = 500;
export function mergePdfMetadata(existing, incoming, now = Date.now(), max = PDF_METADATA_MAX) {
  const merged = {};
  const base = existing && typeof existing === "object" && !Array.isArray(existing) ? existing : {};
  for (const [url, meta] of Object.entries(base)) {
    if (meta && typeof meta === "object") merged[url] = meta;
  }
  for (const [url, meta] of Object.entries(incoming && typeof incoming === "object" ? incoming : {})) {
    if (meta && typeof meta === "object") merged[url] = { ...meta, t: now };
  }
  const keep = Object.entries(merged)
    .sort((a, b) => (Number(b[1].t) || 0) - (Number(a[1].t) || 0))
    .slice(0, max);
  return Object.fromEntries(keep);
}
export async function addPdfMetadata(incoming) {
  const session = typeof chrome !== "undefined" ? chrome.storage?.session : null;
  if (!session?.get || !session?.set) return;
  try {
    await withStorageLock("pdfUrlToMetadata", async () => {
      const st = await session.get("pdfUrlToMetadata");
      await session.set({ pdfUrlToMetadata: mergePdfMetadata(st?.pdfUrlToMetadata, incoming) });
    });
  } catch {
    // Context invalidated or quota: the next page load tries again.
  }
}
