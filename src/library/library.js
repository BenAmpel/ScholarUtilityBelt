import { buildBibTeXEntry, csvCell } from "../common/bibtex.js";
import { fetchDataText } from "../common/gzip-fetch.js";
import { safeHref } from "../common/scholar-links.js";
import {
  csvToTags,
  getLibraryState,
  getQualityJcrIndex,
  getQualityQuartilesIndex,
  getSavedPapers,
  getSettings,
  getStorageMap,
  removePaper,
  saveCitekeys,
  setLibraryState,
  uniqTags,
  upsertPaper
} from "../common/storage.js";
import { initLatexLink, initPromoCard } from "../common/promo-card.js";
import { initRatingPrompt } from "../common/rating-prompt.js";
import { initAskPanel, isPicked, setPicked } from "./ask-panel.js";
import { describeImportSummary, paperFingerprint } from "../common/library-merge.js";
import { buildLibraryExport, importLibraryPayload, LIBRARY_EXPORT_NOTE, parseLibraryFileText, undoLastImport } from "../common/library-import.js";
import { getLibraryBackup } from "../common/storage.js";
import { applyPageTheme, normalizeThemeChoice, watchPageTheme } from "../common/theme.js";
import { initLibraryTools, showSimilar } from "./library-tools.js";
import { isPaperRetracted } from "./retraction-label.js";
import { CACHE_KEY as INTEGRITY_CACHE_KEY } from "../common/integrity-check.js";
import { bloomHasDoi, loadRetractionBloom } from "../content/data-loader.js";
import { parseAuthors as parseAuthorsShared, toRecord } from "../common/export-model.js";
import { createExportUi, downloadText } from "./export-ui.js";
import { initLatexDialog, initRefListDialog } from "./export-dialogs.js";
import { formatReference } from "../common/reference-list.js";
import {
  compileQualityIndex,
  extractVenueFromAuthorsVenue,
  normalizeVenueName,
  qualityBadgesForVenue,
  badgeLabel
} from "../common/quality.js";

function el(id) {
  return document.getElementById(id);
}

function clearNode(node) {
  if (node) node.textContent = "";
}

function appendTextEl(parent, tag, text, className = "") {
  const node = document.createElement(tag);
  if (className) node.className = className;
  node.textContent = text == null ? "" : String(text);
  parent.appendChild(node);
  return node;
}

function appendChip(parent, className, text) {
  const chip = document.createElement("span");
  chip.className = className;
  chip.textContent = text == null ? "" : String(text);
  parent.appendChild(chip);
  return chip;
}

function appendFooterPart(parent, text) {
  if (!text) return;
  if (parent.childNodes.length > 0) parent.appendChild(document.createTextNode(" | "));
  parent.appendChild(document.createTextNode(String(text)));
}

function renderFooter(node, parts) {
  clearNode(node);
  parts.forEach((part) => {
    if (!part) return;
    if (typeof part === "string") appendFooterPart(node, part);
    else if (part instanceof Node) {
      if (node.childNodes.length > 0) node.appendChild(document.createTextNode(" | "));
      node.appendChild(part);
    }
  });
}

function fmtDate(iso) {
  if (!iso) return "";
  try {
    return new Date(iso).toLocaleString();
  } catch {
    return String(iso);
  }
}

function normalize(s) {
  return String(s || "").toLowerCase();
}

function hashString(str) {
  let h = 0;
  for (let i = 0; i < str.length; i++) {
    h = (h << 5) - h + str.charCodeAt(i);
    h |= 0;
  }
  return Math.abs(h).toString(36);
}

const parseAuthors = parseAuthorsShared;

function lastName(author) {
  const parts = String(author || "").trim().split(/\s+/);
  return parts.length ? parts[parts.length - 1] : "Unknown";
}

function formatInText(p) {
  const authors = parseAuthors(p.authorsVenue);
  const first = authors[0] || "Unknown";
  const year = p.year || "n.d.";
  if (authors.length > 2) return `(${lastName(first)} et al., ${year})`;
  if (authors.length === 2) return `(${lastName(first)} & ${lastName(authors[1])}, ${year})`;
  return `(${lastName(first)}, ${year})`;
}

function formatApa(p) {
  const authors = parseAuthors(p.authorsVenue);
  const authorStr = authors.length ? authors.join(", ") : "Unknown";
  const year = p.year || "n.d.";
  const venue = p.venue || extractVenueFromAuthorsVenue(p.authorsVenue) || "";
  return `${authorStr} (${year}). ${p.title || "Untitled"}. ${venue}.`;
}

function formatMla(p) {
  const authors = parseAuthors(p.authorsVenue);
  const authorStr = authors.length ? authors.join(", ") : "Unknown";
  const year = p.year || "n.d.";
  const venue = p.venue || extractVenueFromAuthorsVenue(p.authorsVenue) || "";
  return `${authorStr}. "${p.title || "Untitled"}." ${venue}, ${year}.`;
}

function formatChicago(p) {
  const authors = parseAuthors(p.authorsVenue);
  const authorStr = authors.length ? authors.join(", ") : "Unknown";
  const year = p.year || "n.d.";
  const venue = p.venue || extractVenueFromAuthorsVenue(p.authorsVenue) || "";
  return `${authorStr}. "${p.title || "Untitled"}." ${venue} (${year}).`;
}

function formatBibTeX(p) {
  const authors = parseAuthors(p.authorsVenue);
  const key = `${lastName(authors[0] || "key")}${p.year || ""}${hashString(p.title || "")}`.slice(0, 30);
  return buildBibTeXEntry({
    key,
    title: p.title,
    authors,
    year: p.year,
    venue: p.venue || extractVenueFromAuthorsVenue(p.authorsVenue) || "",
    doi: p.doi,
    url: p.url,
    tags: p.tags,
    abstract: p.abstract
  });
}

function formatRIS(p) {
  const authors = parseAuthors(p.authorsVenue);
  const lines = [
    "TY  - JOUR",
    `TI  - ${p.title || ""}`,
    ...authors.map((a) => `AU  - ${a}`),
    `PY  - ${p.year || ""}`,
    p.doi ? `DO  - ${p.doi}` : "",
    p.url ? `UR  - ${p.url}` : "",
    "ER  -"
  ].filter(Boolean);
  return lines.join("\n");
}

function escapeCsvField(val) {
  return csvCell(val);
}

function buildCsvExport(papers) {
  const header = ["title", "authors", "year", "venue", "citationCount", "url"];
  const rows = [header.join(",")];
  for (const p of papers) {
    const authors = parseAuthors(p.authorsVenue).join("; ");
    const venue = p.venue || extractVenueFromAuthorsVenue(p.authorsVenue) || "";
    rows.push([
      escapeCsvField(p.title || ""),
      escapeCsvField(authors),
      escapeCsvField(p.year || ""),
      escapeCsvField(venue),
      escapeCsvField(p.citations || 0),
      escapeCsvField(p.url || "")
    ].join(","));
  }
  return rows.join("\n");
}

function buildBibtexExport(papers) {
  return papers.map((p) => {
    if (p.bibtex) return p.bibtex;
    return formatBibTeX(p);
  }).join("\n\n");
}

async function copyText(txt) {
  try {
    await navigator.clipboard.writeText(txt);
  } catch {
    const ta = document.createElement("textarea");
    ta.value = txt;
    document.body.appendChild(ta);
    ta.select();
    document.execCommand("copy");
    ta.remove();
  }
}

let qualityState = null;
let exportUi = null;
let impactIndexCache = null;
let libraryState = null;
let activePdfKey = null;
let pendingLocalOpenKey = null;
let pendingFolderScanId = null;
let lastAppliedSearchId = null;
let pdfSummaryTimer = null;
let pdfObjectUrl = null;

function normalizeLibraryState(state) {
  return {
    collections: Array.isArray(state?.collections) ? state.collections : [],
    savedSearches: Array.isArray(state?.savedSearches) ? state.savedSearches : [],
    watchedFolders: Array.isArray(state?.watchedFolders) ? state.watchedFolders : [],
    activeCollectionId: state?.activeCollectionId || "",
    activeSavedSearchId: state?.activeSavedSearchId || "",
    showDuplicates: !!state?.showDuplicates
  };
}

async function loadLibraryState() {
  if (libraryState) return libraryState;
  const stored = await getLibraryState();
  libraryState = normalizeLibraryState(stored);
  return libraryState;
}

async function saveLibraryState(next) {
  libraryState = normalizeLibraryState({ ...libraryState, ...(next || {}) });
  await setLibraryState(libraryState);
}

async function loadImpactIndex() {
  if (impactIndexCache) return impactIndexCache;
  const map = new Map();
  try {
    const text = await fetchDataText("src/data/journal_impact_2024.csv.gz");
    for (const line of (text || "").split(/\r?\n/)) {
      if (!line || /^\s*Journal\s*Name\s*,/i.test(line)) continue;
      const idx = line.lastIndexOf(",");
      if (idx <= 0 || idx >= line.length - 1) continue;
      const name = line.slice(0, idx).trim().replace(/^"|"$/g, "");
      const raw = line.slice(idx + 1).trim();
      const val = parseFloat(String(raw || "").replace(/[^0-9.]/g, ""));
      if (!name || !Number.isFinite(val) || val <= 0) continue;
      const n = normalizeVenueName(name);
      if (n) map.set(n, val);
    }
  } catch (_) {
    // ignore
  }
  impactIndexCache = map;
  return map;
}

async function ensureQualityState() {
  if (qualityState) return qualityState;
  const [s, quartiles, jcr, impactIndex] = await Promise.all([
    getSettings(),
    getQualityQuartilesIndex(),
    getQualityJcrIndex(),
    loadImpactIndex()
  ]);
  qualityState = {
    show: !!s.showQualityBadges,
    qIndex: compileQualityIndex(s, {
      quartilesIndex: quartiles.index || {},
      quartilesMeta: quartiles.meta,
      jcrIndex: jcr.index || {},
      impactIndex
    }),
    quartilesMeta: quartiles.meta || null
  };
  return qualityState;
}

function matchesQuery(p, q, collectionNames) {
  if (!q) return true;
  const pdfNotes = p.pdfNotes || {};
  const highlights = Array.isArray(pdfNotes.highlights) ? pdfNotes.highlights.map((h) => `${h.quote || ""} ${h.note || ""}`) : [];
  const hay = [
    p.title,
    p.authorsVenue,
    (p.tags || []).join(" "),
    p.notes,
    pdfNotes.summary,
    highlights.join(" "),
    (collectionNames || []).join(" "),
    p.localFile?.name,
    p.localFile?.relativePath
  ]
    .map(normalize)
    .join("\n");
  return hay.includes(q);
}

function compareBy(sortKey, a, b) {
  if (sortKey === "year") return (b.year || 0) - (a.year || 0);
  if (sortKey === "title") return String(a.title || "").localeCompare(String(b.title || ""));
  if (sortKey === "citations") return (b.citations || 0) - (a.citations || 0);
  return String(b.savedAt || "").localeCompare(String(a.savedAt || ""));
}

function collectionMap(state) {
  const map = new Map();
  (state.collections || []).forEach((c) => map.set(c.id, c));
  return map;
}

function applySavedSearch(state, search) {
  if (!search) return;
  el("q").value = search.query || "";
  el("tagFilter").value = (search.tags || []).join(", ");
  el("sort").value = search.sort || "savedAt";
  state.activeCollectionId = search.collectionId || "";
  state.activeSavedSearchId = search.id || "";
}

function computeDuplicateGroups(items) {
  const map = new Map();
  items.forEach((p) => {
    const fp = paperFingerprint(p);
    if (!fp) return;
    if (!map.has(fp)) map.set(fp, []);
    map.get(fp).push(p);
  });
  return Array.from(map.entries())
    .map(([fp, list]) => ({ fp, list }))
    .filter((g) => g.list.length > 1);
}

function renderActiveFilters(state, collectionName) {
  const filters = [];
  const qVal = normalize(el("q").value);
  const tagVal = el("tagFilter").value.trim();
  if (qVal) filters.push({ label: `Query: ${qVal}`, clear: () => { el("q").value = ""; render(); } });
  if (tagVal) filters.push({ label: `Tags: ${tagVal}`, clear: () => { el("tagFilter").value = ""; render(); } });
  if (collectionName) filters.push({ label: `Collection: ${collectionName}`, clear: () => { saveLibraryState({ activeCollectionId: "" }); render(); } });
  if (state.activeSavedSearchId) {
    filters.push({
      label: "Saved search",
      clear: () => {
        saveLibraryState({ activeSavedSearchId: "" });
        render();
      }
    });
  }
  const host = el("activeFilters");
  host.textContent = "";
  filters.forEach((f) => {
    const chip = document.createElement("span");
    chip.className = "filter-chip";
    chip.textContent = f.label;
    const btn = document.createElement("button");
    btn.textContent = "×";
    btn.addEventListener("click", (e) => {
      e.stopPropagation();
      f.clear();
    });
    chip.appendChild(btn);
    host.appendChild(chip);
  });
}

// Track the element that triggered the modal so we can restore focus on close
const _modalOpeners = {};

function openModal(id) {
  _modalOpeners[id] = document.activeElement;
  const modalEl = el(id);
  modalEl.classList.add("open");
  // Move focus into the modal panel
  const firstFocusable = modalEl.querySelector(
    'button:not([disabled]), [href], input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])'
  );
  if (firstFocusable) firstFocusable.focus();
}

function closeModal(id) {
  el(id).classList.remove("open");
  if (id === "pdfModal" && pdfObjectUrl) {
    try { URL.revokeObjectURL(pdfObjectUrl); } catch (_) {}
    pdfObjectUrl = null;
  }
  if (id === "pdfModal") {
    activePdfKey = null;
  }
  // Restore focus to the trigger element
  if (_modalOpeners[id] && typeof _modalOpeners[id].focus === "function") {
    _modalOpeners[id].focus();
    delete _modalOpeners[id];
  }
}

// Trap focus inside open modals and close on Escape
document.addEventListener("keydown", (e) => {
  const openModal = document.querySelector(".modal.open");
  if (!openModal) return;
  if (e.key === "Escape") {
    openModal.classList.remove("open");
    const id = openModal.id;
    if (_modalOpeners[id] && typeof _modalOpeners[id].focus === "function") {
      _modalOpeners[id].focus();
      delete _modalOpeners[id];
    }
    return;
  }
  if (e.key === "Tab") {
    const focusable = Array.from(openModal.querySelectorAll(
      'button:not([disabled]), [href], input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])'
    )).filter(el => !el.closest(".modal-backdrop"));
    if (!focusable.length) return;
    const first = focusable[0];
    const last = focusable[focusable.length - 1];
    if (e.shiftKey) {
      if (document.activeElement === first) { e.preventDefault(); last.focus(); }
    } else {
      if (document.activeElement === last) { e.preventDefault(); first.focus(); }
    }
  }
});

function buildCiteMenu(paper) {
  const opts = [
    { id: "intext", label: "In-text", value: formatInText(paper) },
    { id: "apa", label: "APA", value: formatApa(paper) },
    { id: "mla", label: "MLA", value: formatMla(paper) },
    { id: "chicago", label: "Chicago", value: formatChicago(paper) },
    { id: "bib", label: "BibTeX", value: formatBibTeX(paper) },
    { id: "ris", label: "RIS", value: formatRIS(paper) }
  ];
  return opts.map((opt) => `<button class="cite-chip" data-cite="${opt.id}" data-value="${encodeURIComponent(opt.value)}">${opt.label}</button>`).join("");
}

async function openPdfReader(paper) {
  if (!paper) return;
  activePdfKey = paper.key;
  el("pdfModalTitle").textContent = paper.title || "PDF reader";
  el("pdfSummary").value = paper.pdfNotes?.summary || "";
  renderPdfHighlights(paper);
  const frame = el("pdfFrame");
  frame.src = "";
  if (paper.pdfUrl) {
    frame.src = paper.pdfUrl;
  }
  openModal("pdfModal");
}

function renderPdfHighlights(paper) {
  const list = el("pdfHighlightList");
  list.textContent = "";
  const highlights = Array.isArray(paper.pdfNotes?.highlights) ? paper.pdfNotes.highlights : [];
  if (!highlights.length) {
    const empty = document.createElement("div");
    empty.className = "panel-empty";
    empty.textContent = "No highlights yet.";
    list.appendChild(empty);
    return;
  }
  highlights.forEach((h, idx) => {
    const item = document.createElement("div");
    item.className = "pdf-highlight-item";
    appendTextEl(item, "div", h.quote || "");
    appendTextEl(item, "small", `p.${h.page || "?"} · ${h.note || ""}`);
    const btn = document.createElement("button");
    btn.className = "btn";
    btn.textContent = "Remove";
    btn.addEventListener("click", async () => {
      const saved = await getSavedPapers();
      const p = saved[activePdfKey];
      if (!p) return;
      p.pdfNotes = p.pdfNotes || {};
      p.pdfNotes.highlights = Array.isArray(p.pdfNotes.highlights) ? p.pdfNotes.highlights : [];
      p.pdfNotes.highlights.splice(idx, 1);
      await upsertPaper(p);
      render();
      renderPdfHighlights(p);
    });
    item.appendChild(btn);
    list.appendChild(item);
  });
}

async function handlePdfSummaryInput() {
  if (!activePdfKey) return;
  const saved = await getSavedPapers();
  const p = saved[activePdfKey];
  if (!p) return;
  p.pdfNotes = p.pdfNotes || {};
  p.pdfNotes.summary = el("pdfSummary").value;
  await upsertPaper(p);
}

async function addPdfHighlight() {
  if (!activePdfKey) return;
  const quote = el("pdfHighlightQuote").value.trim();
  if (!quote) return;
  const page = el("pdfHighlightPage").value.trim();
  const note = el("pdfHighlightNote").value.trim();
  const saved = await getSavedPapers();
  const p = saved[activePdfKey];
  if (!p) return;
  p.pdfNotes = p.pdfNotes || {};
  p.pdfNotes.highlights = Array.isArray(p.pdfNotes.highlights) ? p.pdfNotes.highlights : [];
  p.pdfNotes.highlights.push({ quote, page, note, createdAt: new Date().toISOString() });
  await upsertPaper(p);
  el("pdfHighlightPage").value = "";
  el("pdfHighlightQuote").value = "";
  el("pdfHighlightNote").value = "";
  render();
  renderPdfHighlights(p);
}

async function openLocalPdf(paper) {
  if (!paper) return;
  pendingLocalOpenKey = paper.key;
  el("localPdfPicker").click();
}

async function handleLocalPdfSelection(file) {
  if (!file || !pendingLocalOpenKey) return;
  const url = URL.createObjectURL(file);
  if (activePdfKey === pendingLocalOpenKey) {
    if (pdfObjectUrl) {
      try { URL.revokeObjectURL(pdfObjectUrl); } catch (_) {}
    }
    pdfObjectUrl = url;
    el("pdfFrame").src = url;
  } else {
    window.open(url, "_blank", "noreferrer");
  }
  pendingLocalOpenKey = null;
}

async function handleFolderSelection(files) {
  const state = await loadLibraryState();
  if (!files || !files.length) return;
  const root = files[0].webkitRelativePath.split("/")[0] || "Folder";
  const folderId = pendingFolderScanId || `folder_${hashString(root)}`;
  const existing = state.watchedFolders.find((f) => f.id === folderId);
  const pdfFiles = Array.from(files).filter((f) => /\.pdf$/i.test(f.name));
  const entries = pdfFiles.map((f) => ({
    name: f.name,
    relativePath: f.webkitRelativePath,
    size: f.size,
    lastModified: f.lastModified
  }));
  const prev = new Set((existing?.files || []).map((f) => f.relativePath));
  const newOnes = entries.filter((e) => !prev.has(e.relativePath));
  if (newOnes.length) {
    for (const nf of newOnes) {
      const key = `local_${hashString(`${folderId}_${nf.relativePath}_${nf.size}`)}`;
      await upsertPaper({
        key,
        title: nf.name.replace(/\.pdf$/i, "").replace(/[_-]+/g, " ").trim(),
        authorsVenue: "Local PDF",
        year: "",
        pdfUrl: "",
        localFile: { folderId, ...nf },
        savedAt: new Date().toISOString()
      });
    }
  }
  const nextFolders = (state.watchedFolders || []).filter((f) => f.id !== folderId);
  nextFolders.push({
    id: folderId,
    name: root,
    lastScan: new Date().toISOString(),
    files: entries
  });
  pendingFolderScanId = null;
  await saveLibraryState({ watchedFolders: nextFolders });
  render();
}

async function renderSidebar(state, items) {
  const colList = el("collectionList");
  const searchList = el("savedSearchList");
  const folderList = el("folderList");
  const colCounts = new Map();
  items.forEach((p) => {
    (p.collections || []).forEach((id) => {
      colCounts.set(id, (colCounts.get(id) || 0) + 1);
    });
  });

  colList.textContent = "";
  if (!state.collections.length) {
    const empty = document.createElement("div");
    empty.className = "panel-empty";
    empty.textContent = "No collections yet.";
    colList.appendChild(empty);
  }
  state.collections.forEach((c) => {
    const row = document.createElement("div");
    row.className = `panel-item ${state.activeCollectionId === c.id ? "active" : ""}`;
    appendTextEl(row, "span", c.name || "");
    appendTextEl(row, "small", String(colCounts.get(c.id) || 0));
    row.addEventListener("click", async () => {
      await saveLibraryState({
        activeCollectionId: state.activeCollectionId === c.id ? "" : c.id,
        activeSavedSearchId: ""
      });
      render();
    });
    row.addEventListener("contextmenu", async (e) => {
      e.preventDefault();
      const next = window.prompt("Rename collection", c.name);
      if (next === null) return;
      const updated = state.collections.map((col) => (col.id === c.id ? { ...col, name: next } : col));
      await saveLibraryState({ collections: updated });
      render();
    });
    colList.appendChild(row);
  });

  searchList.textContent = "";
  if (!state.savedSearches.length) {
    const empty = document.createElement("div");
    empty.className = "panel-empty";
    empty.textContent = "No saved searches.";
    searchList.appendChild(empty);
  }
  state.savedSearches.forEach((s) => {
    const row = document.createElement("div");
    row.className = `panel-item ${state.activeSavedSearchId === s.id ? "active" : ""}`;
    appendTextEl(row, "span", s.name || "");
    appendTextEl(row, "small", s.query ? s.query.slice(0, 12) : "");
    row.addEventListener("click", async () => {
      applySavedSearch(state, s);
      await saveLibraryState({ activeSavedSearchId: s.id, activeCollectionId: s.collectionId || "" });
      render();
    });
    row.addEventListener("contextmenu", async (e) => {
      e.preventDefault();
      const updated = state.savedSearches.filter((ss) => ss.id !== s.id);
      await saveLibraryState({ savedSearches: updated, activeSavedSearchId: "" });
      render();
    });
    searchList.appendChild(row);
  });

  folderList.textContent = "";
  if (!state.watchedFolders.length) {
    const empty = document.createElement("div");
    empty.className = "panel-empty";
    empty.textContent = "No watched folders.";
    folderList.appendChild(empty);
  }
  state.watchedFolders.forEach((f) => {
    const row = document.createElement("div");
    row.className = "panel-item";
    appendTextEl(row, "span", f.name || "");
    appendTextEl(row, "small", String((f.files || []).length));
    row.addEventListener("click", () => {
      pendingFolderScanId = f.id;
      el("folderPicker").click();
    });
    folderList.appendChild(row);
  });
}

async function render() {
  const state = await loadLibraryState();
  const qs = await ensureQualityState();
  const saved = await getSavedPapers();
  const colMap = collectionMap(state);
  const dupBtn = el("toggleDuplicates");
  if (dupBtn) dupBtn.textContent = state.showDuplicates ? "All items" : "Duplicates";

  if (state.activeSavedSearchId && state.activeSavedSearchId !== lastAppliedSearchId) {
    const search = state.savedSearches.find((s) => s.id === state.activeSavedSearchId);
    if (search) applySavedSearch(state, search);
    lastAppliedSearchId = state.activeSavedSearchId;
  }

  const qVal = normalize(el("q").value);
  const tagFilter = el("tagFilter").value.trim();
  const sortKey = el("sort").value;

  const items = Object.values(saved);
  await renderSidebar(state, items);
  exportUi.refreshScope(state);

  const tagFilters = tagFilter
    ? tagFilter.split(",").map((t) => t.trim().toLowerCase()).filter(Boolean)
    : [];

  const filtered = items
    .filter((p) => {
      const collectionNames = (p.collections || []).map((id) => colMap.get(id)?.name || "");
      if (!matchesQuery(p, qVal, collectionNames)) return false;
      if (state.activeCollectionId && !(p.collections || []).includes(state.activeCollectionId)) return false;
      if (tagFilters.length) {
        const tagSet = new Set((p.tags || []).map((t) => String(t || "").toLowerCase()));
        if (!tagFilters.some((t) => tagSet.has(t))) return false;
      }
      return true;
    })
    .sort((a, b) => compareBy(sortKey, a, b));

  renderActiveFilters(state, colMap.get(state.activeCollectionId)?.name || "");

  const list = el("list");
  list.textContent = "";
  if (state.showDuplicates) {
    const groups = computeDuplicateGroups(filtered);
    if (!groups.length) {
      list.textContent = "No duplicates detected.";
      return;
    }
    groups.forEach((group) => {
      const wrap = document.createElement("div");
      wrap.className = "duplicate-group";
      const title = document.createElement("h4");
      title.textContent = `Duplicate set (${group.list.length})`;
      wrap.appendChild(title);
      group.list.forEach((p) => {
        const row = document.createElement("div");
        row.className = "duplicate-item";
        appendTextEl(row, "span", p.title || "Untitled");
        const btn = document.createElement("button");
        btn.className = "btn";
        btn.textContent = "Keep";
        btn.addEventListener("click", async () => {
          for (const other of group.list) {
            if (other.key === p.key) continue;
            await removePaper(other.key);
          }
          await render();
        });
        row.appendChild(btn);
        wrap.appendChild(row);
      });
      list.appendChild(wrap);
    });
    return;
  }

  if (filtered.length === 0) {
    const empty = document.createElement("div");
    empty.className = "list-empty";
    if (items.length === 0) {
      empty.innerHTML =
        '<p class="list-empty-title">No saved papers yet</p>' +
        '<p class="list-empty-sub">Visit a Google Scholar search page and click <strong>Save</strong> on any result to add it here.</p>';
    } else {
      empty.innerHTML =
        '<p class="list-empty-title">No papers match your search</p>' +
        '<p class="list-empty-sub">Try adjusting your search terms or clearing active filters.</p>';
    }
    list.appendChild(empty);
    return;
  }

  // Retraction label: bundled list and cached Crossref answers only; no network request.
  let integrityCache;
  let bloom = null;
  try { integrityCache = await getStorageMap(INTEGRITY_CACHE_KEY); } catch (_) { integrityCache = {}; }
  try { bloom = await loadRetractionBloom(); } catch (_) { bloom = null; }
  const isRetractedDoi = bloom ? (doi) => bloomHasDoi(doi, bloom) : null;

  const tpl = document.getElementById("itemTpl");
  for (const p of filtered) {
    const node = tpl.content.firstElementChild.cloneNode(true);
    const titleA = node.querySelector(".title");
    titleA.textContent = p.title || "(untitled)";
    titleA.href = safeHref(p.url) || safeHref(p.sourcePageUrl) || "#";

    const yearText = p.year ? String(p.year) : "";
    const yearShown = yearText && String(p.authorsVenue || "").includes(yearText);
    const metaParts = [p.authorsVenue, yearText && !yearShown ? `(${yearText})` : "", p.citations ? `${p.citations} cites` : ""].filter(Boolean);
    node.querySelector(".meta").textContent = metaParts.join(" ");

    const retractedLabel = node.querySelector(".retracted-label");
    if (retractedLabel && isPaperRetracted(p, integrityCache, isRetractedDoi)) retractedLabel.hidden = false;

    node.querySelector(".snippet").textContent = p.snippet || "";
    const askPick = node.querySelector(".ask-pick");
    if (askPick) {
      askPick.checked = isPicked(p.key);
      askPick.setAttribute("aria-label", `Include "${p.title || "untitled"}" in Ask my shortlist`);
      askPick.addEventListener("change", () => setPicked(p.key, askPick.checked));
    }

    const tagsNode = document.createDocumentFragment();
    (p.tags || []).forEach((t, idx) => {
      if (idx > 0) tagsNode.appendChild(document.createTextNode(" "));
      appendChip(tagsNode, "tag-chip", t);
    });
    const collectionNames = (p.collections || []).map((id) => colMap.get(id)?.name || id);
    const collectionsNode = document.createDocumentFragment();
    collectionNames.forEach((c, idx) => {
      if (idx > 0) collectionsNode.appendChild(document.createTextNode(" "));
      appendChip(collectionsNode, "collection-chip", c);
    });
    const pdfNotes = p.pdfNotes || {};
    const highlightCount = Array.isArray(pdfNotes.highlights) ? pdfNotes.highlights.length : 0;
    const venue = p.venue || extractVenueFromAuthorsVenue(p.authorsVenue);
    const badges = qs.show ? qualityBadgesForVenue(venue, qs.qIndex).map(badgeLabel) : [];
    const qualityStr = badges.length ? `Quality: ${badges.join(", ")}` : "";
    const notesStr = p.notes ? "Notes: yes" : "";
    const annotStr = highlightCount ? `Highlights: ${highlightCount}` : "";
    const localStr = p.localFile ? `Local: ${p.localFile.name}` : "";
    const footer = node.querySelector(".footer");
    renderFooter(footer, [
      `Saved: ${fmtDate(p.savedAt)}`,
      tagsNode.childNodes.length ? tagsNode : null,
      collectionsNode.childNodes.length ? collectionsNode : null,
      notesStr,
      annotStr,
      localStr,
      qualityStr
    ]);

    const citeMenu = node.querySelector(".cite-menu");
    citeMenu.innerHTML = buildCiteMenu(p);
    citeMenu.addEventListener("click", async (e) => {
      const btn = e.target.closest("[data-cite]");
      if (!btn) return;
      const value = decodeURIComponent(btn.getAttribute("data-value") || "");
      await copyText(value);
    });

    const moreBtn = node.querySelector("[data-more-toggle]");
    const moreMenu = node.querySelector(".more-menu");
    moreBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      const willOpen = moreMenu.hidden;
      closeMoreMenus();
      citeMenu.classList.remove("open");
      if (willOpen) {
        moreMenu.hidden = false;
        moreBtn.setAttribute("aria-expanded", "true");
        moreMenu.querySelector(".more-item")?.focus();
      }
    });
    moreMenu.addEventListener("keydown", (e) => {
      const items = Array.from(moreMenu.querySelectorAll(".more-item"));
      const i = items.indexOf(document.activeElement);
      if (e.key === "ArrowDown") { e.preventDefault(); items[(i + 1) % items.length].focus(); }
      else if (e.key === "ArrowUp") { e.preventDefault(); items[(i - 1 + items.length) % items.length].focus(); }
      else if (e.key === "Tab") closeMoreMenus();
    });

    node.querySelectorAll("[data-act]").forEach((b) => {
      b.addEventListener("click", async (e) => {
        const act = b.getAttribute("data-act");
        if (moreMenu.contains(b)) closeMoreMenus();
        if (act === "openScholar") {
          if (p.sourcePageUrl) window.open(p.sourcePageUrl, "_blank", "noreferrer");
          return;
        }
        if (act === "openPdf") {
          if (p.pdfUrl) window.open(p.pdfUrl, "_blank", "noreferrer");
          else if (p.localFile) await openLocalPdf(p);
          else window.alert("No PDF available for this item.");
          return;
        }
        if (act === "pdfReader") {
          await openPdfReader(p);
          return;
        }
        if (act === "remove") {
          await removePaper(p.key);
          qualityState = null;
          await render();
          return;
        }
        if (act === "tags") {
          const next = window.prompt("Comma-separated tags:", (p.tags || []).join(", "));
          if (next === null) return;
          await upsertPaper({ ...p, tags: uniqTags(csvToTags(next)) });
          qualityState = null;
          await render();
          return;
        }
        if (act === "notes") {
          const next = window.prompt("Notes:", p.notes || "");
          if (next === null) return;
          await upsertPaper({ ...p, notes: String(next) });
          qualityState = null;
          await render();
          return;
        }
        if (act === "collections") {
          await renderCollectionModal(p, state);
          return;
        }
        if (act === "similar") {
          await showSimilar(p);
          return;
        }
        if (act === "cite") {
          citeMenu.classList.toggle("open");
          e.stopPropagation();
          return;
        }
      });
    });

    list.appendChild(node);
  }
}

async function renderCollectionModal(paper, state) {
  const list = el("collectionModalList");
  list.textContent = "";
  const collections = state.collections || [];
  if (!collections.length) {
    const empty = document.createElement("div");
    empty.className = "panel-empty";
    empty.textContent = "No collections yet.";
    list.appendChild(empty);
  }
  collections.forEach((c) => {
    const row = document.createElement("label");
    row.className = "panel-item";
    const checked = (paper.collections || []).includes(c.id);
    appendTextEl(row, "span", c.name || "");
    const input = document.createElement("input");
    input.type = "checkbox";
    input.checked = checked;
    input.dataset.colId = c.id || "";
    row.appendChild(input);
    input.addEventListener("change", async (e) => {
      const id = e.target.getAttribute("data-col-id");
      const saved = await getSavedPapers();
      const current = saved[paper.key] || paper;
      const next = new Set(current.collections || []);
      if (e.target.checked) next.add(id);
      else next.delete(id);
      await upsertPaper({ ...current, collections: Array.from(next) });
      await render();
    });
    list.appendChild(row);
  });
  openModal("collectionModal");
}

function closeMoreMenus({ restoreFocus = false } = {}) {
  document.querySelectorAll(".more-menu:not([hidden])").forEach((m) => {
    m.hidden = true;
    const btn = m.parentElement?.querySelector("[data-more-toggle]");
    if (btn) {
      btn.setAttribute("aria-expanded", "false");
      if (restoreFocus) btn.focus();
    }
  });
}

document.addEventListener("click", () => {
  document.querySelectorAll(".cite-menu.open").forEach((m) => m.classList.remove("open"));
  closeMoreMenus();
});

document.addEventListener("keydown", (e) => {
  if (e.key === "Escape" && document.querySelector(".more-menu:not([hidden])") && !document.querySelector(".modal.open")) {
    closeMoreMenus({ restoreFocus: true });
  }
});

document.querySelectorAll("[data-modal-close]").forEach((btn) => {
  btn.addEventListener("click", () => {
    closeModal("collectionModal");
    closeModal("pdfModal");
    closeModal("latexModal");
    closeModal("refModal");
  });
});

el("pdfHighlightAdd").addEventListener("click", addPdfHighlight);
el("pdfSummary").addEventListener("input", () => {
  if (pdfSummaryTimer) clearTimeout(pdfSummaryTimer);
  pdfSummaryTimer = setTimeout(handlePdfSummaryInput, 300);
});
el("pdfModalOpenFile").addEventListener("click", () => {
  if (!activePdfKey) return;
  pendingLocalOpenKey = activePdfKey;
  el("localPdfPicker").click();
});
el("localPdfPicker").addEventListener("change", (e) => {
  const file = e.target.files?.[0];
  handleLocalPdfSelection(file);
  e.target.value = "";
});

el("folderPicker").addEventListener("change", (e) => {
  handleFolderSelection(Array.from(e.target.files || []));
  e.target.value = "";
});

el("scanFolder").addEventListener("click", () => {
  pendingFolderScanId = null;
  el("folderPicker").click();
});

el("saveSearch").addEventListener("click", async () => {
  const state = await loadLibraryState();
  const name = window.prompt("Saved search name?", "New search");
  if (!name) return;
  const entry = {
    id: `search_${Date.now().toString(36)}`,
    name,
    query: el("q").value.trim(),
    tags: el("tagFilter").value.split(",").map((t) => t.trim()).filter(Boolean),
    collectionId: state.activeCollectionId || "",
    sort: el("sort").value
  };
  const next = [...state.savedSearches, entry];
  await saveLibraryState({ savedSearches: next, activeSavedSearchId: entry.id });
  render();
});

el("newCollection").addEventListener("click", async () => {
  const state = await loadLibraryState();
  const name = window.prompt("Collection name?", "New collection");
  if (!name) return;
  const entry = { id: `col_${Date.now().toString(36)}`, name };
  await saveLibraryState({ collections: [...state.collections, entry], activeCollectionId: entry.id });
  render();
});

el("collectionModalAdd").addEventListener("click", async () => {
  const state = await loadLibraryState();
  const name = el("collectionModalNew").value.trim();
  if (!name) return;
  const entry = { id: `col_${Date.now().toString(36)}`, name };
  el("collectionModalNew").value = "";
  await saveLibraryState({ collections: [...state.collections, entry] });
  render();
  closeModal("collectionModal");
});

el("toggleDuplicates").addEventListener("click", async () => {
  const state = await loadLibraryState();
  await saveLibraryState({ showDuplicates: !state.showDuplicates });
  render();
});

el("exportCsv").addEventListener("click", async () => {
  const papers = await exportUi.selectedPapers();
  const csv = buildCsvExport(papers);
  downloadText(`library-export-${Date.now()}.csv`, csv, "text/csv");
});

el("exportBibtex").addEventListener("click", async () => {
  const papers = await exportUi.selectedPapers();
  const bib = buildBibtexExport(papers);
  downloadText(`library-export-${Date.now()}.bib`, bib, "application/x-bibtex");
});

el("exportLibrary").addEventListener("click", async () => {
  const payload = await buildLibraryExport();
  const blob = new Blob([JSON.stringify(payload, null, 2)], { type: "application/json" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = "library-export.json";
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
  setImportStatus(LIBRARY_EXPORT_NOTE, { showUndo: !el("undoImport").hidden });
});

el("importLibrary").addEventListener("click", () => {
  el("importLibraryFile").click();
});

function setImportStatus(message, { showUndo = false } = {}) {
  const status = el("importStatus");
  status.textContent = message || "";
  status.hidden = !message;
  el("undoImport").hidden = !showUndo;
}

async function refreshUndoButton() {
  const backup = await getLibraryBackup();
  if (backup && el("undoImport").hidden && !el("importStatus").textContent) {
    const when = fmtDate(backup.at);
    setImportStatus(`A backup from before the last ${backup.reason} (${when}) is available.`, { showUndo: true });
  }
}

el("importLibraryFile").addEventListener("change", async (e) => {
  const file = e.target.files?.[0];
  e.target.value = "";
  if (!file) return;
  try {
    const parsed = parseLibraryFileText(await file.text());
    if (!parsed.ok) {
      setImportStatus(`Nothing was imported. ${parsed.error}`);
      return;
    }
    if (parsed.data && parsed.data.format === "scholar-utility-belt-packet") {
      setImportStatus("Nothing was imported. This file is a collection packet; use Import packet instead.");
      return;
    }
    const result = await importLibraryPayload(parsed.data, { reason: "import" });
    if (!result.ok) {
      setImportStatus(`Nothing was imported. ${result.error}`);
      return;
    }
    setImportStatus(`Import finished: ${describeImportSummary(result.summary)}. Existing papers were merged, not overwritten.`, { showUndo: true });
  } catch (err) {
    setImportStatus(`Nothing was imported. ${err && err.message ? err.message : "The file could not be read."}`);
  }
  qualityState = null;
  libraryState = null;
  render();
});

el("undoImport").addEventListener("click", async () => {
  const ok = window.confirm(
    "Restore the library to how it was before the last import or merge? Changes made after that point will be lost."
  );
  if (!ok) return;
  const r = await undoLastImport();
  setImportStatus(r.ok ? "The library was restored from the backup." : r.error);
  qualityState = null;
  libraryState = null;
  render();
});

el("q").addEventListener("input", async () => {
  const state = await loadLibraryState();
  if (state.activeSavedSearchId) await saveLibraryState({ activeSavedSearchId: "" });
  render();
});
el("tagFilter").addEventListener("input", async () => {
  const state = await loadLibraryState();
  if (state.activeSavedSearchId) await saveLibraryState({ activeSavedSearchId: "" });
  render();
});
el("sort").addEventListener("change", () => render());

// The page follows the saved theme choice (Follow system, Light or Dark), not only the system setting.
let libraryTheme = "auto";
getSettings()
  .then((s) => {
    libraryTheme = normalizeThemeChoice(s.theme);
    watchPageTheme(document, () => libraryTheme);
    // The search translator link follows its Options switch (the page itself stays free).
    el("searchTranslatorLink").hidden = s.showSearchTranslator === false;
    el("integrityLink").hidden = s.showIntegrityCheck === false;
  })
  .catch(() => {});

chrome.storage.onChanged.addListener((changes, area) => {
  if (area !== "local") return;
  if (changes.settings?.newValue) {
    libraryTheme = normalizeThemeChoice(changes.settings.newValue.theme);
    applyPageTheme(document, libraryTheme);
    el("integrityLink").hidden = changes.settings.newValue.showIntegrityCheck === false;
  }
  if (changes.savedPapers || changes.settings || changes.libraryState) {
    qualityState = null;
    libraryState = null;
    render();
  }
});

initLibraryTools({
  loadLibraryState,
  openModal,
  closeModal,
  downloadText,
  setImportStatus,
  getQualityBadges: async (venue) => {
    const qs = await ensureQualityState();
    return qs.show && venue ? qualityBadgesForVenue(venue, qs.qIndex).map(badgeLabel) : [];
  },
  refresh: () => {
    qualityState = null;
    libraryState = null;
    return render();
  }
});

exportUi = createExportUi({
  el,
  cite: (r) => formatReference("apa", r),
  prepare: async () => { await ensureQualityState(); },
  getSavedPapers,
  loadLibraryState,
  toRecord: (p, state) => toRecord(p, {
    collections: collectionMap(state),
    venueOf: (paper) => extractVenueFromAuthorsVenue(paper.authorsVenue),
    badgesOf: (venue) => (qualityState && qualityState.qIndex ? qualityBadgesForVenue(venue, qualityState.qIndex).map(badgeLabel) : [])
  })
});
initLatexDialog(exportUi, { el, openModal, getSavedPapers, saveCitekeys, copyText });
initRefListDialog(exportUi, { el, openModal, copyText });
exportUi.wire();
render();
refreshUndoButton();
initPromoCard();
initRatingPrompt();
initAskPanel().catch(() => {});
initLatexLink();
