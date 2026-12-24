import {
  clearCustomVenueList,
  clearHiddenAuthors,
  clearHiddenPapers,
  clearHiddenVenues,
  clearQualityQuartilesIndex,
  removeStorageKeys,
  clearQualityJcrIndex,
  getHiddenAuthors,
  getHiddenPapers,
  getCustomVenueList,
  getHiddenVenues,
  getQualityJcrIndex,
  getQualityQuartilesIndex,
  getSettings,
  removeHiddenAuthor,
  removeHiddenPaper,
  removeHiddenVenue,
  setCustomVenueList,
  setQualityJcrIndex,
  setQualityQuartilesIndex,
  setSettings,
  updateSettings
} from "../common/storage.js";
import { BADGE_SOURCES as BUNDLED_BADGE_SOURCES, mergeQuartileText, normalizeVenueName } from "../common/quality.js";
import { RANKING_PREFS_KEY, normalizePrefs, rankingPrefChoices } from "../common/badge-prefs.js";
import { cleanListName, describeMerge, mergeCustomVenueList, parseCustomVenueCsv, describeImportDetail } from "../common/custom-venues.js";
import { fetchDataText } from "../common/gzip-fetch.js";
import { getEntitlementStatus, TRIAL_DAYS, foreverFeatureNames, PRO_NOTICES_SINCE_KEY, BASELINE_FOLLOW_DAYS } from "../common/entitlement.js";
import { initPromoCard } from "../common/promo-card.js";
import { initRatingPrompt } from "../common/rating-prompt.js";
import { initAskSettings } from "./ask-settings.js";
import { applyPageTheme, normalizeThemeChoice, watchPageTheme } from "../common/theme.js";

function el(id) {
  return document.getElementById(id);
}

async function fetchExtText(path) {
  const url = chrome.runtime.getURL(path);
  const r = await fetch(url);
  if (!r.ok) throw new Error(`Failed to load ${path}: ${r.status}`);
  return await r.text();
}

const QUALITY_BADGE_IDS = {
  quartile: "qbQuartile",
  abdc: "qbAbdc",
  vhb: "qbVhb",
  fnege: "qbFnege",
  jcr: "qbJcr",
  if: "qbIf",
  ft50: "qbFt50",
  utd24: "qbUtd24",
  core: "qbCore",
  ccf: "qbCcf",
  era: "qbEra",
  norwegian: "qbNorwegian",
  preprint: "qbPreprint",
  h5: "qbH5",
  findings: "qbFindings"
};

const AUTHOR_STATS_IDS = {
  filterQ1: "asFilterQ1",
  filterAbdc: "asFilterAbdc",
  filterVhb: "asFilterVhb",
  filterFt50: "asFilterFt50",
  filterUtd24: "asFilterUtd24",
  filterAbs4star: "asFilterAbs4star",
  filterCore: "asFilterCore",
  filterClear: "asFilterClear",
  sortToggle: "asSortToggle",
  positionFilters: "asPositionFilters",
  papers: "asPapers",
  citations: "asCitations",
  firstAuthor: "asFirstAuthor",
  firstAuthorCites: "asFirstAuthorCites",
  solo: "asSolo",
  soloCites: "asSoloCites",
  coauthors: "asCoauthors",
  collabShape: "asCollab",
  drift: "asDrift"
};

const BADGE_PALETTE_LABELS = {
  soft: "Soft (current)",
  bold: "Bold",
  colorblind: "Colorblind-safe",
  mono: "Monochrome",
  material: "Material Bold",
  fluent: "Fluent Soft",
  nord: "Nord",
  solarized: "Solarized",
  monoAccent: "Mono + Accent",
  highContrast: "High-contrast",
  inverted: "Inverted",
  warm: "Warm",
  refined: "Refined Academic",
  inkPaper: "Ink & Paper",
  signal: "Signal-Forward"
};

function setBadgePaletteUI(value, silent = false) {
  const v = BADGE_PALETTE_LABELS[value] ? value : "soft";
  const input = el("badgePalette");
  if (input) input.value = v;
  const trigger = el("badgePaletteTrigger");
  const labelEl = trigger?.querySelector(".palette-trigger-label");
  const previewEl = trigger?.querySelector(".badge-preview-mini");
  if (labelEl) labelEl.textContent = BADGE_PALETTE_LABELS[v] || "Soft (current)";
  if (previewEl) previewEl.setAttribute("data-badge-palette", v);
  const menu = el("badgePaletteMenu");
  if (menu) {
    menu.querySelectorAll(".palette-option").forEach((opt) => {
      opt.classList.toggle("is-selected", opt.getAttribute("data-value") === v);
      opt.setAttribute("aria-selected", opt.getAttribute("data-value") === v ? "true" : "false");
    });
  }
  if (!silent) maybeDirty();
}

const BADGE_SAMPLES = [
  { cls: "su-quartile",      text: "Q1"       },
  { cls: "su-abdc",          text: "ABDC A*"  },
  { cls: "su-vhb",           text: "VHB A"    },
  { cls: "su-ft50",          text: "FT50"     },
  { cls: "su-utd24",         text: "UTD24"    },
  { cls: "su-core",          text: "CORE A*"  },
  { cls: "su-ccf",           text: "CCF A"    },
  { cls: "su-jcr",           text: "JIF Q1"   },
  { cls: "su-if su-jcr",     text: "IF 12.3"  },
  { cls: "su-era",           text: "ERA 2023" },
  { cls: "su-norwegian",     text: "Level 2"  },
  { cls: "su-h5",            text: "h5 50"    },
  { cls: "su-preprint",      text: "arXiv"    },
  { cls: "su-abs",           text: "ABS 4*"   },
  { cls: "su-findings",      text: "ACL Findings" },
];

function badgePreviewHTML(palette) {
  const badges = BADGE_SAMPLES
    .map(b => `<span class="su-badge ${b.cls}">${b.text}</span>`)
    .join("");
  return `<span class="badge-preview-mini" data-badge-palette="${palette}">${badges}</span>`;
}

function buildBadgePaletteMenu() {
  const menu = el("badgePaletteMenu");
  const triggerPreview = el("badgePaletteTrigger")?.querySelector(".badge-preview-mini");
  if (menu) {
    menu.innerHTML = Object.entries(BADGE_PALETTE_LABELS)
      .map(([value, label]) =>
        `<button type="button" class="palette-option" role="option" data-value="${value}" aria-selected="false">` +
        `<span class="palette-option-label">${label}</span>` +
        badgePreviewHTML(value) +
        `</button>`
      )
      .join("");
  }
  if (triggerPreview) {
    triggerPreview.innerHTML = BADGE_SAMPLES
      .map(b => `<span class="su-badge ${b.cls}">${b.text}</span>`)
      .join("");
  }
}

function initBadgePaletteDropdown() {
  const trigger = el("badgePaletteTrigger");
  const menu = el("badgePaletteMenu");
  if (!trigger || !menu) return;
  const closeMenu = () => {
    menu.classList.remove("open");
    trigger.setAttribute("aria-expanded", "false");
  };
  trigger.addEventListener("click", (e) => {
    e.preventDefault();
    e.stopPropagation();
    const isOpen = menu.classList.toggle("open");
    trigger.setAttribute("aria-expanded", isOpen ? "true" : "false");
  });
  menu.addEventListener("click", (e) => {
    const opt = e.target.closest(".palette-option");
    if (!opt) return;
    const v = opt.getAttribute("data-value") || "soft";
    setBadgePaletteUI(v);
    closeMenu();
  });
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape") closeMenu();
  });
  document.addEventListener("click", (e) => {
    if (e.target.closest(".badge-palette-select")) return;
    closeMenu();
  });
}

// "Ranking lists shown on each result": two ordered pickers, so the two-list cap needs no error message. The second
// can be "None"; the list picked first is not offered again second.
function rankingOption(label, value) {
  const opt = document.createElement("option");
  opt.value = value;
  opt.textContent = label;
  return opt;
}

function fillRankingSelect(select, choices, withNone) {
  if (!select || select.options.length) return;
  if (withNone) select.appendChild(rankingOption("None", ""));
  for (const c of choices) select.appendChild(rankingOption(c.label, c.value));
}

function syncPrimaryRankingSelects() {
  const first = el("primaryRanking1");
  const second = el("primaryRanking2");
  if (!first || !second) return;
  for (const opt of second.options) opt.disabled = !!opt.value && opt.value === first.value;
  if (second.value && second.value === first.value) second.value = "";
}

function setPrimaryRankingsUI(stored) {
  const choices = rankingPrefChoices();
  fillRankingSelect(el("primaryRanking1"), choices, false);
  fillRankingSelect(el("primaryRanking2"), choices, true);
  const [a, b] = normalizePrefs(stored);
  if (el("primaryRanking1")) el("primaryRanking1").value = a;
  if (el("primaryRanking2")) el("primaryRanking2").value = b || "";
  syncPrimaryRankingSelects();
}

function readPrimaryRankingsUI() {
  return normalizePrefs([el("primaryRanking1")?.value, el("primaryRanking2")?.value].filter(Boolean));
}

el("primaryRanking1")?.addEventListener("change", syncPrimaryRankingSelects);

async function load() {
  const s = await getSettings();
  themeChoice = normalizeThemeChoice(s.theme);
  el("theme").value = themeChoice;
  watchPageTheme(document, () => themeChoice);
  setBadgePaletteUI(s.badgePalette || "soft", true);
  el("viewMode").value = s.viewMode || "detailed";
  const qb = s.qualityBadgeKinds || {};
  for (const [kind, id] of Object.entries(QUALITY_BADGE_IDS)) {
    const input = el(id);
    if (input) input.checked = qb[kind] !== false;
  }
  setPrimaryRankingsUI(s[RANKING_PREFS_KEY]);
  const asv = s.authorStatsVisible || {};
  for (const [kind, id] of Object.entries(AUTHOR_STATS_IDS)) {
    const input = el(id);
    if (input) input.checked = asv[kind] !== false;
  }
  el("highlightSaved").checked = !!s.highlightSaved;
  el("showSeenMarkers").checked = s.showSeenMarkers !== false;
  el("dimOpenedResults").checked = !!s.dimOpenedResults;
  el("openalexApiKey").value = s.openalexApiKey || "";
  el("keywordHighlightsCsv").value = s.keywordHighlightsCsv || "";
  el("hideTitleRegex").value = s.hideTitleRegex || "";
  el("hideAuthorsRegex").value = s.hideAuthorsRegex || "";
  el("showSemanticExpansion").checked = !!s.showSemanticExpansion;
  el("showFundingTag").checked = !!s.showFundingTag;
  el("externalSignalLookups").checked = s.externalSignalLookups !== false;
  el("showHoverSummary").checked = !!s.showHoverSummary;
  el("showReadingGuide").checked = !!s.showReadingGuide;
  el("showEmergingScore").checked = s.showEmergingScore !== false;
  el("showSearchTranslator").checked = s.showSearchTranslator !== false;
  el("emergingSampleScholarPages").checked = s.emergingSampleScholarPages === true;
  el("emergingScoreDataSource").value = s.emergingScoreDataSource || "hybrid";
  el("emergingScoreMinCohort").value = String(s.emergingScoreMinCohort ?? 5);
  el("showRetractionWatch").checked = !!s.showRetractionWatch;
  el("showArtifactBadge").checked = !!s.showArtifactBadge;
  el("showClaimEvidenceChips").checked = s.showClaimEvidenceChips !== false;
  el("claimChipMinN").value = String(s.claimChipMinN ?? 30);
  el("showReproSignals").checked = s.showReproSignals !== false;
  el("showReadingOrder").checked = s.showReadingOrder !== false;
  el("showAgeBiasHeatmap").checked = !!s.showAgeBiasHeatmap;
  el("showAuthorshipHeatmap").checked = !!s.showAuthorshipHeatmap;
  el("showSnippetCueEmphasis").checked = !!s.showSnippetCueEmphasis;
  el("showResearchIntel").checked = s.showResearchIntel !== false;
  el("showAdvancedFilters").checked = s.showAdvancedFilters !== false;
  el("showTrendTracker").checked = s.showTrendTracker !== false;
  el("top2pctPanel").checked = s.top2pctPanel !== false;
  el("showIntegrityCheck").checked = s.showIntegrityCheck !== false;
  el("coverageCheck").checked = s.coverageCheck !== false;
  el("groupVersions").checked = !!s.groupVersions;
  el("versionOrder").value = s.versionOrder || "journal-first";
  el("showNewSinceLastVisit").checked = s.showNewSinceLastVisit !== false;
  el("autoLoadAuthorPapers").checked = s.autoLoadAuthorPapers === true;
  el("showCitationSpike").checked = s.showCitationSpike !== false;
  el("showTopDecileLabels").checked = !!s.showTopDecileLabels;
  el("citationSpikeThresholdPct").value = String(s.citationSpikeThresholdPct ?? 50);
  el("citationSpikeMonths").value = String(s.citationSpikeMonths ?? 6);
  el("showQualityBadges").checked = !!s.showQualityBadges;
  el("qualityFt50List").value = s.qualityFt50List || "";
  el("qualityUtd24List").value = s.qualityUtd24List || "";
  el("qualityAbdcRanks").value = s.qualityAbdcRanks || "";
  el("qualityVhbRanks").value = s.qualityVhbRanks || "";
  el("qualityFnegeRanks").value = s.qualityFnegeRanks || "";
  el("qualityQuartiles").value = s.qualityQuartiles || "";
  quartilesBase = el("qualityQuartiles").value;
  el("qualityCoreRanks").value = s.qualityCoreRanks || "";
  el("qualityCcfRanks").value = s.qualityCcfRanks || "";
  el("scimagoYear").value = String(new Date().getFullYear() - 1);

  // Track initial state for unsaved changes detection.
  markClean();

  // If VHB list is empty (e.g., existing users), auto-seed from built-in CSV.
  if (!el("qualityVhbRanks").value.trim()) {
    try {
      const vhb = await fetchExtText("src/data/vhb2024.csv");
      if (vhb && vhb.trim().length > 10) {
        el("qualityVhbRanks").value = vhb.trim() + "\n";
        await setSettings({ qualityVhbRanks: el("qualityVhbRanks").value });
      }
    } catch {
      // Ignore; user can load manually.
    }
  }

  if (!el("qualityFnegeRanks").value.trim()) {
    try {
      const fnege = await fetchExtText("src/data/fnege2025.csv");
      if (fnege && fnege.trim().length > 10) {
        el("qualityFnegeRanks").value = fnege.trim() + "\n";
        await setSettings({ qualityFnegeRanks: el("qualityFnegeRanks").value });
      }
    } catch {
      // Ignore; user can load manually.
    }
  }

  // Show metadata about packaged sources if available.
  try {
    const metaText = await fetchExtText("src/data/quality_sources.json");
    const meta = JSON.parse(metaText);
    const when = meta?.fetchedAt ? String(meta.fetchedAt) : "";
    const sources = meta?.sources ? Object.keys(meta.sources).join(", ") : "";
    el("qualityMeta").textContent = when
      ? `Built-in lists last fetched: ${when}${sources ? ` (${sources})` : ""}`
      : "";
  } catch {
    el("qualityMeta").textContent = "";
  }

  // Show metadata about imported quartiles (if any).
  try {
    const q = await getQualityQuartilesIndex();
    const m = q.meta || null;
    el("scimagoMeta").textContent = m
      ? `Imported quartiles: ${m.source || "unknown"}${m.year ? ` (${m.year})` : ""} | rows: ${
          m.rowCount ?? "?"
        } | updated: ${m.importedAt || "?"}`
      : "Imported quartiles: none";
  } catch {
    el("scimagoMeta").textContent = "";
  }

  // Show metadata about imported JCR index (if any).
  try {
    const j = await getQualityJcrIndex();
    const m = j.meta || null;
    el("jcrMeta").textContent = m
      ? `Imported JCR: ${m.year || "?"} | files: ${m.fileCount ?? "?"} | rows: ${m.rowCount ?? "?"} | journals: ${
          m.journalCount ?? "?"
        } | updated: ${m.importedAt || "?"}`
      : "Imported JCR: none";
  } catch {
    el("jcrMeta").textContent = "";
  }

  await renderHiddenLists();
  await updateOptionalPermStatus();
  await updateStorageUsage();
}

async function updateOptionalPermStatus() {
  const statusEl = el("optionalPermStatus");
  const btn = el("grantOptionalPermission");
  if (!statusEl || !btn) return;
  try {
    const has = await chrome.permissions.contains({ origins: ["<all_urls>"] });
    statusEl.textContent = has ? "Granted ✓" : "";
    btn.textContent = "Grant permission";
    btn.style.display = has ? "none" : "";
  } catch {
    statusEl.textContent = "";
  }
}

// The theme is saved the moment it is picked, apart from the Save button: a pick that waited for Save was
// lost whenever the page was closed first, and this page showed the system theme meanwhile, so the choice
// looked as if it had not taken.
let themeChoice = "auto";
el("theme")?.addEventListener("change", async () => {
  themeChoice = normalizeThemeChoice(el("theme").value);
  applyPageTheme(document, themeChoice);
  await setSettings({ theme: themeChoice });
  if (!isDirty) setStatus("Theme saved.");
});
chrome.storage?.onChanged?.addListener?.((changes, area) => {
  if (area !== "local" || !changes.settings?.newValue) return;
  const next = normalizeThemeChoice(changes.settings.newValue.theme);
  if (next === themeChoice) return;
  themeChoice = next;
  if (el("theme")) el("theme").value = next;
  applyPageTheme(document, themeChoice);
});

function setStatus(msg) {
  el("status").textContent = msg;
  if (el("statusTop")) el("statusTop").textContent = msg;
  setTimeout(() => {
    if (el("status").textContent === msg) el("status").textContent = "";
    if (el("statusTop") && el("statusTop").textContent === msg) el("statusTop").textContent = "";
  }, 2000);
}

function setQualityStatus(msg) {
  el("qualityStatus").textContent = msg;
  setTimeout(() => {
    if (el("qualityStatus").textContent === msg) el("qualityStatus").textContent = "";
  }, 2500);
}

function setScimagoStatus(msg) {
  el("scimagoStatus").textContent = msg;
  setTimeout(() => {
    if (el("scimagoStatus").textContent === msg) el("scimagoStatus").textContent = "";
  }, 3500);
}

function setJcrStatus(msg) {
  el("jcrStatus").textContent = msg;
  setTimeout(() => {
    if (el("jcrStatus").textContent === msg) el("jcrStatus").textContent = "";
  }, 3500);
}

function parseCsv(text) {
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

function parseScimagoExport(text) {
  const t = String(text || "").trim();
  if (!t) return { index: {}, rowCount: 0 };

  // Many "xls" exports are actually HTML tables.
  if (t.startsWith("<") && /<table/i.test(t)) {
    const doc = new DOMParser().parseFromString(t, "text/html");
    const tables = Array.from(doc.querySelectorAll("table"));

    for (const table of tables) {
      const headerCells = Array.from(table.querySelectorAll("tr th")).map((th) =>
        (th.textContent || "").trim()
      );
      if (!headerCells.length) continue;

      const norm = headerCells.map((h) => h.toLowerCase());
      const idxTitle = norm.findIndex((h) => h === "title" || h.includes("journal title"));
      const idxBest = norm.findIndex((h) => h.includes("best quartile"));
      if (idxTitle < 0 || idxBest < 0) continue;

      const rows = Array.from(table.querySelectorAll("tr")).slice(1);
      const index = {};
      let rowCount = 0;

      for (const tr of rows) {
        const tds = Array.from(tr.querySelectorAll("td"));
        if (tds.length <= Math.max(idxTitle, idxBest)) continue;
        const title = (tds[idxTitle].textContent || "").trim();
        const q = (tds[idxBest].textContent || "").trim().toUpperCase();
        if (!title || !/^Q[1-4]$/.test(q)) continue;
        index[normalizeVenueName(title)] = q;
        rowCount++;
      }

      return { index, rowCount };
    }

    throw new Error("Could not find a table with Title + Best Quartile columns.");
  }

  // Try CSV.
  const { headers, rows } = parseCsv(t);
  const normHeaders = headers.map((h) => h.toLowerCase());
  const idxTitle = normHeaders.findIndex((h) => h === "title" || h.includes("journal title"));
  const idxBest = normHeaders.findIndex((h) => h.includes("best quartile"));
  if (idxTitle < 0 || idxBest < 0) {
    throw new Error("CSV missing columns: Title and Best Quartile.");
  }

  const index = {};
  let rowCount = 0;
  for (const row of rows) {
    const title = String(row[idxTitle] || "").trim();
    const q = String(row[idxBest] || "").trim().toUpperCase();
    if (!title || !/^Q[1-4]$/.test(q)) continue;
    index[normalizeVenueName(title)] = q;
    rowCount++;
  }

  return { index, rowCount };
}

function normalizeQuartile(x) {
  const s = String(x || "").trim().toUpperCase();
  const m = s.match(/\bQ([1-4])\b/);
  return m ? `Q${m[1]}` : "";
}

function bestQuartile(a, b) {
  const qa = normalizeQuartile(a);
  const qb = normalizeQuartile(b);
  if (!qa) return qb;
  if (!qb) return qa;
  return Number(qa.slice(1)) <= Number(qb.slice(1)) ? qa : qb;
}

function parseJcrCsv(text) {
  const { headers, rows } = parseCsv(text);
  if (!headers.length) throw new Error("Empty CSV.");

  const h = headers.map((x) => String(x || "").trim().toLowerCase());
  const pick = (...needles) =>
    h.findIndex((col) => needles.some((n) => col === n || col.includes(n)));

  const idxTitle = pick("journal name", "journal title", "title", "source title", "journal");
  if (idxTitle < 0) throw new Error("Could not find a journal title column.");

  const idxJifQ = pick("jif quartile", "jif quart") ?? -1;
  const idxJciQ = pick("jci quartile", "jci quart") ?? -1;
  const idxAisQ = pick("ais quartile", "ais quart") ?? -1;
  const idxFiveYQ =
    pick("5 year jif quartile", "five year jif quartile", "5-year jif quartile") ?? -1;

  const index = {};
  let rowCount = 0;

  for (const row of rows) {
    const titleRaw = String(row[idxTitle] || "").trim();
    if (!titleRaw) continue;
    const key = normalizeVenueName(titleRaw);
    if (!key) continue;

    const cur = index[key] || {};
    const next = { ...cur };

    if (idxJifQ >= 0) next.jifQ = bestQuartile(cur.jifQ, row[idxJifQ]);
    if (idxJciQ >= 0) next.jciQ = bestQuartile(cur.jciQ, row[idxJciQ]);
    if (idxAisQ >= 0) next.aisQ = bestQuartile(cur.aisQ, row[idxAisQ]);
    if (idxFiveYQ >= 0) next.fiveYJifQ = bestQuartile(cur.fiveYJifQ, row[idxFiveYQ]);

    index[key] = next;
    rowCount++;
  }

  return { index, rowCount, journalCount: Object.keys(index).length };
}

async function renderHiddenLists() {
  const [papers, venues, authors] = await Promise.all([
    getHiddenPapers(),
    getHiddenVenues(),
    getHiddenAuthors()
  ]);

  const papersUl = el("hiddenPapersList");
  const venuesUl = el("hiddenVenuesList");
  const authorsUl = el("hiddenAuthorsList");
  if (!papersUl || !venuesUl || !authorsUl) return;

  papersUl.innerHTML = papers.length
    ? papers
        .map(
          (key) =>
            `<li><span class="su-hidden-item">${escapeHtml(truncateKey(key))}</span> <button type="button" class="su-options-small su-unhide" data-kind="paper" data-value="${escapeAttr(
              key
            )}">Unhide</button></li>`
        )
        .join("")
    : "<li class='su-empty'>None</li>";
  venuesUl.innerHTML = venues.length
    ? venues
        .map(
          (v) =>
            `<li><span class="su-hidden-item">${escapeHtml(v)}</span> <button type="button" class="su-options-small su-unhide" data-kind="venue" data-value="${escapeAttr(
              v
            )}">Unhide</button></li>`
        )
        .join("")
    : "<li class='su-empty'>None</li>";
  authorsUl.innerHTML = authors.length
    ? authors
        .map(
          (a) =>
            `<li><span class="su-hidden-item">${escapeHtml(a)}</span> <button type="button" class="su-options-small su-unhide" data-kind="author" data-value="${escapeAttr(
              a
            )}">Unhide</button></li>`
        )
        .join("")
    : "<li class='su-empty'>None</li>";
}

function truncateKey(key) {
  if (!key || key.length <= 40) return key;
  return key.slice(0, 20) + "…" + key.slice(-16);
}

function escapeHtml(s) {
  const div = document.createElement("div");
  div.textContent = s;
  return div.innerHTML;
}

function escapeAttr(s) {
  return String(s)
    .replace(/&/g, "&amp;")
    .replace(/"/g, "&quot;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;");
}

el("grantOptionalPermission")?.addEventListener("click", async () => {
  try {
    const granted = await chrome.permissions.request({ origins: ["<all_urls>"] });
    el("optionalPermStatus").textContent = granted ? "Granted ✓" : "Denied";
    if (granted) el("grantOptionalPermission").style.display = "none";
  } catch (e) {
    el("optionalPermStatus").textContent = "Error: " + (e?.message || "unknown");
  }
});

// Mirrors QUALITY_DATASETS in src/sw.js. A field's saved value that no longer
// matches the current bundled file(s) is a real hand-edit, so its "*Custom"
// flag is set and the background auto-refresh will never overwrite it again;
// a value that matches (untouched, or just reset via "Load built-in lists")
// stays refreshable when the bundled data next changes.
const QUALITY_CUSTOM_FLAG_SOURCES = [
  { id: "qualityFt50List", customKey: "qualityFt50ListCustom", files: ["src/data/ft50.txt"] },
  { id: "qualityUtd24List", customKey: "qualityUtd24ListCustom", files: ["src/data/utd24.txt"] },
  { id: "qualityAbdcRanks", customKey: "qualityAbdcRanksCustom", files: ["src/data/abdc2025.csv"] },
  { id: "qualityVhbRanks", customKey: "qualityVhbRanksCustom", files: ["src/data/vhb2024.csv"] },
  { id: "qualityFnegeRanks", customKey: "qualityFnegeRanksCustom", files: ["src/data/fnege2025.csv"] },
  { id: "qualityCoreRanks", customKey: "qualityCoreRanksCustom",
    // The older portal list first, ICORE2026 last: the index keeps the last rank for a name, and 50 acronyms
    // (DAC, DSN, SC ...) are in both with different ranks; ICORE2026 is the current one.
    files: ["src/data/core_portal_ranks.csv", "src/data/core_icore2026.csv"] },
  { id: "qualityCcfRanks", customKey: "qualityCcfRanksCustom", files: ["src/data/ccf_ranks.csv"] }
];

async function computeQualityCustomFlags() {
  const flags = {};
  for (const { id, customKey, files } of QUALITY_CUSTOM_FLAG_SOURCES) {
    const value = (el(id)?.value || "").trim();
    if (!value) { flags[customKey] = false; continue; } // cleared — let auto-refresh reseed it
    try {
      const texts = await Promise.all(files.map(fetchExtText));
      const bundled = texts.map((t) => t.trim()).filter(Boolean).join("\n");
      flags[customKey] = value !== bundled;
    } catch {
      // Couldn't read the bundled file to compare — leave this flag as-is
      // rather than guessing (key omitted; setSettings merges, not replaces).
    }
  }
  return flags;
}

async function handleSave() {
  const qualityBadgeKinds = {};
  for (const [kind, id] of Object.entries(QUALITY_BADGE_IDS)) {
    const input = el(id);
    qualityBadgeKinds[kind] = input ? input.checked : true;
  }
  const authorStatsVisible = {};
  for (const [kind, id] of Object.entries(AUTHOR_STATS_IDS)) {
    const input = el(id);
    authorStatsVisible[kind] = input ? input.checked : true;
  }
  const qualityCustomFlags = await computeQualityCustomFlags();
  const fields = {
    ...qualityCustomFlags,
    theme: el("theme").value || "auto",
    badgePalette: el("badgePalette").value || "soft",
    viewMode: el("viewMode").value || "detailed",
    qualityBadgeKinds,
    [RANKING_PREFS_KEY]: readPrimaryRankingsUI(),
    authorStatsVisible,
    showNewSinceLastVisit: el("showNewSinceLastVisit").checked,
    autoLoadAuthorPapers: el("autoLoadAuthorPapers").checked,
    showCitationSpike: el("showCitationSpike").checked,
    showTopDecileLabels: el("showTopDecileLabels").checked,
    citationSpikeThresholdPct: Math.max(10, Math.min(500, parseInt(el("citationSpikeThresholdPct").value, 10) || 50)),
    citationSpikeMonths: Math.max(1, Math.min(24, parseInt(el("citationSpikeMonths").value, 10) || 6)),
    highlightSaved: el("highlightSaved").checked,
    showSeenMarkers: el("showSeenMarkers").checked,
    dimOpenedResults: el("dimOpenedResults").checked,
    openalexApiKey: el("openalexApiKey").value.trim(),
    keywordHighlightsCsv: el("keywordHighlightsCsv").value,
    hideTitleRegex: el("hideTitleRegex").value,
    hideAuthorsRegex: el("hideAuthorsRegex").value,
    showSemanticExpansion: el("showSemanticExpansion").checked,
    showFundingTag: el("showFundingTag").checked,
    externalSignalLookups: el("externalSignalLookups").checked,
    showHoverSummary: el("showHoverSummary").checked,
    showReadingGuide: el("showReadingGuide").checked,
    showEmergingScore: el("showEmergingScore").checked,
    showSearchTranslator: el("showSearchTranslator").checked,
    emergingSampleScholarPages: el("emergingSampleScholarPages").checked,
    emergingScoreDataSource: el("emergingScoreDataSource").value || "hybrid",
    emergingScoreMinCohort: Math.max(3, Math.min(50, parseInt(el("emergingScoreMinCohort").value, 10) || 5)),
    showRetractionWatch: el("showRetractionWatch").checked,
    showArtifactBadge: el("showArtifactBadge").checked,
    showClaimEvidenceChips: el("showClaimEvidenceChips").checked,
    claimChipMinN: Math.max(2, Math.min(10000, parseInt(el("claimChipMinN").value, 10) || 30)),
    showReproSignals: el("showReproSignals").checked,
    showReadingOrder: el("showReadingOrder").checked,
    showAgeBiasHeatmap: el("showAgeBiasHeatmap").checked,
    showAuthorshipHeatmap: el("showAuthorshipHeatmap").checked,
    showSnippetCueEmphasis: el("showSnippetCueEmphasis").checked,
    showResearchIntel: el("showResearchIntel").checked,
    showAdvancedFilters: el("showAdvancedFilters").checked,
    showTrendTracker: el("showTrendTracker").checked,
    top2pctPanel: el("top2pctPanel").checked,
    showIntegrityCheck: el("showIntegrityCheck").checked,
    coverageCheck: el("coverageCheck").checked,
    groupVersions: el("groupVersions").checked,
    versionOrder: el("versionOrder").value || "journal-first",

    showQualityBadges: el("showQualityBadges").checked,
    qualityFt50List: el("qualityFt50List").value,
    qualityUtd24List: el("qualityUtd24List").value,
    qualityAbdcRanks: el("qualityAbdcRanks").value,
    qualityVhbRanks: el("qualityVhbRanks").value,
    qualityFnegeRanks: el("qualityFnegeRanks").value,
    qualityQuartiles: el("qualityQuartiles").value,
    qualityCoreRanks: el("qualityCoreRanks").value,
    qualityCcfRanks: el("qualityCcfRanks").value
  };
  // The Quartiles box is also written from Scholar pages ("set your own quartile"), so it is merged with what is
  // stored now instead of replacing it.
  let merged = null;
  try {
    await updateSettings((current) => {
      merged = mergeQuartileText(quartilesBase, fields.qualityQuartiles, boxText(current.qualityQuartiles));
      return { ...fields, qualityQuartiles: merged.text };
    });
  } catch {
    setStatus("Could not save. Reload this page and try again.");
    return;
  }
  quartilesBase = merged.text;
  if (el("qualityQuartiles").value === fields.qualityQuartiles) el("qualityQuartiles").value = merged.text;
  // Turning the top-2% panel off deletes its saved choices ("Not this person", picks).
  if (!el("top2pctPanel").checked) {
    try { await chrome.storage.local.remove("suTop2pctPicks"); } catch { /* nothing saved */ }
  }
  setStatus(merged.replaced.length
    ? `Saved. A quartile set on a Scholar page while this page was open was replaced by the text here: ${merged.replaced.join(", ")}.`
    : "Saved.");
  markClean();
}

// What the Quartiles box started from: the stored text at load, at the last save, or at the last refresh.
let quartilesBase = "";
// A textarea reports line breaks as "\n", so stored text is compared the same way.
function boxText(text) {
  return String(text || "").replace(/\r\n?/g, "\n");
}
// A correction or an undo made on a Scholar page shows here at once, unless the box has unsaved edits (those are
// merged when saved).
chrome.storage?.onChanged?.addListener?.((changes, area) => {
  const box = el("qualityQuartiles");
  if (area !== "local" || !changes.settings?.newValue || !box || box.value !== quartilesBase) return;
  const stored = boxText(changes.settings.newValue.qualityQuartiles);
  if (stored === quartilesBase) return;
  box.value = stored;
  quartilesBase = stored;
  if (snapshot) snapshot = JSON.stringify({ ...JSON.parse(snapshot), qualityQuartiles: stored });
});

el("save")?.addEventListener("click", handleSave);
el("saveTop")?.addEventListener("click", handleSave);

let isDirty = false;
let snapshot = "";

function getCurrentSnapshot() {
  const inputs = Array.from(document.querySelectorAll("input, select, textarea"));
  const state = {};
  for (const el of inputs) {
    if (!el.id) continue;
    if (el.id === "theme") continue; // saved on change, never "unsaved"
    if (el.type === "checkbox") state[el.id] = !!el.checked;
    else state[el.id] = el.value;
  }
  return JSON.stringify(state);
}

function markDirty() {
  if (isDirty) return;
  isDirty = true;
  const saveBtn = el("save");
  if (saveBtn) saveBtn.classList.add("su-unsaved");
  setStatus("Unsaved changes.");
}

function markClean() {
  isDirty = false;
  snapshot = getCurrentSnapshot();
  const saveBtn = el("save");
  if (saveBtn) saveBtn.classList.remove("su-unsaved");
}

function maybeDirty() {
  const current = getCurrentSnapshot();
  if (current !== snapshot) markDirty();
  else markClean();
}

// Warn on close if there are unsaved changes
window.addEventListener("beforeunload", (e) => {
  if (!isDirty) return;
  e.preventDefault();
  e.returnValue = "";
});

// Track changes.
// "input" fires on every keystroke — debounce the expensive getCurrentSnapshot()
// serialization so typing in large text areas (ABDC ranks CSV, etc.) stays snappy.
let _dirtyDebounceId = null;
document.addEventListener("input", (e) => {
  const target = e.target;
  if (!target || !target.matches("input, select, textarea")) return;
  clearTimeout(_dirtyDebounceId);
  _dirtyDebounceId = setTimeout(() => { _dirtyDebounceId = null; maybeDirty(); }, 250);
});
// "change" fires once on commit (checkbox toggle, select pick) — run immediately.
document.addEventListener("change", (e) => {
  const target = e.target;
  if (!target || !(target.matches("input, select, textarea"))) return;
  clearTimeout(_dirtyDebounceId);
  _dirtyDebounceId = null;
  maybeDirty();
});

el("importScimagoFile")?.addEventListener("change", async (e) => {
  const file = e.target.files?.[0];
  if (!file) return;

  try {
    const text = await file.text();
    const { index, rowCount } = parseScimagoExport(text);
    if (!rowCount) throw new Error("Parsed 0 rows (file not recognized?)");

    const meta = {
      source: "SCImago (SJR export)",
      importedAt: new Date().toISOString(),
      rowCount,
      filename: file.name
    };
    await setQualityQuartilesIndex(index, meta);
    el("scimagoMeta").textContent = `Imported quartiles: ${meta.source} | rows: ${rowCount} | updated: ${meta.importedAt}`;
    setScimagoStatus("Imported quartiles.");
  } catch (err) {
    setScimagoStatus(`Import failed: ${err?.message || String(err)}`);
  } finally {
    e.target.value = "";
  }
});

el("tryDownloadScimago")?.addEventListener("click", async () => {
  const year = Number(el("scimagoYear").value) || new Date().getFullYear() - 1;
  const url = `https://www.scimagojr.com/journalrank.php?year=${encodeURIComponent(
    String(year)
  )}&type=all&out=xls`;

  try {
    setScimagoStatus("Downloading...");
    const r = await fetch(url, { method: "GET", credentials: "omit" });
    const text = await r.text();

    // Common failure mode: Cloudflare's bot check, which answers 403 with a "Just a moment..." page.
    if (/Just a moment/i.test(text) || (r.status === 403 && /cloudflare|challenge/i.test(text))) {
      throw new Error(
        "SCImago asked for a browser check. Open SCImago in your browser, download the export, then use Import."
      );
    }
    if (!r.ok) throw new Error(`HTTP ${r.status}`);

    const { index, rowCount } = parseScimagoExport(text);
    if (!rowCount) throw new Error("Parsed 0 rows (download not recognized?)");

    const meta = {
      source: "SCImago (download)",
      importedAt: new Date().toISOString(),
      rowCount,
      year
    };
    await setQualityQuartilesIndex(index, meta);
    el("scimagoMeta").textContent = `Imported quartiles: ${meta.source} (${year}) | rows: ${rowCount} | updated: ${meta.importedAt}`;
    setScimagoStatus("Downloaded + imported quartiles.");
  } catch (err) {
    setScimagoStatus(`Download failed: ${err?.message || String(err)}`);
  }
});

el("importJcrFiles")?.addEventListener("change", async (e) => {
  const files = Array.from(e.target.files || []);
  if (!files.length) return;

  try {
    setJcrStatus(`Importing ${files.length} file(s)...`);

    let merged = {};
    let totalRows = 0;
    for (const f of files) {
      const text = await f.text();
      const { index, rowCount } = parseJcrCsv(text);
      totalRows += rowCount;

      // Merge by best quartile per journal per metric.
      for (const [k, v] of Object.entries(index)) {
        const cur = merged[k] || {};
        merged[k] = {
          jifQ: bestQuartile(cur.jifQ, v.jifQ),
          jciQ: bestQuartile(cur.jciQ, v.jciQ),
          aisQ: bestQuartile(cur.aisQ, v.aisQ),
          fiveYJifQ: bestQuartile(cur.fiveYJifQ, v.fiveYJifQ)
        };
      }
    }

    const year = files
      .map((f) => f.name.match(/\b(20\d{2})\b/))
      .map((m) => (m ? m[1] : null))
      .find(Boolean);

    const meta = {
      importedAt: new Date().toISOString(),
      fileCount: files.length,
      rowCount: totalRows,
      journalCount: Object.keys(merged).length,
      year: year || null
    };

    await setQualityJcrIndex(merged, meta);
    el("jcrMeta").textContent = `Imported JCR: ${meta.year || "?"} | files: ${meta.fileCount} | rows: ${
      meta.rowCount
    } | journals: ${meta.journalCount} | updated: ${meta.importedAt}`;
    setJcrStatus("Imported JCR CSVs.");
  } catch (err) {
    setJcrStatus(`Import failed: ${err?.message || String(err)}`);
  } finally {
    e.target.value = "";
  }
});

el("clearJcrIndex")?.addEventListener("click", async () => {
  await clearQualityJcrIndex();
  el("jcrMeta").textContent = "Imported JCR: none";
  setJcrStatus("Cleared JCR index.");
});

el("clearScimagoQuartiles")?.addEventListener("click", async () => {
  await clearQualityQuartilesIndex();
  el("scimagoMeta").textContent = "Imported quartiles: none";
  setScimagoStatus("Cleared imported quartiles.");
});

el("loadQualityDefaults")?.addEventListener("click", async () => {
  try {
    const [ft50, utd24, abdc, vhb, fnege, core, corePortal, ccf] = await Promise.all([
      fetchExtText("src/data/ft50.txt"),
      fetchExtText("src/data/utd24.txt"),
      fetchExtText("src/data/abdc2025.csv"),
      fetchExtText("src/data/vhb2024.csv"),
      fetchExtText("src/data/fnege2025.csv"),
      fetchExtText("src/data/core_icore2026.csv"),
      fetchExtText("src/data/core_portal_ranks.csv"),
      fetchExtText("src/data/ccf_ranks.csv")
    ]);
    // Same order as sw.js QUALITY_DATASETS: ICORE2026 last, so its rank wins where both lists have a name.
    const coreMerged = [(corePortal || "").trim(), core.trim()].filter(Boolean).join("\n");

    // Only fill empty fields to avoid clobbering custom edits.
    if (!el("qualityFt50List").value.trim()) el("qualityFt50List").value = ft50.trim() + "\n";
    if (!el("qualityUtd24List").value.trim()) el("qualityUtd24List").value = utd24.trim() + "\n";
    if (!el("qualityAbdcRanks").value.trim()) el("qualityAbdcRanks").value = abdc.trim() + "\n";
    if (!el("qualityVhbRanks").value.trim()) el("qualityVhbRanks").value = vhb.trim() + "\n";
    if (!el("qualityFnegeRanks").value.trim()) el("qualityFnegeRanks").value = fnege.trim() + "\n";
    if (!el("qualityCoreRanks").value.trim()) el("qualityCoreRanks").value = coreMerged + "\n";
    if (!el("qualityCcfRanks").value.trim()) el("qualityCcfRanks").value = ccf.trim() + "\n";

    if (!el("showQualityBadges").checked) el("showQualityBadges").checked = true;

    setQualityStatus("Loaded built-in lists (filled empty fields).");
  } catch (err) {
    setQualityStatus(`Load failed: ${err?.message || String(err)}`);
  }
});

el("clearQualityLists")?.addEventListener("click", async () => {
  el("qualityFt50List").value = "";
  el("qualityUtd24List").value = "";
  el("qualityAbdcRanks").value = "";
  el("qualityVhbRanks").value = "";
  el("qualityFnegeRanks").value = "";
  el("qualityQuartiles").value = "";
  el("qualityCoreRanks").value = "";
  el("qualityCcfRanks").value = "";
  setQualityStatus("Cleared (not saved yet).");
});

// Clear opened history: two steps, so one stray click cannot delete it.
{
  const ask = el("clearSeenHistory");
  const yes = el("clearSeenHistoryConfirm");
  const no = el("clearSeenHistoryCancel");
  const setAsking = (asking) => { ask.hidden = asking; yes.hidden = !asking; no.hidden = !asking; if (asking) yes.focus(); else ask.focus(); };
  ask?.addEventListener("click", () => setAsking(true));
  no?.addEventListener("click", () => setAsking(false));
  yes?.addEventListener("click", async () => {
    // queryMemory holds the searches behind the "New since last visit" markers.
    await removeStorageKeys("seenPapers", "queryMemory");
    setAsking(false);
    setStatus("Cleared opened history and remembered searches.");
  });
}

el("clearHiddenPapers")?.addEventListener("click", async () => {
  await clearHiddenPapers();
  await renderHiddenLists();
  setStatus("Cleared hidden papers.");
});

el("clearHiddenVenues")?.addEventListener("click", async () => {
  await clearHiddenVenues();
  await renderHiddenLists();
  setStatus("Cleared hidden venues.");
});

el("clearHiddenAuthors")?.addEventListener("click", async () => {
  await clearHiddenAuthors();
  await renderHiddenLists();
  setStatus("Cleared hidden authors.");
});

for (const listId of ["hiddenPapersList", "hiddenVenuesList", "hiddenAuthorsList"]) {
  el(listId)?.addEventListener("click", async (e) => {
    const btn = e.target?.closest(".su-unhide");
    if (!btn) return;
    const kind = btn.getAttribute("data-kind");
    const value = btn.getAttribute("data-value");
    if (!kind || value == null) return;
    if (kind === "paper") await removeHiddenPaper(value);
    else if (kind === "venue") await removeHiddenVenue(value);
    else if (kind === "author") await removeHiddenAuthor(value);
    await renderHiddenLists();
    setStatus("Unhidden.");
  });
}

function formatBytes(bytes) {
  if (bytes < 1024) return bytes + " B";
  if (bytes < 1024 * 1024) return (bytes / 1024).toFixed(1) + " KB";
  return (bytes / (1024 * 1024)).toFixed(2) + " MB";
}

async function updateStorageUsage() {
  const quota = chrome.storage.local.QUOTA_BYTES || 10 * 1024 * 1024;
  const totalBytes = await chrome.storage.local.getBytesInUse(null);

  const categories = [
    { key: "savedPapers", label: "Saved papers" },
    { key: "qualityQuartilesIndex", label: "SCImago quartiles" },
    { key: "qualityJcrIndex", label: "JCR index" },
    { key: "externalSignalCache", label: "API cache" },
    { key: "citationSnapshots", label: "Citation snapshots" },
    { key: "localCohortCache", label: "Cohort cache" }
  ];

  const sizes = await Promise.all(
    categories.map((c) => chrome.storage.local.getBytesInUse([c.key]))
  );

  let knownBytes = 0;
  const items = [];
  for (let i = 0; i < categories.length; i++) {
    knownBytes += sizes[i];
    items.push({ label: categories[i].label, bytes: sizes[i] });
  }
  items.push({ label: "Settings & other", bytes: totalBytes - knownBytes });

  const pct = Math.min(100, (totalBytes / quota) * 100);
  const bar = el("storageBar");
  if (bar) bar.style.width = pct.toFixed(1) + "%";

  const totalEl = el("storageTotal");
  if (totalEl) totalEl.textContent = formatBytes(totalBytes) + " of " + formatBytes(quota) + " used (" + pct.toFixed(1) + "%)";

  const breakdownEl = el("storageBreakdown");
  if (breakdownEl) {
    breakdownEl.innerHTML = items
      .map(
        (it) =>
          "<div class=\"storage-item\"><span class=\"storage-label\">" +
          escapeHtml(it.label) +
          "</span><span class=\"storage-value\">" +
          formatBytes(it.bytes) +
          "</span></div>"
      )
      .join("");
  }
}

el("clearCaches")?.addEventListener("click", async () => {
  const cacheStatus = el("cacheStatus");
  try {
    await chrome.storage.local.remove([
      "externalSignalCache",
      "localCohortCache",
      "citationSnapshots",
      "authorHIndexSnapshots",
      "suTop2pctPicks"
    ]);
    if (cacheStatus) cacheStatus.textContent = "Caches cleared.";
    setTimeout(() => {
      if (cacheStatus && cacheStatus.textContent === "Caches cleared.") cacheStatus.textContent = "";
    }, 2000);
    await updateStorageUsage();
  } catch (err) {
    if (cacheStatus) cacheStatus.textContent = "Error: " + (err?.message || String(err));
  }
});

// ── Collapsible sections ────────────────────────────────────
function initCollapsibleSections() {
  document.querySelectorAll(".card-header").forEach((header) => {
    const card = header.closest(".card");
    if (!card) return;
    const toggle = () => {
      const collapsed = card.classList.toggle("collapsed");
      header.setAttribute("aria-expanded", collapsed ? "false" : "true");
    };
    header.addEventListener("click", toggle);
    header.addEventListener("keydown", (e) => {
      if (e.key === "Enter" || e.key === " ") {
        e.preventDefault();
        toggle();
      }
    });
  });
}

// ── Settings search/filter ─────────────────────────────────
function initSettingsFilter() {
  const input = el("settingsFilter");
  if (!input) return;
  input.addEventListener("input", () => {
    const query = input.value.toLowerCase().trim();
    document.querySelectorAll(".card[data-section]").forEach((card) => {
      if (!query) {
        card.style.display = "";
        card.classList.remove("collapsed");
        card.querySelectorAll(".toggle-row, .row, .field").forEach((r) => (r.style.display = ""));
        return;
      }
      card.classList.remove("collapsed");
      let anyVisible = false;
      card.querySelectorAll(".toggle-row, .row, .field").forEach((r) => {
        const text = (r.textContent || "").toLowerCase();
        const match = text.includes(query);
        r.style.display = match ? "" : "none";
        if (match) anyVisible = true;
      });
      card.style.display = anyVisible ? "" : "none";
    });
  });
}

async function renderProStatus() {
  const statusEl = document.getElementById("su-pro-status");
  const actionsEl = document.getElementById("su-pro-actions");
  if (!statusEl || !actionsEl) return;

  // needPurchased makes the service worker ask ExtensionPay even for existing users, who are
  // otherwise answered offline. Pro features added after launch need a real trial, purchase or
  // App Pass, so an existing user must be able to start a trial from here.
  const entitlement = await getEntitlementStatus({ needPurchased: true });
  const labels = {
    grandfathered: "Free forever (existing user): every Pro feature that existed when you installed stays unlocked. Features added later may need Pro.",
    lifetime: "Pro — Lifetime unlock.",
    monthly: "Pro — Monthly subscription.",
    yearly: "Pro — Annual subscription.",
    "app-pass": "Pro — unlocked through your App Pass.",
    free: "Current plan: Free.",
  };
  statusEl.textContent = entitlement.tier === "trial"
    ? `Pro — free trial, ends ${new Date(entitlement.trialEndsAt).toLocaleDateString()}.`
    : labels[entitlement.tier] || labels.free;
  // The plain list of what an early install keeps, so a lock on a newer tool never reads as something taken away.
  const foreverEl = document.getElementById("su-pro-forever");
  if (foreverEl) {
    foreverEl.replaceChildren(...(entitlement.tier === "grandfathered"
      ? foreverFeatureNames().map((name) => Object.assign(document.createElement("li"), { textContent: name }))
      : []));
    foreverEl.hidden = entitlement.tier !== "grandfathered";
  }
  if (!entitlement.purchased && entitlement.trialEndedAt) {
    // Not for a 1.5.0-era trial still in its funnel follow-up (see inBaselineFollowUp): it sees what 1.5.0 showed.
    const stored = await chrome.storage.local.get(PRO_NOTICES_SINCE_KEY).catch(() => ({}));
    const since = Number(stored?.[PRO_NOTICES_SINCE_KEY]);
    const startedAt = entitlement.trialEndedAt - TRIAL_DAYS * 24 * 60 * 60 * 1000;
    const baseline = !(Number.isFinite(since) && startedAt >= since) && Date.now() < startedAt + BASELINE_FOLLOW_DAYS * 24 * 60 * 60 * 1000;
    if (!baseline) statusEl.textContent += ` Your free trial ended on ${new Date(entitlement.trialEndedAt).toLocaleDateString()}.`;
  }
  if (entitlement.tier === "grandfathered") {
    statusEl.textContent += entitlement.purchased
      ? " Newer Pro features are unlocked too, through a trial, a purchase or App Pass."
      : " Newer Pro features, such as reference import and the review tools, need a trial, a purchase or App Pass.";
  }

  actionsEl.innerHTML = "";
  if (!entitlement.purchased) {
    const unlockBtn = document.createElement("button");
    unlockBtn.type = "button";
    unlockBtn.className = "primary";
    unlockBtn.textContent = "See plans and prices";
    unlockBtn.addEventListener("click", () => chrome.runtime.sendMessage({ action: "openUpsellModal" }));
    actionsEl.appendChild(unlockBtn);

    const trialBtn = document.createElement("button");
    trialBtn.type = "button";
    trialBtn.textContent = `Start ${TRIAL_DAYS}-day free trial`;
    trialBtn.addEventListener("click", async () => {
      const res = await sendBg({ action: "startTrial" });
      if (res.ok) {
        proAwaitingTrial = true;
      } else if (res.reason === "already_used") {
        statusEl.textContent = "You've already used your free trial. Unlock Pro to keep going.";
      } else if (res.reason === "already_paid") {
        renderProStatus();
      } else {
        statusEl.textContent = "Couldn't open the trial page. Check your connection and try again.";
      }
    });
    actionsEl.appendChild(trialBtn);
  }
  if (entitlement.tier === "monthly" || entitlement.tier === "yearly") {
    const manageBtn = document.createElement("button");
    manageBtn.type = "button";
    manageBtn.textContent = "Manage or cancel subscription";
    manageBtn.addEventListener("click", () => chrome.runtime.sendMessage({ action: "openManageSubscription" }));
    actionsEl.appendChild(manageBtn);
  }
  const loginBtn = document.createElement("button");
  loginBtn.type = "button";
  loginBtn.className = "linklike";
  loginBtn.textContent = "Already bought Pro? Restore it";
  loginBtn.addEventListener("click", () => chrome.runtime.sendMessage({ action: "openLoginPage" }));
  actionsEl.appendChild(loginBtn);

  await renderAppPass(entitlement);
}

function sendBg(message) {
  return new Promise((resolve) => {
    chrome.runtime.sendMessage(message, (response) => {
      void chrome.runtime.lastError;
      resolve(response || {});
    });
  });
}

// After "Activate", the user finishes on joinapppass.com in another tab; re-check once
// when they come back here, instead of making them find the "Check again" button.
let appPassAwaitingActivation = false;
// Same idea for the free-trial popup: refresh the plan line when the user comes back.
let proAwaitingTrial = false;

async function renderAppPass(entitlement) {
  const root = document.getElementById("su-apppass");
  const statusEl = document.getElementById("su-apppass-status");
  const actionsEl = document.getElementById("su-apppass-actions");
  if (!root || !statusEl || !actionsEl) return;

  // Anyone who already has Pro for the newer features (purchase, trial) has nothing to gain from it.
  const relevant = !entitlement.purchased || entitlement.tier === "app-pass";
  root.hidden = !relevant;
  if (!relevant) return;

  const { optedIn, status } = await sendBg({ action: "appPassState" });
  const rerender = () => renderProStatus();
  const button = (label, onClick, primary = false) => {
    const b = document.createElement("button");
    b.type = "button";
    if (primary) b.className = "primary";
    b.textContent = label;
    b.addEventListener("click", async () => {
      b.disabled = true;
      await onClick();
      await rerender();
    });
    actionsEl.appendChild(b);
  };

  actionsEl.innerHTML = "";
  if (!optedIn) {
    statusEl.textContent = "App Pass is off. Nothing contacts joinapppass.com.";
    button("Use App Pass", async () => {
      await sendBg({ action: "appPassSetOptIn", enabled: true });
      await sendBg({ action: "appPassRefresh" });
    });
    return;
  }

  const messages = {
    ok: "App Pass is active. Pro is unlocked.",
    no_apppass: "No active App Pass found for Scholar Utility Belt yet.",
    rate_limited: "joinapppass.com is rate limiting this network. Try again in a minute.",
    unknown_error: "Could not reach joinapppass.com. Check your connection and try again.",
  };
  statusEl.textContent = messages[status] || "Checking App Pass…";

  if (status === "ok") {
    button("Manage App Pass", () => sendBg({ action: "appPassManage" }));
  } else {
    if (status === "no_apppass" || !status) {
      button("Activate App Pass", async () => {
        appPassAwaitingActivation = true;
        await sendBg({ action: "appPassActivate" });
      }, true);
    }
    button("Check again", () => sendBg({ action: "appPassRefresh" }));
  }
  button("Turn off App Pass", async () => {
    appPassAwaitingActivation = false;
    await sendBg({ action: "appPassSetOptIn", enabled: false });
  });
}

document.addEventListener("visibilitychange", async () => {
  if (document.visibilityState !== "visible") return;
  if (proAwaitingTrial) {
    proAwaitingTrial = false;
    renderProStatus();
  }
  if (!appPassAwaitingActivation) return;
  appPassAwaitingActivation = false;
  await sendBg({ action: "appPassRefresh" });
  renderProStatus();
});

// ── Your own journal list ───────────────────────────────────────────────────
function describeCustomList(list) {
  const n = list.entries.length;
  const labels = new Set(list.entries.map((e) => e[1])).size;
  return `Using "${list.name}": ${n} venue${n === 1 ? "" : "s"}, ${labels} tier label${labels === 1 ? "" : "s"}. Added ${new Date(list.uploadedAt).toLocaleDateString()}.`;
}

async function initCustomList() {
  const nameEl = document.getElementById("customListName");
  const fileEl = document.getElementById("customListFile");
  const statusEl = document.getElementById("customListStatus");
  const clearBtn = document.getElementById("customListClear");
  const addFileEl = document.getElementById("customListAddFile");
  if (!nameEl || !fileEl || !statusEl || !clearBtn || !addFileEl) return;

  const show = (list) => {
    clearBtn.hidden = !list;
    if (list) {
      nameEl.value = list.name;
      statusEl.textContent = describeCustomList(list);
    } else {
      statusEl.textContent = "No list uploaded.";
    }
  };
  show(await getCustomVenueList());

  fileEl.addEventListener("change", async () => {
    const file = fileEl.files && fileEl.files[0];
    if (!file) return;
    if (file.size > 2 * 1024 * 1024) {
      statusEl.textContent = "That file is over 2 MB. A list of 5,000 venues is far smaller; check it is a CSV.";
      fileEl.value = "";
      return;
    }
    try {
      const parsed = parseCustomVenueCsv(await file.text());
      if (parsed.error) {
        statusEl.textContent = parsed.error;
        return;
      }
      const list = {
        name: cleanListName(nameEl.value || file.name.replace(/\.[^.]+$/, "")),
        uploadedAt: new Date().toISOString(),
        entries: parsed.entries
      };
      await setCustomVenueList(list);
      show(list);
      const notes = [];
      if (parsed.skipped) notes.push(`${parsed.skipped} row${parsed.skipped === 1 ? "" : "s"} skipped (missing venue or tier, or a repeated venue)`);
      if (parsed.truncated) notes.push("only the first 5,000 rows were used");
      if (notes.length) statusEl.textContent += ` ${notes.join("; ")}.`;
      const detail = describeImportDetail(parsed);
      if (detail) statusEl.textContent += ` ${detail}`;
    } catch (e) {
      statusEl.textContent = "Couldn't read that file.";
    } finally {
      fileEl.value = "";
    }
  });

  addFileEl.addEventListener("change", async () => {
    const file = addFileEl.files && addFileEl.files[0];
    if (!file) return;
    if (file.size > 2 * 1024 * 1024) {
      statusEl.textContent = "That file is over 2 MB. A list of 5,000 venues is far smaller; check it is a CSV.";
      addFileEl.value = "";
      return;
    }
    try {
      const parsed = parseCustomVenueCsv(await file.text());
      if (parsed.error) {
        statusEl.textContent = parsed.error;
        return;
      }
      const result = mergeCustomVenueList(await getCustomVenueList(), parsed.entries, {
        name: nameEl.value || file.name.replace(/\.[^.]+$/, "")
      });
      await setCustomVenueList(result.list);
      show(result.list);
      statusEl.textContent = `${describeMerge(result)} ${statusEl.textContent}`;
      if (parsed.skipped) statusEl.textContent += ` ${parsed.skipped} row${parsed.skipped === 1 ? "" : "s"} in the file skipped (missing venue or tier, or a repeated venue).`;
      const detail = describeImportDetail(parsed);
      if (detail) statusEl.textContent += ` ${detail}`;
    } catch (e) {
      statusEl.textContent = "Couldn't read that file.";
    } finally {
      addFileEl.value = "";
    }
  });

  nameEl.addEventListener("change", async () => {
    const list = await getCustomVenueList();
    if (!list) return;
    list.name = cleanListName(nameEl.value);
    await setCustomVenueList(list);
    show(list);
  });

  clearBtn.addEventListener("click", async () => {
    await clearCustomVenueList();
    nameEl.value = "";
    show(null);
  });
}

buildBadgePaletteMenu();
initBadgePaletteDropdown();
initCollapsibleSections();
initSettingsFilter();
initCustomList();
load();
initAskSettings().catch(() => {});
renderProStatus();
initPromoCard();
initRatingPrompt();

// "Where the built-in badges come from": one row per bundled list. Counts are read from the files themselves when the
// section is first opened (about 2 MB of local files), so the table cannot drift from the data that makes the badges.
// The rows come from quality.js, which the badge popover on Scholar also reads.
const BADGE_SOURCES = BUNDLED_BADGE_SOURCES.filter((s) => s.file);

function countListEntries(file, text) {
  if (file.replace(/\.gz$/, "").endsWith(".json")) {
    const data = JSON.parse(text);
    if (data?.meta?.journalCount) return { count: data.meta.journalCount, year: data.meta.year };
    return { count: Object.keys(data?.index || data || {}).length };
  }
  const lines = text.split(/\r?\n/).map((l) => l.trim()).filter((l) => l && !l.startsWith("#"));
  const header = /^(venue|journal name)\b/i.test(lines[0] || "") ? 1 : 0;
  return { count: lines.length - header };
}

async function renderBadgeSources() {
  const tbody = document.querySelector("#badgeSourcesTable tbody");
  if (!tbody || tbody.childElementCount) return;
  let manifest = {};
  try { manifest = JSON.parse(await fetchDataText("src/data/quality_sources.json"))?.sources || {}; } catch (_) { /* links are optional */ }
  for (const src of BADGE_SOURCES) {
    const tr = document.createElement("tr");
    const badgeCell = document.createElement("td");
    badgeCell.textContent = src.badge;
    const nameCell = document.createElement("td");
    const editionCell = document.createElement("td");
    editionCell.textContent = src.edition;
    const sourceCell = document.createElement("td");
    sourceCell.textContent = src.source || "";
    const countCell = document.createElement("td");
    countCell.className = "num";
    countCell.textContent = "…";
    const url = src.url || manifest[src.key]?.url;
    let name = src.name;
    try {
      const { count, year } = countListEntries(src.file, await fetchDataText(src.file));
      if (year) name = `${name} ${year}`;
      countCell.textContent = count.toLocaleString();
    } catch (_) {
      countCell.textContent = "not loaded";
    }
    if (url && /^https:\/\//.test(url)) {
      const a = document.createElement("a");
      a.href = url;
      a.target = "_blank";
      a.rel = "noopener noreferrer";
      a.textContent = name;
      nameCell.appendChild(a);
    } else {
      nameCell.textContent = name;
    }
    tr.append(badgeCell, nameCell, editionCell, sourceCell, countCell);
    tbody.appendChild(tr);
  }
}
el("badgeSources")?.addEventListener("toggle", (e) => { if (e.target.open) renderBadgeSources(); });
