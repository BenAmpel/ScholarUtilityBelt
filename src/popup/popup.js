import { getSavedPapers, getSettings, setSettings } from "../common/storage.js";
import { buildLibraryExport, importLibraryPayload, LIBRARY_EXPORT_NOTE, parseLibraryFileText } from "../common/library-import.js";
import { describeImportSummary } from "../common/library-merge.js";
import { initVitaeCard } from "../common/promo-card.js";
import { initRatingPrompt } from "../common/rating-prompt.js";
import { normalizeThemeChoice, watchPageTheme } from "../common/theme.js";
import { initProCard } from "./pro-card.js";

function downloadText(filename, text) {
  const blob = new Blob([text], { type: "application/json" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  a.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

async function refresh() {
  const saved = await getSavedPapers();
  const count = Object.keys(saved).length;
  document.getElementById("savedCount").textContent = String(count);
}

function setHint(msg) {
  document.getElementById("hint").textContent = msg;
}

document.getElementById("openLibrary").addEventListener("click", () => {
  const url = chrome.runtime.getURL("src/library/library.html");
  chrome.tabs.create({ url });
});

document.getElementById("openSearchTranslator").addEventListener("click", () => {
  chrome.tabs.create({ url: chrome.runtime.getURL("src/library/search-translator.html") });
});

document.getElementById("openOptions").addEventListener("click", () => {
  chrome.runtime.openOptionsPage();
});

document.getElementById("exportJson").addEventListener("click", async () => {
  const payload = await buildLibraryExport();
  downloadText(`scholar-utility-belt-${Date.now()}.json`, JSON.stringify(payload, null, 2));
  setHint(LIBRARY_EXPORT_NOTE);
});

document.getElementById("importJson").addEventListener("change", async (e) => {
  const file = e.target.files?.[0];
  if (!file) return;

  try {
    // The same merge the Library page uses: nothing is overwritten, tags, notes and
    // collections are combined, and one backup is kept so the Library page can undo it.
    const parsed = parseLibraryFileText(await file.text());
    if (!parsed.ok) throw new Error(parsed.error);
    const result = await importLibraryPayload(parsed.data, { reason: "popup import" });
    if (!result.ok) throw new Error(result.error);
    setHint(`Imported: ${describeImportSummary(result.summary)}. Existing papers were merged, not overwritten. Undo is on the Library page.`);
    await refresh();
  } catch (err) {
    setHint(`Import failed: ${err?.message || String(err)}`);
  } finally {
    e.target.value = "";
  }
});

// Quick-settings toggles
const TOGGLE_IDS = [
  "showQualityBadges",
  "showEmergingScore",
  "showRetractionWatch",
  "showHoverSummary",
  "showReadingGuide"
];

async function initToggles() {
  const settings = await getSettings();
  // Follow the saved theme choice; Light or Dark wins over the system setting.
  const themeChoice = normalizeThemeChoice(settings.theme);
  watchPageTheme(document, () => themeChoice);
  document.getElementById("openSearchTranslator").hidden = settings.showSearchTranslator === false;
  for (const id of TOGGLE_IDS) {
    const el = document.getElementById(id);
    if (!el) continue;
    el.checked = !!settings[id];
    el.addEventListener("change", () => {
      setSettings({ [id]: el.checked });
    });
  }
}

refresh();
initToggles();

// One ask at a time: a trial reminder, when there is one, keeps the rating card away. The rating card also waits for
// a recent success (a paper saved, a BibTeX entry copied) here; Options and Library keep the plain rule.
// The Vitae card (Macs only) waits until neither of them is showing.
initProCard()
  .catch(() => false)
  .then(async (noticeShown) => {
    const ratingShown = await initRatingPrompt({ requireRecentWin: true, blocked: noticeShown }).catch(() => false);
    await initVitaeCard({ blocked: noticeShown || ratingShown });
  });
