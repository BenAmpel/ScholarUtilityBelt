// Library integrity check page (free). Runs the saved papers through the retraction list and phrase list that
// ship with the extension and, for papers with a DOI, through Crossref update notices. The only network call is
// the Crossref lookup, made by the service worker (fetchExternal) after the user presses the button, one request
// at a time. The logic is in src/common/integrity-check.js.
import {
  getSavedPapers,
  getSettings,
  getStorageMap,
  getStorageValue,
  setStorageMap,
  setStorageValue,
  withStorageLock
} from "../common/storage.js";
import { applyPageTheme, normalizeThemeChoice, watchPageTheme } from "../common/theme.js";
import {
  CACHE_KEY,
  REPORTS_KEY,
  RUN_CAP,
  addReport,
  buildReport,
  crossrefWorkUrl,
  describeDiff,
  describeSource,
  diffReports,
  doiLink,
  interpretFetchFailure,
  kindLabel,
  mergeCache,
  reportToCsv,
  reportDate,
  reportToMarkdown,
  runCrossrefBatch,
  selectPapersToCheck,
  shortDate,
  sourceLinkDoi,
  summaryLines
} from "../common/integrity-check.js";
import { bloomHasDoi, loadRetractionBloom, loadTorturedPhrases } from "../content/data-loader.js";

const el = (id) => document.getElementById(id);
const LOCK_NAME = "su-integrity-check";

let cancelRequested = false;
let libraryEmpty = false;
let reports = [];
let shownId = "";

function node(tag, text, className) {
  const n = document.createElement(tag);
  if (text != null) n.textContent = String(text);
  if (className) n.className = className;
  return n;
}

// Waits `ms`, but wakes every quarter second so Cancel is not ignored during a long back-off.
function sleep(ms, shouldCancel = () => false) {
  return new Promise((resolve) => {
    const end = Date.now() + ms;
    const tick = () => {
      if (shouldCancel() || Date.now() >= end) resolve();
      else setTimeout(tick, Math.min(250, Math.max(0, end - Date.now())));
    };
    tick();
  });
}

async function fetchOne(doi) {
  let res;
  try {
    res = await chrome.runtime.sendMessage({
      action: "fetchExternal",
      url: crossrefWorkUrl(doi),
      responseType: "json",
      timeoutMs: 15000,
      headers: { Accept: "application/json" }
    });
  } catch (e) {
    return { status: "error", message: String(e?.message || e) };
  }
  if (res?.ok) return { status: "ok", body: res.body };
  return interpretFetchFailure(res?.error);
}

async function loadCache() {
  return getStorageMap(CACHE_KEY);
}

async function saveCacheResults(results) {
  if (!results.size) return;
  await withStorageLock(CACHE_KEY, async () => {
    const stored = await getStorageMap(CACHE_KEY);
    await setStorageMap(CACHE_KEY, mergeCache(stored, results, Date.now()));
  });
}

async function saveReport(report) {
  return withStorageLock(REPORTS_KEY, async () => {
    const stored = await getStorageValue(REPORTS_KEY, []);
    const next = addReport(stored, report);
    await setStorageValue(REPORTS_KEY, next);
    return next;
  });
}

async function plan() {
  const [papers, cache] = await Promise.all([getSavedPapers(), loadCache()]);
  const sel = selectPapersToCheck(papers, cache, Date.now());
  const n = sel.papers;
  libraryEmpty = !n;
  if (!n) {
    const planEl = el("plan");
    planEl.textContent = "Your library has no saved papers yet. ";
    const back = document.createElement("a");
    back.href = "library.html";
    back.textContent = "Go to the Library";
    planEl.appendChild(back);
    planEl.appendChild(document.createTextNode(", or save papers from a Google Scholar page first."));
    el("runCheck").disabled = true;
    return;
  }
  el("runCheck").disabled = false;
  const parts = [`${n} saved paper${n === 1 ? "" : "s"}: ${sel.withDoi} with a DOI, ${sel.withoutDoi} without.`];
  if (sel.uniqueDois) {
    const ask = Math.min(sel.toFetch.length, RUN_CAP);
    parts.push(`${ask} DOI${ask === 1 ? "" : "s"} to ask Crossref about in this run${sel.deferred.length ? `, ${sel.deferred.length} more in later runs (limit ${RUN_CAP} per run)` : ""}; ${sel.fresh.length} answered within the last 30 days.`);
  }
  el("plan").textContent = parts.join(" ");
}

function addSummary(report) {
  const box = el("summary");
  box.textContent = "";
  const grid = node("div", null, "sum-grid");
  const add = (value, label) => {
    const d = node("div", null, "sum-item");
    d.appendChild(node("b", value));
    d.appendChild(node("span", label));
    grid.appendChild(d);
  };
  add(report.papers, "saved papers checked");
  add(report.flaggedPapers, "papers with a finding");
  add(report.counts.retracted, "retraction found");
  add(report.counts.withdrawn, "withdrawal found");
  add(report.counts.concern, "expression of concern found");
  add(report.counts.corrected, "correction found");
  add(report.counts.phrase, "possible paper-mill phrase");
  box.appendChild(grid);
}

function renderRows(report) {
  const body = el("findTable").querySelector("tbody");
  body.textContent = "";
  el("emptyNote").hidden = report.rows.length > 0;
  for (const r of report.rows) {
    const tr = document.createElement("tr");
    const paper = node("td", null, "wrap");
    paper.appendChild(node("div", r.title));
    paper.appendChild(node("div", r.doi || "No DOI", "int-sub"));
    tr.appendChild(paper);
    tr.appendChild(node("td", kindLabel(r.kind)));
    const source = node("td", null, "wrap");
    for (const s of r.sources) source.appendChild(node("div", describeSource(s)));
    tr.appendChild(source);
    const notice = node("td", null, "wrap");
    for (const s of r.sources) {
      const d = sourceLinkDoi(s);
      if (!d) continue;
      const a = node("a", `https://doi.org/${d}`);
      a.href = doiLink(d);
      a.target = "_blank";
      a.rel = "noopener noreferrer";
      const wrap = node("div");
      wrap.appendChild(a);
      notice.appendChild(wrap);
    }
    tr.appendChild(notice);
    body.appendChild(tr);
  }
}

function renderPick() {
  const pick = el("reportPick");
  pick.textContent = "";
  for (const r of reports) {
    const o = document.createElement("option");
    o.value = r.id;
    o.textContent = `${new Date(r.at).toLocaleString()} (${r.flaggedPapers} with a finding)`;
    o.selected = r.id === shownId;
    pick.appendChild(o);
  }
}

async function showReport(id) {
  const report = reports.find((r) => r.id === id) || reports[0];
  if (!report) {
    el("results").hidden = true;
    return;
  }
  shownId = report.id;
  const idx = reports.indexOf(report);
  const prev = reports[idx + 1] || null;
  const papers = await getSavedPapers();
  const diff = diffReports(prev, report, new Set(Object.keys(papers)));
  el("results").hidden = false;
  el("resultsTitle").textContent = `Report of ${shortDate(report.at)} (${new Date(report.at).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })})`;
  el("diffLine").textContent = describeDiff(diff);
  addSummary(report);
  const notes = el("notes");
  notes.textContent = "";
  for (const line of summaryLines(report)) notes.appendChild(node("p", line, "tool-note"));
  renderRows(report);
  renderPick();
}

function currentReport() {
  return reports.find((r) => r.id === shownId) || null;
}

async function runCheck() {
  if (!navigator.locks) {
    el("progress").textContent = "This browser cannot run the check safely here.";
    return;
  }
  const outcome = await navigator.locks.request(LOCK_NAME, { ifAvailable: true }, async (lock) => {
    if (!lock) return "busy";
    await doRun();
    return "done";
  });
  if (outcome === "busy") el("progress").textContent = "An integrity check is already running in another tab.";
}

async function doRun() {
  const status = el("progress");
  cancelRequested = false;
  el("runCheck").disabled = true;
  el("cancelCheck").hidden = false;
  try {
    status.textContent = "Reading your library and the bundled data...";
    const [papers, cache, settings, bloom, phrases] = await Promise.all([
      getSavedPapers(),
      loadCache(),
      getSettings(),
      loadRetractionBloom(),
      loadTorturedPhrases()
    ]);
    const useCrossref = el("useCrossref").checked;
    let mergedCache = cache;
    let run = null;
    if (useCrossref) {
      const sel = selectPapersToCheck(papers, cache, Date.now());
      if (sel.toFetch.length) {
        let buffer = new Map();
        const flush = async () => {
          const batch = buffer;
          buffer = new Map();
          await saveCacheResults(batch);
        };
        run = await runCrossrefBatch(sel.toFetch, {
          fetchOne,
          sleep,
          shouldCancel: () => cancelRequested,
          onResult: (doi, entry) => {
            buffer.set(doi, entry);
          },
          onProgress: async (i, n) => {
            status.textContent = `Asking Crossref: ${i} of ${n} DOIs.`;
            if (buffer.size >= 20) await flush();
          },
          onWait: (ms) => {
            status.textContent = `Crossref asked for fewer requests. Waiting ${Math.round(ms / 1000)} seconds before trying again.`;
          }
        });
        await flush();
        mergedCache = mergeCache(cache, run.results, Date.now());
      }
    }
    status.textContent = "Building the report...";
    const report = buildReport({
      papers,
      cache: mergedCache,
      isRetractedDoi: bloom ? (doi) => bloomHasDoi(doi, bloom) : null,
      bundled: bloom ? { built: bloom.built, source: bloom.source, count: bloom.count } : null,
      phrases: settings.showTorturedPhrases !== false ? phrases : null,
      crossrefAsked: useCrossref,
      run,
      now: Date.now()
    });
    reports = await saveReport(report);
    await showReport(report.id);
    const bits = [`Done. ${report.flaggedPapers} paper${report.flaggedPapers === 1 ? "" : "s"} with a finding.`];
    if (run?.stopped === "cancelled") bits.push("Stopped before every DOI was asked.");
    status.textContent = bits.join(" ");
    await plan();
  } catch (e) {
    status.textContent = `The check could not finish: ${e && e.message ? e.message : e}`;
  } finally {
    el("runCheck").disabled = libraryEmpty;
    el("cancelCheck").hidden = true;
    if (!libraryEmpty) el("runCheck").focus();
  }
}

function download(name, mime, content) {
  const url = URL.createObjectURL(new Blob([content], { type: mime }));
  const a = document.createElement("a");
  a.href = url;
  a.download = name;
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

function reportFileStem(report) {
  return `integrity-check-${reportDate(report.at)}`;
}

async function clearData() {
  if (!window.confirm("Delete all saved integrity reports and the Crossref answers kept on this computer? Your saved papers are not touched.")) return;
  await withStorageLock(REPORTS_KEY, () => setStorageValue(REPORTS_KEY, []));
  await withStorageLock(CACHE_KEY, () => setStorageMap(CACHE_KEY, {}));
  reports = [];
  shownId = "";
  el("results").hidden = true;
  el("progress").textContent = "Saved reports and Crossref answers deleted.";
  await plan();
}

async function init() {
  getSettings()
    .then((s) => {
      let theme = normalizeThemeChoice(s.theme);
      watchPageTheme(document, () => theme);
      chrome.storage.onChanged.addListener((changes, area) => {
        if (area === "local" && changes.settings?.newValue) {
          theme = normalizeThemeChoice(changes.settings.newValue.theme);
          applyPageTheme(document, theme);
        }
      });
    })
    .catch(() => {});
  const settings = await getSettings();
  if (settings.showIntegrityCheck === false) {
    el("offCard").hidden = false;
    el("openOptions").addEventListener("click", () => chrome.runtime.openOptionsPage());
    return;
  }
  el("toolBody").hidden = false;
  el("runCheck").addEventListener("click", runCheck);
  el("cancelCheck").addEventListener("click", () => {
    cancelRequested = true;
    el("progress").textContent = "Stopping...";
  });
  el("reportPick").addEventListener("change", (e) => showReport(e.target.value));
  el("exportCsv").addEventListener("click", () => {
    const r = currentReport();
    if (r) download(`${reportFileStem(r)}.csv`, "text/csv;charset=utf-8", reportToCsv(r));
  });
  el("exportMd").addEventListener("click", async () => {
    const r = currentReport();
    if (!r) return;
    const idx = reports.indexOf(r);
    const papers = await getSavedPapers();
    const diff = diffReports(reports[idx + 1] || null, r, new Set(Object.keys(papers)));
    download(`${reportFileStem(r)}.md`, "text/markdown;charset=utf-8", reportToMarkdown(r, diff));
  });
  el("clearData").addEventListener("click", clearData);
  reports = await getStorageValue(REPORTS_KEY, []);
  await plan();
  if (reports.length) await showReport(reports[0].id);
}

init();
