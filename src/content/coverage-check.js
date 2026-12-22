// Free search coverage check on Google Scholar result pages. The user pastes papers they already know are relevant;
// while a check is active, every result page they open is compared with that list, and the table shows which known
// papers the query has found so far. It reads only the page in front of the user and chrome.storage.local: no request
// of any kind, and it never fetches further pages.
//
// Built with DOM methods and textContent only: titles come from the page and from pasted text.
import { withStorageLock } from "../common/storage.js";
import { findResultDoi } from "../common/scholar-links.js";
import {
  COVERAGE_KEY, MAX_CHECKS, MAX_PAPERS, MAX_QUERIES, normalizeState, emptyState, parseKnownPapers, createCheck,
  deleteCheck, setActive, resetResults, recordPage, buildMatcher, matchRow, coverageRows, summarize, compareQueries,
  checkLabel, toCsv, toMarkdown, queryKey,
} from "../common/coverage-check.js";

const PANEL_ID = "su-coverage";
const ROW_SELECTOR = ".gs_r.gs_or";

/** Every string the panel shows. */
export const COPY = {
  button: "Coverage check",
  buttonTitle: "Test this search against papers you already know are relevant.",
  heading: "Coverage check",
  intro: "Paste papers you already know are relevant. While a check is active, the result pages you open are compared with your list. It only knows about pages you open and fetches nothing. Your list stays in this browser.",
  nameLabel: "Name (optional)",
  listLabel: `Known papers, one per line (up to ${MAX_PAPERS})`,
  listHelp: "Each line can be a DOI, a title, or a short reference. You can also paste BibTeX or RIS entries.",
  start: "Start check",
  newCheck: "New check",
  checkLabel: "Check",
  makeActive: "Use this check",
  pause: "Pause this check",
  reset: "Clear results",
  remove: "Delete check",
  close: "Close",
  confirmDelete: "Delete this check and its results? This cannot be undone.",
  confirmReset: "Clear the results of this check? Your list of papers stays.",
  paused: "This check is paused. Result pages you open are not compared until you use it again.",
  active: "This check is active. Each result page you open is compared with the list.",
  cap: `Up to ${MAX_CHECKS} checks are kept.`,
  tableCaption: "Known papers and where this search found them",
  colPaper: "Known paper",
  colStatus: "Status",
  colWhere: "Found at",
  found: "Found",
  possible: "Possible match",
  missing: "Not found yet",
  where: (b) => `${b.query}: page ${b.page}, rank ${b.rank}`,
  showsAs: (t) => `Scholar shows: ${t}`,
  doiOnly: "(DOI only)",
  exportCsv: "Download CSV",
  exportMd: "Download Markdown",
  compareHeading: "Compare queries",
  compareA: "First query",
  compareB: "Second query",
  onlyIn: (q) => `Found only by "${q}"`,
  both: "Found by both",
  neither: "Found by neither",
  none: "None",
  compareNote: "A paper counts as found when it has an exact or a possible match on a page you opened for that query.",
  truncated: (n) => `Only the first ${MAX_PAPERS} papers were kept (${n} found in the text).`,
  skipped: (n) => `${n} ${n === 1 ? "line was" : "lines were"} left out because no title or DOI could be read.`,
  duplicates: (n) => `${n} repeated ${n === 1 ? "paper was" : "papers were"} left out.`,
  queryCap: `This check already follows ${MAX_QUERIES} queries. Clear its results to test another.`,
  knownBadge: "Known",
  knownBadgeTitle: "On your coverage check list",
  possibleBadge: "Possible match",
  possibleBadgeTitle: "Possible match to a paper on your coverage check list. Check it yourself.",
  saveFailed: "Could not save. Reload the page and try again.",
};

let initialized = false;
let panel = null;
let button = null;
let state = emptyState();
let mode = "auto"; // "auto" | "new"
let notice = "";
let compareKeys = ["", ""];
let viewId = "";
let observer = null;
let scanTimer = 0;
let lastSignature = "";

// ------------------------------------------------------------------ storage

async function loadState() {
  try {
    const got = await chrome.storage.local.get(COVERAGE_KEY);
    return normalizeState(got && got[COVERAGE_KEY]);
  } catch (_) {
    return emptyState();
  }
}

/** Reads the stored state, lets `fn` change it, and writes it back when it changed. */
async function updateState(fn) {
  return withStorageLock(COVERAGE_KEY, async () => {
    const before = await loadState();
    const result = fn(before);
    const next = result && result.state ? result.state : before;
    if (JSON.stringify(next) !== JSON.stringify(before)) {
      await chrome.storage.local.set({ [COVERAGE_KEY]: next });
    }
    state = next;
    return result;
  });
}

// ------------------------------------------------------------------ reading the page

function pageInfo() {
  let url;
  try { url = new URL(window.location.href); } catch (_) { return null; }
  if (!url.pathname.startsWith("/scholar")) return null;
  const query = (url.searchParams.get("q") || "").trim();
  if (!query) return null;
  const start = Math.max(0, parseInt(url.searchParams.get("start") || "0", 10) || 0);
  const num = parseInt(url.searchParams.get("num") || "10", 10);
  return { query, start, perPage: Number.isInteger(num) && num > 0 && num <= 100 ? num : 10 };
}

function titleOf(row) {
  const link = row.querySelector(".gs_rt a");
  if (link) return link.textContent.replace(/\s+/g, " ").trim();
  const h = row.querySelector(".gs_rt");
  if (!h) return "";
  const copy = h.cloneNode(true);
  copy.querySelectorAll(".gs_ctc, .gs_ct1, .gs_ct2, [class^='su-'], [class*=' su-']").forEach((n) => n.remove());
  return copy.textContent.replace(/\s+/g, " ").trim();
}

/**
 * The top-level results on the page with their rank in the query. A row's rank is worked out once and kept on the row
 * (data-su-cov-rank), so sorting the page or stacking more pages under it later does not change it. A row seen for the
 * first time is ranked from Scholar's own data-rp. Scholar counts data-rp from the top of the whole search (10-19 on
 * page 2), so it is the rank less one. A data-rp below the page's start can only be a count from the top of the page;
 * the page's start in the address (which "Load more pages" moves to the page it just added) is added to that.
 */
export function readRows(info, root = document) {
  const found = [];
  for (const el of root.querySelectorAll(ROW_SELECTOR)) {
    // A result nested inside another result is one of its versions, not a result of its own.
    if (el.parentElement && el.parentElement.closest(".gs_r")) continue;
    if (!el.querySelector(".gs_rt")) continue;
    found.push(el);
  }
  let fresh = 0;
  const out = [];
  for (const el of found) {
    let rank = parseInt(el.getAttribute("data-su-cov-rank") || "", 10);
    if (!(rank > 0)) {
      const rp = el.getAttribute("data-rp");
      const place = rp !== null && /^\d+$/.test(rp) ? parseInt(rp, 10) : null;
      if (place === null) rank = info.start + fresh + 1;
      else rank = place >= info.start ? place + 1 : info.start + place + 1;
      fresh++;
      el.setAttribute("data-su-cov-rank", String(rank));
    }
    const hrefs = Array.from(el.querySelectorAll("a[href]")).map((a) => a.getAttribute("href") || "");
    const meta = (el.querySelector(".gs_a") || {}).textContent || "";
    const years = meta.match(/\b(?:19|20)\d{2}\b/g);
    out.push({
      el,
      rank,
      title: titleOf(el),
      doi: findResultDoi(hrefs, (el.querySelector(".gs_rs") || {}).textContent || "") || "",
      year: years ? years[years.length - 1] : "",
    });
  }
  return out;
}

// ------------------------------------------------------------------ badges on the page

// The badge sits in its own line after the title, not inside it: other features read the title's text (Save, BibTeX,
// keyword highlighting rewrites it), and they must not see "Known" as part of it.
function clearBadges(root = document) {
  root.querySelectorAll(".su-known-row").forEach((n) => n.remove());
}

function markRows(rows, check) {
  clearBadges();
  if (!check) return;
  const matcher = buildMatcher(check.papers);
  for (const r of rows) {
    const m = matchRow(matcher, r);
    if (!m) continue;
    const host = r.el.querySelector(".gs_rt");
    if (!host) continue;
    const exact = m.kind === "exact";
    const badge = document.createElement("span");
    badge.className = `su-known-badge${exact ? "" : " su-known-badge-possible"}`;
    badge.textContent = exact ? COPY.knownBadge : COPY.possibleBadge;
    badge.title = exact ? COPY.knownBadgeTitle : COPY.possibleBadgeTitle;
    const line = document.createElement("div");
    line.className = "su-known-row";
    line.appendChild(badge);
    host.insertAdjacentElement("afterend", line);
  }
}

function activeCheck() {
  return state.checks.find((c) => c.id === state.activeId) || null;
}

/** Compares the rows on this page with the active check, saves what is new, and marks known papers. */
async function scan() {
  scanTimer = 0;
  const info = pageInfo();
  if (!info) { refresh(); return; }
  if (!activeCheck()) { markRows([], null); refresh(); return; }
  const rows = readRows(info);
  const signature = `${state.activeId}|${info.query}|${rows.map((r) => `${r.rank}:${r.title}`).join("|")}`;
  if (signature === lastSignature) return;
  lastSignature = signature;
  let ignored = false;
  try {
    await updateState((s) => {
      const check = s.checks.find((c) => c.id === s.activeId);
      if (!check) return { state: s };
      const r = recordPage(check, { query: info.query, perPage: info.perPage, rows });
      ignored = r.ignored;
      return { state: { ...s, checks: s.checks.map((c) => (c.id === check.id ? r.check : c)) } };
    });
  } catch (_) {
    notice = COPY.saveFailed;
  }
  if (ignored) notice = COPY.queryCap;
  markRows(rows, activeCheck());
  refresh();
}

function scheduleScan() {
  if (scanTimer) return;
  scanTimer = setTimeout(() => { scan().catch(() => {}); }, 250);
}

// ------------------------------------------------------------------ panel

function el(tag, props = {}, ...kids) {
  const n = document.createElement(tag);
  for (const [k, v] of Object.entries(props)) {
    if (v === undefined || v === null || v === false) continue;
    if (k === "text") n.textContent = v;
    else if (k === "class") n.className = v;
    else if (k.startsWith("on")) n.addEventListener(k.slice(2), v);
    else n.setAttribute(k, v === true ? "" : String(v));
  }
  for (const kid of kids) if (kid) n.appendChild(typeof kid === "string" ? document.createTextNode(kid) : kid);
  return n;
}

function btn(text, onClick, extra = {}) {
  // A stable id lets refresh() put keyboard focus back on the same button after the panel is rebuilt.
  const id = `su-coverage-b-${text.toLowerCase().replace(/[^a-z0-9]+/g, "-")}`;
  return el("button", { type: "button", id, class: "su-filter-clear su-coverage-btn", text, onclick: onClick, ...extra });
}

function download(name, mime, text) {
  const blob = new Blob([text], { type: mime });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = name;
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

function fileStamp() {
  return new Date().toISOString().slice(0, 10);
}

function statusCell(row) {
  const word = row.status === "found" ? COPY.found : row.status === "possible" ? COPY.possible : COPY.missing;
  return el("td", {}, el("span", { class: `su-coverage-status su-coverage-${row.status}`, text: word }));
}

function renderForm(wrap) {
  const nameId = "su-coverage-name";
  const listId = "su-coverage-list";
  const helpId = "su-coverage-list-help";
  const msg = el("p", { class: "su-coverage-note", role: "status", "aria-live": "polite" });
  const name = el("input", { type: "text", id: nameId, maxlength: 80, autocomplete: "off" });
  const list = el("textarea", { id: listId, rows: 8, spellcheck: "false", "aria-describedby": helpId });
  const start = btn(COPY.start, async () => {
    const parsed = parseKnownPapers(list.value);
    const notes = [];
    if (parsed.truncated) notes.push(COPY.truncated(parsed.total));
    if (parsed.skipped) notes.push(COPY.skipped(parsed.skipped));
    if (parsed.duplicates) notes.push(COPY.duplicates(parsed.duplicates));
    let error = "";
    try {
      await updateState((s) => {
        const r = createCheck(s, { name: name.value, papers: parsed.papers });
        error = r.error || "";
        return { state: r.state };
      });
    } catch (_) {
      error = COPY.saveFailed;
    }
    if (error) { msg.textContent = error; return; }
    notice = notes.join(" ");
    viewId = "";
    mode = "auto";
    lastSignature = "";
    await scan();
  });
  wrap.appendChild(el("div", { class: "su-coverage-form" },
    el("div", { class: "su-coverage-field" }, el("label", { for: nameId, text: COPY.nameLabel }), name),
    el("div", { class: "su-coverage-field" },
      el("label", { for: listId, text: COPY.listLabel }),
      el("p", { id: helpId, class: "su-coverage-note", text: COPY.listHelp }),
      list),
    el("div", { class: "su-coverage-actions" }, start, state.checks.length ? btn("Cancel", () => { mode = "auto"; refresh(); }) : null),
    el("p", { class: "su-coverage-note", text: COPY.cap }),
    msg));
}

function renderTable(check) {
  const rows = coverageRows(check);
  const table = el("table", { class: "su-coverage-table" });
  table.appendChild(el("caption", { class: "su-coverage-caption", text: COPY.tableCaption }));
  table.appendChild(el("thead", {}, el("tr", {},
    el("th", { scope: "col", text: COPY.colPaper }), el("th", { scope: "col", text: COPY.colStatus }), el("th", { scope: "col", text: COPY.colWhere }))));
  const body = el("tbody");
  for (const r of rows) {
    const label = r.paper.title || COPY.doiOnly;
    const first = el("td", {}, el("span", { class: "su-coverage-title", text: label }),
      r.paper.doi ? el("span", { class: "su-coverage-doi", text: r.paper.doi }) : null);
    const where = el("td", {});
    if (r.best) {
      where.appendChild(document.createTextNode(COPY.where(r.best)));
      if (r.status === "possible" && r.best.resultTitle) where.appendChild(el("span", { class: "su-coverage-doi", text: COPY.showsAs(r.best.resultTitle) }));
    }
    body.appendChild(el("tr", {}, first, statusCell(r), where));
  }
  table.appendChild(body);
  return el("div", { class: "su-coverage-tablewrap", tabindex: "0", role: "region", "aria-label": COPY.tableCaption }, table);
}

function renderCompare(check) {
  if (check.queries.length < 2) return null;
  const keys = check.queries.map((q) => q.key);
  if (!keys.includes(compareKeys[0])) compareKeys[0] = keys[0];
  if (!keys.includes(compareKeys[1]) || compareKeys[1] === compareKeys[0]) compareKeys[1] = keys.find((k) => k !== compareKeys[0]);
  const select = (id, label, idx) => {
    const s = el("select", { id, onchange: (e) => { compareKeys[idx] = e.target.value; refresh(); } },
      ...check.queries.map((q) => el("option", { value: q.key, text: q.q, selected: q.key === compareKeys[idx] })));
    s.value = compareKeys[idx];
    return el("div", { class: "su-coverage-field" }, el("label", { for: id, text: label }), s);
  };
  const cmp = compareQueries(check, compareKeys[0], compareKeys[1]);
  const list = (title, items) => el("div", { class: "su-coverage-group" },
    el("h4", { class: "su-coverage-subheading", text: `${title} (${items.length})` }),
    items.length
      ? el("ul", {}, ...items.map((i) => el("li", { text: `${i.paper.title || i.paper.doi}${i.kindA === "possible" || i.kindB === "possible" ? " (possible match)" : ""}` })))
      : el("p", { class: "su-coverage-note", text: COPY.none }));
  return el("section", { class: "su-coverage-compare", "aria-label": COPY.compareHeading },
    el("h3", { class: "su-coverage-subheading", text: COPY.compareHeading }),
    el("div", { class: "su-coverage-selects" }, select("su-coverage-qa", COPY.compareA, 0), select("su-coverage-qb", COPY.compareB, 1)),
    list(COPY.onlyIn(cmp.a ? cmp.a.q : ""), cmp.onlyA),
    list(COPY.onlyIn(cmp.b ? cmp.b.q : ""), cmp.onlyB),
    list(COPY.both, cmp.both),
    list(COPY.neither, cmp.neither),
    el("p", { class: "su-coverage-note", text: COPY.compareNote }));
}

function renderCheck(wrap) {
  const check = state.checks.find((c) => c.id === (viewId || state.activeId)) || state.checks[state.checks.length - 1];
  const isActive = check.id === state.activeId;
  const select = el("select", { id: "su-coverage-pick", onchange: async (e) => {
    viewId = e.target.value;
    refresh();
  } }, ...state.checks.map((c) => el("option", { value: c.id, text: `${checkLabel(c)}${c.id === state.activeId ? " (active)" : ""}`, selected: c.id === check.id })));
  select.value = check.id;
  wrap.appendChild(el("div", { class: "su-coverage-field" }, el("label", { for: "su-coverage-pick", text: COPY.checkLabel }), select));
  wrap.appendChild(el("p", { class: "su-coverage-note", text: isActive ? COPY.active : COPY.paused }));
  const actions = el("div", { class: "su-coverage-actions" });
  actions.appendChild(isActive
    ? btn(COPY.pause, async () => { await updateState((s) => ({ state: setActive(s, "") })); lastSignature = ""; markRows([], null); refresh(); })
    : btn(COPY.makeActive, async () => { await updateState((s) => ({ state: setActive(s, check.id) })); lastSignature = ""; await scan(); }));
  actions.appendChild(btn(COPY.newCheck, () => { mode = "new"; refresh(); }));
  actions.appendChild(btn(COPY.reset, async () => {
    if (!window.confirm(COPY.confirmReset)) return;
    await updateState((s) => ({ state: resetResults(s, check.id) }));
    lastSignature = "";
    notice = "";
    await scan();
  }));
  actions.appendChild(btn(COPY.remove, async () => {
    if (!window.confirm(COPY.confirmDelete)) return;
    await updateState((s) => ({ state: deleteCheck(s, check.id) }));
    viewId = "";
    lastSignature = "";
    if (!activeCheck()) markRows([], null);
    refresh();
  }, { class: "su-filter-clear su-coverage-btn su-coverage-danger" }));
  wrap.appendChild(actions);

  const s = summarize(check);
  wrap.appendChild(el("p", { class: "su-coverage-headline", role: "status", "aria-live": "polite", text: s.headline }));
  if (notice) wrap.appendChild(el("p", { class: "su-coverage-note", text: notice }));
  wrap.appendChild(renderTable(check));
  wrap.appendChild(el("div", { class: "su-coverage-actions" },
    btn(COPY.exportCsv, () => download(`coverage-check-${fileStamp()}.csv`, "text/csv;charset=utf-8", toCsv(check))),
    btn(COPY.exportMd, () => download(`coverage-check-${fileStamp()}.md`, "text/markdown;charset=utf-8", toMarkdown(check)))));
  const cmp = renderCompare(check);
  if (cmp) wrap.appendChild(cmp);
}

function updateButtonLabel() {
  if (!button) return;
  const check = activeCheck();
  if (!check || !check.queries.length) { button.textContent = COPY.button; return; }
  const s = summarize(check);
  button.textContent = `${COPY.button}: ${s.found} of ${s.total}`;
}

function refresh() {
  updateButtonLabel();
  if (!panel || panel.hidden) return;
  const wantForm = !state.checks.length || mode === "new";
  // A form being filled in is never rebuilt under the user's hands (a background update must not erase a half-typed list).
  if (wantForm && panel.querySelector(".su-coverage-form")) return;
  const active = document.activeElement;
  const focusId = active && active.id && panel.contains(active) ? active.id : "";
  panel.textContent = "";
  panel.appendChild(el("div", { class: "su-coverage-head" },
    el("h2", { class: "su-coverage-heading", id: "su-coverage-heading", text: COPY.heading }),
    btn(COPY.close, () => closePanel(), { "aria-label": "Close the coverage check panel" })));
  panel.appendChild(el("p", { class: "su-coverage-note", text: COPY.intro }));
  const wrap = el("div", { class: "su-coverage-body" });
  if (wantForm) renderForm(wrap); else renderCheck(wrap);
  panel.appendChild(wrap);
  if (focusId) {
    const again = document.getElementById(focusId);
    if (again && panel.contains(again)) again.focus();
    else {
      const first = panel.querySelector("select, textarea, button");
      if (first) first.focus();
    }
  }
}

function closePanel() {
  if (!panel) return;
  panel.hidden = true;
  if (button) { button.setAttribute("aria-expanded", "false"); button.focus(); }
}

/** Closes the panel without moving focus, for when another panel opens in its place. */
export function hidePanel() {
  if (!panel || panel.hidden) return;
  panel.hidden = true;
  if (button) button.setAttribute("aria-expanded", "false");
}

/** Opens or closes the panel. */
export async function togglePanel() {
  if (!panel) return;
  if (!panel.hidden) { closePanel(); return; }
  state = await loadState();
  mode = state.checks.length ? "auto" : "new";
  panel.hidden = false;
  if (button) button.setAttribute("aria-expanded", "true");
  refresh();
  const first = panel.querySelector(".su-coverage-body input, .su-coverage-body select, .su-coverage-body button");
  if (first) first.focus();
}

/**
 * Sets the feature up on a results page: the panel under `anchor`, the button's behaviour, the comparison of the page
 * with the active check, and a watch for rows added later (the filter bar's "Load more pages").
 */
export async function initCoverageCheck({ button: btnEl, anchor } = {}) {
  if (initialized) return;
  initialized = true;
  button = btnEl || null;
  panel = el("section", { id: PANEL_ID, class: "su-coverage", hidden: true, "aria-labelledby": "su-coverage-heading" });
  const list = document.getElementById("gs_res_ccl_mid");
  if (anchor && anchor.parentNode) anchor.parentNode.insertBefore(panel, anchor.nextSibling);
  else if (list && list.parentNode) list.parentNode.insertBefore(panel, list);
  else document.body.appendChild(panel);
  if (button) {
    button.setAttribute("aria-controls", PANEL_ID);
    button.setAttribute("aria-expanded", "false");
  }
  state = await loadState();
  updateButtonLabel();
  try {
    chrome.storage.onChanged.addListener((changes, area) => {
      if (area !== "local" || !changes[COVERAGE_KEY]) return;
      const next = normalizeState(changes[COVERAGE_KEY].newValue);
      if (JSON.stringify(next) === JSON.stringify({ checks: state.checks, activeId: state.activeId })) return;
      state = next;
      lastSignature = "";
      refresh();
      scheduleScan();
    });
  } catch (_) { /* the page was cut off from the extension; nothing to listen to */ }
  const target = list || document.body;
  observer = new MutationObserver((mutations) => {
    if (mutations.some((m) => Array.from(m.addedNodes).some((n) => n.nodeType === 1 && (n.matches?.(ROW_SELECTOR) || n.querySelector?.(ROW_SELECTOR))))) scheduleScan();
  });
  observer.observe(target, { childList: true, subtree: true });
  await scan();
}

export { queryKey };
