// Search string translator page (free). Everything runs on this page: the strings are built from the text typed
// here, saved searches live in chrome.storage.local, and no request is made. "Open in Scholar" only opens a
// new tab when pressed. The translation logic is in src/common/search-translator.js.
import { getSettings, getTranslatorSearches, updateTranslatorSearches } from "../common/storage.js";
import { applyPageTheme, normalizeThemeChoice, watchPageTheme } from "../common/theme.js";
import {
  MAX_BLOCKS,
  MAX_SAVED_SEARCHES,
  exportSaved,
  mergeImported,
  normalizeSavedSearch,
  parseSavedImport,
  removeSaved,
  scholarSearchUrl,
  searchesToMarkdown,
  translateSearch,
  upsertSaved
} from "../common/search-translator.js";

const el = (id) => document.getElementById(id);

// Draft state. Each block: { terms: string, scope: "tiab" | "title" }.
let blocks = [{ terms: "", scope: "tiab" }, { terms: "", scope: "tiab" }];
let saved = [];

function node(tag, text, className) {
  const n = document.createElement(tag);
  if (text != null) n.textContent = String(text);
  if (className) n.className = className;
  return n;
}

function say(id, msg) {
  el(id).textContent = msg;
}

function currentSpec() {
  return {
    blocks: blocks.map((b) => ({ terms: b.terms, scope: b.scope })),
    not: { terms: el("notTerms").value, scope: el("notScope").value },
    variants: el("variants").value,
    scopusPhrase: el("scopusPhrase").value
  };
}

function loadSpec(rec) {
  blocks = rec.blocks.length ? rec.blocks.map((b) => ({ terms: b.terms, scope: b.scope })) : [{ terms: "", scope: "tiab" }];
  el("notTerms").value = rec.not.terms;
  el("notScope").value = rec.not.scope;
  el("variants").value = rec.variants;
  el("scopusPhrase").value = rec.scopusPhrase;
  renderBlocks();
  renderOutputs();
}

async function copyText(text, statusId) {
  try {
    await navigator.clipboard.writeText(text);
    if (statusId) say(statusId, "Copied.");
    return true;
  } catch {
    if (statusId) say(statusId, "Copy failed. Select the text and copy it yourself.");
    return false;
  }
}

function download(filename, mime, text) {
  const url = URL.createObjectURL(new Blob([text], { type: mime }));
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  a.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

// ── Blocks ───────────────────────────────────────────────────────────────────

function renderBlocks() {
  const box = el("blocks");
  box.textContent = "";
  blocks.forEach((b, i) => {
    const fs = node("fieldset", null, "st-block");
    fs.appendChild(node("legend", `Block ${i + 1}`));

    const label = node("label", "Terms (one per line)", "st-label");
    label.htmlFor = `terms${i}`;
    const ta = node("textarea", null, "tool-text");
    ta.id = `terms${i}`;
    ta.rows = 3;
    ta.spellcheck = false;
    ta.value = b.terms;
    ta.placeholder = i === 0 ? 'e.g. machine learning\n"neural network*"' : 'e.g. healthcare\nclinical*';
    ta.addEventListener("input", () => {
      b.terms = ta.value;
      renderOutputs();
    });

    const head = node("div", null, "st-head");
    const sl = node("label", "Search in", "st-label");
    sl.htmlFor = `scope${i}`;
    const sel = node("select");
    sel.id = `scope${i}`;
    for (const [v, t] of [["tiab", "Title and abstract"], ["title", "Title only"]]) {
      const o = node("option", t);
      o.value = v;
      sel.appendChild(o);
    }
    sel.value = b.scope;
    sel.addEventListener("change", () => {
      b.scope = sel.value;
      renderOutputs();
    });
    const rm = node("button", "Remove block", "btn");
    rm.type = "button";
    rm.setAttribute("aria-label", `Remove block ${i + 1}`);
    rm.addEventListener("click", () => {
      blocks.splice(i, 1);
      if (!blocks.length) blocks.push({ terms: "", scope: "tiab" });
      renderBlocks();
      renderOutputs();
      el("addBlock").focus();
    });
    head.append(sl, sel, rm);

    fs.append(label, ta, head);
    box.appendChild(fs);
  });
  el("addBlock").disabled = blocks.length >= MAX_BLOCKS;
}

// ── Outputs ──────────────────────────────────────────────────────────────────

function renderOutputs() {
  const out = translateSearch(currentSpec());
  const box = el("outputs");
  box.textContent = "";
  el("emptyNote").hidden = !out.empty;
  if (out.empty) return;
  for (const r of out.results) {
    const sec = node("section", null, "st-out");
    const hid = `out-${r.id}`;
    sec.setAttribute("aria-labelledby", hid);
    const h = node("h3", r.label);
    h.id = hid;
    sec.appendChild(h);

    const addQuery = (query, label, length) => {
      if (label) sec.appendChild(node("p", label, "st-meta"));
      const pre = node("pre", query || "(nothing to write)", "st-query");
      pre.setAttribute("aria-label", `${r.label} string${label ? `, ${label}` : ""}`);
      pre.tabIndex = 0;
      sec.appendChild(pre);
      const row = node("div", null, "st-actions");
      const copy = node("button", "Copy", "btn");
      copy.type = "button";
      copy.disabled = !query;
      const st = node("span", null, "sub");
      st.setAttribute("role", "status");
      copy.addEventListener("click", async () => {
        st.textContent = (await copyText(query)) ? "Copied." : "Copy failed. Select the text and copy it yourself.";
      });
      row.appendChild(copy);
      if (r.id === "scholar") {
        const open = node("button", "Open in Scholar", "btn");
        open.type = "button";
        open.disabled = !query;
        open.addEventListener("click", () => {
          window.open(scholarSearchUrl(query), "_blank", "noopener,noreferrer");
        });
        row.appendChild(open);
      }
      if (length != null) row.appendChild(node("span", `${length} characters`, "st-meta"));
      row.appendChild(st);
      sec.appendChild(row);
    };

    addQuery(r.query, null, r.id === "scholar" ? r.length : null);
    for (const a of r.alternates || []) addQuery(a.query, a.label, a.length);

    if (r.warnings.length) {
      const ul = node("ul", null, "st-warn");
      ul.setAttribute("aria-label", `Warnings for ${r.label}`);
      for (const w of r.warnings) ul.appendChild(node("li", w));
      sec.appendChild(ul);
    }
    box.appendChild(sec);
  }
}

// ── Saved searches ───────────────────────────────────────────────────────────

function renderSaved() {
  const ul = el("savedList");
  ul.textContent = "";
  if (!saved.length) {
    ul.appendChild(node("li", "No saved searches yet."));
    return;
  }
  for (const rec of saved) {
    const li = node("li");
    li.appendChild(node("span", rec.name, "st-name"));
    const load = node("button", "Load", "btn");
    load.type = "button";
    load.setAttribute("aria-label", `Load ${rec.name}`);
    load.addEventListener("click", () => {
      loadSpec(rec);
      el("searchName").value = rec.name;
      say("saveStatus", `Loaded "${rec.name}".`);
    });
    const del = node("button", "Delete", "btn");
    del.type = "button";
    del.setAttribute("aria-label", `Delete ${rec.name}`);
    del.addEventListener("click", async () => {
      saved = await updateTranslatorSearches((list) => removeSaved(list, rec.id));
      renderSaved();
      say("saveStatus", `Deleted "${rec.name}".`);
    });
    li.append(load, del);
    ul.appendChild(li);
  }
}

async function saveCurrent() {
  const name = el("searchName").value;
  const rec = normalizeSavedSearch({ name, ...currentSpec() });
  if (!rec) {
    say("saveStatus", "Type a name first.");
    return;
  }
  let capped = false;
  saved = await updateTranslatorSearches((list) => {
    const r = upsertSaved(list, rec, MAX_SAVED_SEARCHES);
    capped = r.capped;
    return r.list;
  });
  renderSaved();
  say("saveStatus", capped ? `Saved. The oldest search was dropped to stay within ${MAX_SAVED_SEARCHES}.` : `Saved "${rec.name}".`);
}

async function importFile(e) {
  const file = e.target.files && e.target.files[0];
  e.target.value = "";
  if (!file) return;
  if (file.size > 2_000_000) {
    say("saveStatus", "That file is too large.");
    return;
  }
  const parsed = parseSavedImport(await file.text());
  if (!parsed.ok) {
    say("saveStatus", parsed.error);
    return;
  }
  let dropped = 0;
  saved = await updateTranslatorSearches((list) => {
    const m = mergeImported(list, parsed.searches, MAX_SAVED_SEARCHES);
    dropped = m.dropped;
    return m.list;
  });
  renderSaved();
  const parts = [`Imported ${parsed.searches.length} search${parsed.searches.length === 1 ? "" : "es"}`];
  if (parsed.skipped) parts.push(`${parsed.skipped} skipped`);
  if (dropped) parts.push(`oldest searches dropped to stay within ${MAX_SAVED_SEARCHES}`);
  say("saveStatus", parts.join("; ") + ".");
}

function todayIso() {
  const d = new Date();
  const p = (n) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}`;
}

async function copyMarkdown() {
  const list = saved;
  if (!list.length) {
    say("saveStatus", "Save a search first.");
    return;
  }
  const ok = await copyText(searchesToMarkdown(list, el("mdDate").value || todayIso()));
  say("saveStatus", ok ? `Copied ${list.length} search${list.length === 1 ? "" : "es"} as Markdown.` : "Copy failed.");
}

// ── Theme and start-up ───────────────────────────────────────────────────────

let theme = "auto";
function initTheme() {
  getSettings()
    .then((s) => {
      theme = normalizeThemeChoice(s.theme);
      watchPageTheme(document, () => theme);
    })
    .catch(() => {});
  chrome.storage.onChanged.addListener((changes, area) => {
    if (area !== "local") return;
    if (changes.settings?.newValue) {
      theme = normalizeThemeChoice(changes.settings.newValue.theme);
      applyPageTheme(document, theme);
    }
  });
}

async function init() {
  initTheme();
  el("mdDate").value = todayIso();
  renderBlocks();
  renderOutputs();
  for (const id of ["notTerms", "notScope", "variants", "scopusPhrase"]) {
    el(id).addEventListener("input", renderOutputs);
    el(id).addEventListener("change", renderOutputs);
  }
  el("addBlock").addEventListener("click", () => {
    if (blocks.length >= MAX_BLOCKS) return;
    blocks.push({ terms: "", scope: "tiab" });
    renderBlocks();
    renderOutputs();
    el(`terms${blocks.length - 1}`).focus();
  });
  el("saveSearch").addEventListener("click", saveCurrent);
  el("searchName").addEventListener("keydown", (e) => {
    if (e.key === "Enter") saveCurrent();
  });
  el("exportJson").addEventListener("click", () => {
    download("search-translator-searches.json", "application/json", exportSaved(saved));
  });
  el("importFile").addEventListener("change", importFile);
  el("copyMarkdown").addEventListener("click", copyMarkdown);
  saved = await getTranslatorSearches();
  renderSaved();
}

init();
