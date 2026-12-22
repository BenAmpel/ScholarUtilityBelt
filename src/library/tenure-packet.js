// Research profile report page (Pro; formerly the "tenure packet"). Reads the snapshot the Scholar profile content
// script saved, builds the document, and offers .docx and print/PDF output. The reader can set a review period and
// leave out publications; both are remembered per profile.
import { showProPrompt } from "../common/pro-prompt.js";
import { canUseFeature, getEntitlementStatus } from "../common/entitlement.js";
import { buildDocx } from "../common/docx-writer.js";
import { buildTenurePacket, docxBlocks, normalizeSnapshot, packetFileName, packetToHtml, paperKey } from "../common/tenure-packet.js";
import { sampleSnapshot } from "../common/tenure-sample.js";

const DRAFT_KEY = "suTenurePacketDraft";
const SETTINGS_KEY = "suReportSettings";
const MAX_SAVED_PROFILES = 20;
const el = (id) => document.getElementById(id);

function downloadBytes(name, mime, bytes) {
  const url = URL.createObjectURL(new Blob([bytes], { type: mime }));
  const a = document.createElement("a");
  a.href = url;
  a.download = name;
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

/** The profile's user id from its URL, else its name: the key the report settings are saved under. */
export function profileSettingsKey(snapshot) {
  const url = String((snapshot && snapshot.profileUrl) || "");
  const m = url.match(/[?&]user=([A-Za-z0-9_-]+)/);
  return m ? `user:${m[1]}` : `name:${String((snapshot && snapshot.authorName) || "").trim().toLowerCase()}`;
}

async function loadSettings(key) {
  if (!key) return {};
  const got = await chrome.storage.local.get({ [SETTINGS_KEY]: {} }).catch(() => ({}));
  const all = got && got[SETTINGS_KEY] && typeof got[SETTINGS_KEY] === "object" ? got[SETTINGS_KEY] : {};
  return all[key] && typeof all[key] === "object" ? all[key] : {};
}

async function saveSettings(key, value) {
  if (!key) return;
  const got = await chrome.storage.local.get({ [SETTINGS_KEY]: {} }).catch(() => ({}));
  const all = got && got[SETTINGS_KEY] && typeof got[SETTINGS_KEY] === "object" ? { ...got[SETTINGS_KEY] } : {};
  all[key] = { ...value, savedAt: Date.now() };
  // Keep the most recent profiles only.
  const keys = Object.keys(all).sort((a, b) => (all[b].savedAt || 0) - (all[a].savedAt || 0));
  for (const k of keys.slice(MAX_SAVED_PROFILES)) delete all[k];
  await chrome.storage.local.set({ [SETTINGS_KEY]: all }).catch(() => {});
}

/**
 * Show the review-period and publication controls and redraw the report on every change.
 * `save` is null for the sample (nothing is stored).
 */
function setUpReport(snapshot, now, { sample = false, saved = {}, save = null } = {}) {
  const snap = normalizeSnapshot(snapshot);
  const thisYear = now.getFullYear();
  const years = snap.papers.map((p) => p.year).filter((y) => y != null);
  const firstYear = years.length ? Math.min(...years) : thisYear;
  const state = {
    reviewFrom: Number.isInteger(saved.reviewFrom) && saved.reviewFrom >= firstYear && saved.reviewFrom <= thisYear ? saved.reviewFrom : null,
    excluded: new Set(Array.isArray(saved.excluded) ? saved.excluded : []),
    checklist: saved.checklist === true
  };
  let packet = null;

  const select = el("reviewFrom");
  for (let y = thisYear; y >= firstYear; y--) {
    const o = document.createElement("option");
    o.value = String(y);
    o.textContent = String(y);
    select.appendChild(o);
  }
  select.value = state.reviewFrom == null ? "" : String(state.reviewFrom);

  // Publications, most cited first, each with a checkbox.
  const list = el("paperList");
  const ordered = snap.papers.slice().sort((a, b) => b.citations - a.citations);
  ordered.forEach((p, i) => {
    const key = paperKey(p);
    const li = document.createElement("li");
    const id = `paper-${i}`;
    const box = document.createElement("input");
    box.type = "checkbox";
    box.id = id;
    box.checked = !state.excluded.has(key);
    box.dataset.key = key;
    const label = document.createElement("label");
    label.htmlFor = id;
    const title = document.createElement("span");
    title.className = "report-paper-title";
    title.textContent = p.title || "Untitled";
    const meta = document.createElement("span");
    meta.className = "sub";
    meta.textContent = [p.year, `cited by ${p.citations.toLocaleString("en-US")}`].filter(Boolean).join(" · ");
    label.append(title, " ", meta);
    li.append(box, label);
    list.appendChild(li);
  });

  const render = () => {
    packet = buildTenurePacket(snapshot, now, { sample, reviewFrom: state.reviewFrom, excluded: [...state.excluded], checklist: state.checklist });
    el("docRoot").innerHTML = packetToHtml(packet);
    const n = snap.papers.length - packet.excludedCount;
    el("includedCount").textContent = packet.excludedCount ? `${n} of ${snap.papers.length} (${packet.excludedCount} left out)` : `all ${snap.papers.length}`;
    if (!sample) document.title = packet.title;
  };
  const changed = () => {
    render();
    if (save) {
      save({ reviewFrom: state.reviewFrom, excluded: [...state.excluded], checklist: state.checklist });
      el("settingsNote").textContent = "Saved for this profile. The next report for it starts with these choices.";
    }
  };
  select.addEventListener("change", () => {
    state.reviewFrom = select.value ? Number(select.value) : null;
    changed();
  });
  list.addEventListener("change", (e) => {
    const box = e.target;
    if (!box || box.type !== "checkbox" || !box.dataset.key) return;
    if (box.checked) state.excluded.delete(box.dataset.key);
    else state.excluded.add(box.dataset.key);
    changed();
  });
  const check = el("addChecklist");
  check.checked = state.checklist;
  check.addEventListener("change", () => {
    state.checklist = check.checked;
    changed();
  });
  el("includeAll").addEventListener("click", () => {
    state.excluded.clear();
    for (const box of list.querySelectorAll("input[type=checkbox]")) box.checked = true;
    changed();
  });
  el("adjust").hidden = false;
  if (state.reviewFrom != null || state.excluded.size || state.checklist) el("settingsNote").textContent = "Using the choices you saved for this profile.";
  render();
  return () => packet;
}

/** ?sample=1: a report for a made-up researcher, open to everyone, with no download (it is a preview). */
function showSample() {
  setUpReport(sampleSnapshot(), new Date(), { sample: true });
  document.title = "Sample profile report - Scholar Utility Belt";
  el("sampleCard").hidden = false;
  document.querySelector(".doc-wrap")?.classList.add("is-sample");
  el("samplePlans").addEventListener("click", () => {
    chrome.runtime.sendMessage({ action: "openUpsellModal", featureId: "tenurePacket" }, () => void chrome.runtime.lastError);
  });
}

async function init() {
  if (new URLSearchParams(location.search).get("sample") === "1") {
    showSample();
    return;
  }
  const allowed = await getEntitlementStatus({ needPurchased: true })
    .then((e) => canUseFeature("tenurePacket", e))
    .catch(() => false);
  if (!allowed) {
    el("lockedCard").hidden = false;
    el("unlockPro").addEventListener("click", () => showProPrompt({ featureId: "tenurePacket" }));
    return;
  }
  const draft = await chrome.storage.local.get({ [DRAFT_KEY]: null })
    .then((got) => got[DRAFT_KEY])
    .catch(() => null);
  if (!draft || !draft.snapshot) {
    el("emptyCard").hidden = false;
    return;
  }
  const created = draft.createdAt ? new Date(draft.createdAt) : new Date();
  const generatedAt = Number.isNaN(created.getTime()) ? new Date() : created;
  const key = profileSettingsKey(draft.snapshot);
  const saved = await loadSettings(key);
  const current = setUpReport(draft.snapshot, generatedAt, { saved, save: (v) => saveSettings(key, v) });
  el("actions").hidden = false;
  el("printPdf").addEventListener("click", () => window.print());
  el("downloadDocx").addEventListener("click", async () => {
    const packet = current();
    el("status").textContent = "Preparing…";
    const blocks = await docxBlocks(packet.blocks);
    const bytes = buildDocx(blocks, { title: packet.title, author: "Scholar Utility Belt", created: generatedAt, footer: `${packet.authorName} · Research profile report · ${packet.generatedLabel}` });
    downloadBytes(`${packetFileName(packet, generatedAt)}.docx`, "application/vnd.openxmlformats-officedocument.wordprocessingml.document", bytes);
    el("status").textContent = "Downloaded.";
  });
}

init();
