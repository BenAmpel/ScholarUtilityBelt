/**
 * The dialog shown before anything sends a user to a payment page. A locked feature's
 * button opens this first: it names the feature, the price and how Pro is unlocked.
 * "Start 14-day free trial" (the main button while the trial is unused) opens the
 * ExtensionPay trial page, "See plans" opens the extension's own plans page
 * (src/library/pro.html), "Not now" closes it.
 *
 * Plain DOM, text set with textContent only. Styling is class-based (src/common/pro-prompt.css;
 * the same rules are in content.css for Scholar pages, where a stylesheet link would depend on
 * the page's CSP). Extension pages get the stylesheet linked automatically.
 */

export const TRIAL_LABEL = "Start 14-day free trial";
export const PLANS_LABEL = "See plans";

// Written out rather than imported: this module is loaded on Scholar pages from dist/ with no bundling, and an
// import would need another web-accessible file. tests/pro-prompt.test.mjs checks it against src/common/pro-plans.js.
export const PRICE_SUMMARY = "$3 a month, $20 a year or $40 once";

export const PRO_FEATURE_LABELS = {
  compareAuthors: "Author compare",
  citationLineage: "Idea lineage",
  extendedBibliometrics: "The extended bibliometrics",
  narrativeCv: "The research summary",
  reviewWorkspace: "The systematic-review workspace",
  citationGraph: "The citation graph",
  popReport: "The Publish-or-Perish report",
  referenceImport: "Reference import",
  riskOfBias: "The risk-of-bias grid",
  screeningAgreement: "The screening agreement report",
  evidenceMatrix: "The evidence matrix",
  reviewSnapshots: "Review snapshots",
  claimEvidenceChips: "Claim-evidence chips",
  reproSignals: "Reproducibility signals",
  readingOrder: "Reading order",
  triageCard: "The triage card",
  askShortlist: "Ask my shortlist",
  bibliographyCheck: "The bibliography checker",
  tenurePacket: "The profile report",
  collectionPackets: "Collection packets",
  librarySimilarity: "The similar-papers and duplicate finder",
  watchLists: "Watch lists",
  zoteroExport: "Zotero export",
  obsidianExport: "Obsidian export",
  latexPack: "The LaTeX citation pack",
  wordRefList: "The Word and Docs reference list",
  librarianReport: "The librarian batch report",
};

/** The words in the dialog, as data so they can be tested. */
export function proPromptCopy({ featureId = "", feature = "", trialUsed = false } = {}) {
  const label = String(feature || PRO_FEATURE_LABELS[featureId] || "This feature").trim();
  return {
    title: "Scholar Utility Belt Pro",
    body: trialUsed
      ? `${label} is part of Pro. Pro is ${PRICE_SUMMARY}.`
      : `${label} is part of Pro. Try every Pro feature free for 14 days. After that, Pro is ${PRICE_SUMMARY}.`,
    note: trialUsed ? "You have already used your free trial." : "The trial asks only for your email. No card, and nothing is charged when it ends.",
    showTrial: !trialUsed,
  };
}

let nextId = 0;

function sendBg(message) {
  return new Promise((resolve) => {
    try {
      chrome.runtime.sendMessage(message, (response) => {
        void chrome.runtime.lastError;
        resolve(response || {});
      });
    } catch {
      resolve({});
    }
  });
}

function ensureStylesheet(doc) {
  try {
    if (doc.location && doc.location.protocol === "chrome-extension:" && !doc.getElementById("su-pro-prompt-css")) {
      const link = doc.createElement("link");
      link.id = "su-pro-prompt-css";
      link.rel = "stylesheet";
      link.href = new URL("./pro-prompt.css", import.meta.url).href;
      doc.head.appendChild(link);
    }
  } catch {
    // Without the stylesheet the dialog is unstyled but still works.
  }
}

/**
 * @param {{ featureId?: string, feature?: string, trialUsed?: boolean }} [opts]
 * @returns {{ close: () => void }} handle; null when there is no document to draw in
 */
export function showProPrompt(opts = {}, doc = globalThis.document) {
  if (!doc || !doc.body) return null;
  ensureStylesheet(doc);
  doc.querySelectorAll(".su-pro-prompt-backdrop").forEach((el) => el.remove());

  let copy = proPromptCopy(opts);
  const id = `su-pro-prompt-title-${++nextId}`;
  const previousFocus = doc.activeElement;

  const backdrop = doc.createElement("div");
  backdrop.className = "su-pro-prompt-backdrop";
  const dialog = doc.createElement("div");
  dialog.className = "su-pro-prompt";
  dialog.setAttribute("role", "dialog");
  dialog.setAttribute("aria-modal", "true");
  dialog.setAttribute("aria-labelledby", id);

  const title = doc.createElement("h2");
  title.id = id;
  title.className = "su-pro-prompt-title";
  const body = doc.createElement("p");
  body.className = "su-pro-prompt-body";
  const note = doc.createElement("p");
  note.className = "su-pro-prompt-note";
  note.setAttribute("role", "status");
  const actions = doc.createElement("div");
  actions.className = "su-pro-prompt-actions";

  const trial = doc.createElement("button");
  trial.type = "button";
  trial.textContent = TRIAL_LABEL;
  const unlock = doc.createElement("button");
  unlock.type = "button";
  unlock.textContent = PLANS_LABEL;
  const later = doc.createElement("button");
  later.type = "button";
  later.className = "su-pro-prompt-btn";
  later.textContent = "Not now";

  const render = () => {
    title.textContent = copy.title;
    body.textContent = copy.body;
    note.textContent = copy.note;
    trial.hidden = !copy.showTrial;
    // The main button is the trial while it can be used, then the plans page.
    trial.className = "su-pro-prompt-btn su-pro-prompt-primary";
    unlock.className = copy.showTrial ? "su-pro-prompt-btn" : "su-pro-prompt-btn su-pro-prompt-primary";
  };
  render();

  const onKey = (e) => {
    if (e.key === "Escape") { e.stopPropagation(); close(); }
  };
  function close() {
    doc.removeEventListener("keydown", onKey, true);
    backdrop.remove();
    try { if (previousFocus && previousFocus.focus) previousFocus.focus(); } catch { /* element may be gone */ }
  }

  unlock.addEventListener("click", async () => {
    await sendBg(opts.featureId ? { action: "openUpsellModal", featureId: String(opts.featureId) } : { action: "openUpsellModal" });
    close();
  });
  trial.addEventListener("click", async () => {
    trial.disabled = true;
    const res = await sendBg({ action: "startTrial" });
    if (res.ok || res.reason === "already_paid") { close(); return; }
    trial.disabled = false;
    if (res.reason === "already_used") {
      copy = proPromptCopy({ ...opts, trialUsed: true });
      render();
      try { unlock.focus(); } catch { /* not focusable in this context */ }
    } else {
      note.textContent = "Couldn't open the trial page. Check your connection and try again.";
    }
  });
  later.addEventListener("click", close);
  backdrop.addEventListener("click", (e) => { if (e.target === backdrop) close(); });

  actions.append(trial, unlock, later);
  dialog.append(title, body, note, actions);
  backdrop.appendChild(dialog);
  doc.body.appendChild(backdrop);
  doc.addEventListener("keydown", onKey, true);
  try { (copy.showTrial ? trial : unlock).focus(); } catch { /* not focusable in this context */ }
  return { close };
}
