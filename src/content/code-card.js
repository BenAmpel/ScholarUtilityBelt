/**
 * The preview card for the "Code" link on a result: the repository's name, description, facts and top-level files.
 *
 * Opens when the pointer rests on the link or the keyboard reaches it, and asks nothing before that. The link keeps
 * working as a link (new tab); the card adds nothing that is only reachable with a mouse, so it is a tooltip: it takes
 * no focus, Escape closes it, and the pointer can move onto it. Touch gets the plain link. One card serves the page.
 *
 * Everything shown comes from the repository's owner, so it is only ever set as text.
 */
import { factsLine } from "../common/code-repo.js";

const OPEN_MS = 300;
const CLOSE_MS = 200;
const GAP = 6;
const EDGE = 8;
const CARD_ID = "su-code-card";
const SVG_NS = "http://www.w3.org/2000/svg";
const FOLDER = "M1.5 3.5h4l1.5 1.5h7.5v8h-13z";
const FILE = "M3.5 1.5h6l3 3v10h-9z";

const TYPE_LABEL = { repository: "", model: " model", dataset: " dataset", space: " Space" };
const STATUS_TEXT = {
  missing: "This repository was not found. It may be private, renamed or deleted.",
  limited: "Preview limit reached for now. Click to open it.",
  failed: "No preview right now. Click to open it.",
  none: "Click to open it.",
};

let current = null; // { trigger, info, card, run }
let openTimer = null;
let closeTimer = null;
let waiting = null; // the trigger openTimer is for

function el(tag, className, text) {
  const n = document.createElement(tag);
  if (className) n.className = className;
  if (text != null) n.textContent = text;
  return n;
}

function icon(path) {
  const svg = document.createElementNS(SVG_NS, "svg");
  svg.setAttribute("viewBox", "0 0 16 16");
  svg.setAttribute("aria-hidden", "true");
  const p = document.createElementNS(SVG_NS, "path");
  p.setAttribute("d", path);
  svg.appendChild(p);
  return svg;
}

function fileList(files) {
  const ul = el("ul", "su-code-card-files");
  for (const f of files.list) {
    const li = el("li", f.dir ? "su-code-card-dir" : "");
    li.append(icon(f.dir ? FOLDER : FILE), el("span", "", f.name));
    ul.appendChild(li);
  }
  if (files.more) ul.appendChild(el("li", "su-code-card-more", `+${files.more} more`));
  else if (files.more === null) ul.appendChild(el("li", "su-code-card-more", "and more"));
  return ul;
}

function formatDay(ts) {
  return new Date(ts).toLocaleDateString("en-US", { month: "short", day: "numeric", year: "numeric" });
}

/** Fill the card from what is known: nothing yet (answer null), the facts, or why there are none. */
function draw(card, info, answer) {
  const { repo, source, others } = info;
  card.textContent = "";
  const head = el("div", "su-code-card-head");
  const name = el("span", "su-code-card-name");
  name.append(el("span", "su-code-card-owner", `${repo.owner}/`), el("strong", "", repo.name));
  head.append(name, el("span", "su-code-card-host", `${repo.hostLabel}${TYPE_LABEL[repo.type] || ""}`));
  card.appendChild(head);
  const facts = answer?.facts;
  if (facts) {
    const flags = [facts.archived && "Archived", facts.fork && "Fork"].filter(Boolean);
    if (flags.length) card.appendChild(el("div", "su-code-card-flags", flags.join(" · ")));
    if (facts.description) {
      const d = el("div", "su-code-card-desc", facts.description);
      d.dir = "auto";
      card.appendChild(d);
    }
    const line = factsLine(repo, facts);
    if (line) card.appendChild(el("div", "su-code-card-facts", line));
    if (answer.files?.list?.length) card.appendChild(fileList(answer.files));
  } else {
    card.appendChild(el("div", "su-code-card-status", answer ? STATUS_TEXT[answer.status] || STATUS_TEXT.failed : "Loading…"));
  }
  const foot = [source];
  if (answer?.staleFrom) foot.push(`details from ${formatDay(answer.staleFrom)}`);
  card.appendChild(el("div", "su-code-card-source", foot.filter(Boolean).join(" · ")));
  if (others?.length) card.appendChild(el("div", "su-code-card-source", `Also named: ${others.join(", ")}`));
}

function getCard() {
  let card = document.getElementById(CARD_ID);
  if (card) return card;
  card = el("div", "su-code-card");
  card.id = CARD_ID;
  card.setAttribute("role", "tooltip");
  card.hidden = true;
  card.addEventListener("pointerenter", () => clearTimeout(closeTimer));
  card.addEventListener("pointerleave", scheduleClose);
  // A click on the repository's name does what the link does. The rest, file names included, is only for reading.
  card.addEventListener("click", (e) => { if (e.target.closest(".su-code-card-name")) current?.trigger.click(); });
  document.body.appendChild(card);
  return card;
}

/** Below the link, or above it when there is more room there. It grows away from the link, so filling in never moves it. */
function place(card, trigger) {
  const r = trigger.getBoundingClientRect();
  const below = window.innerHeight - EDGE - (r.bottom + GAP);
  const above = r.top - GAP - EDGE;
  const down = below >= 260 || below >= above;
  card.style.left = `${Math.max(EDGE, Math.min(window.innerWidth - card.offsetWidth - EDGE, r.left))}px`;
  card.style.top = down ? `${r.bottom + GAP}px` : "auto";
  card.style.bottom = down ? "auto" : `${window.innerHeight - r.top + GAP}px`;
  card.style.maxHeight = `${Math.max(120, down ? below : above)}px`;
  card.classList.toggle("su-code-card-up", !down);
}

function onKey(e) {
  if (e.key !== "Escape") return;
  e.stopPropagation();
  closeCodeCard();
}

export function closeCodeCard() {
  clearTimeout(openTimer);
  clearTimeout(closeTimer);
  waiting = null;
  if (!current) return;
  current.card.hidden = true;
  current.trigger.removeAttribute("aria-describedby");
  current = null;
  document.removeEventListener("keydown", onKey, true);
  window.removeEventListener("scroll", closeCodeCard);
}

function scheduleClose() {
  clearTimeout(openTimer);
  waiting = null;
  clearTimeout(closeTimer);
  closeTimer = setTimeout(closeCodeCard, CLOSE_MS);
}

async function open(trigger, info, ask) {
  closeCodeCard();
  if (!trigger.isConnected) return;
  const card = getCard();
  const run = { trigger, info, card };
  current = run;
  // An answer for a card that has since closed or moved to another link is dropped.
  const show = (answer) => {
    if (current !== run) return false;
    if (!trigger.isConnected) { closeCodeCard(); return false; }
    draw(card, info, answer);
    return true;
  };
  const asks = info.lookups && info.repo.preview;
  show(asks ? null : { status: "none" });
  card.hidden = false;
  place(card, trigger);
  trigger.setAttribute("aria-describedby", CARD_ID);
  document.addEventListener("keydown", onKey, true);
  window.addEventListener("scroll", closeCodeCard, { passive: true });
  if (!asks) return;
  const facts = await ask("facts");
  if (!show(facts || { status: "failed" }) || facts?.status !== "ok" || facts.files || facts.staleFrom) return;
  const files = await ask("files");
  if (files?.status === "ok" && files.files) show(files);
}

/**
 * Give one "Code" link its card.
 * @param {HTMLAnchorElement} trigger
 * @param {{repo: object, source: string, others?: string[], lookups: boolean}} info  `repo` from parseRepoUrl();
 *   `lookups` false shows the card without asking the host anything.
 * @param {{sendMessage: (m: object) => Promise<any>}} deps
 */
export function attachCodeCard(trigger, info, { sendMessage }) {
  const ask = async (part) => {
    try { return await sendMessage({ action: "codePreview", url: info.repo.url, part }); } catch { return null; }
  };
  const openSoon = () => {
    clearTimeout(closeTimer);
    if (current?.trigger === trigger || waiting === trigger) return;
    clearTimeout(openTimer);
    waiting = trigger;
    openTimer = setTimeout(() => { waiting = null; open(trigger, info, ask); }, OPEN_MS);
  };
  trigger.addEventListener("pointerenter", (e) => { if (e.pointerType !== "touch") openSoon(); });
  trigger.addEventListener("pointerleave", () => { if (!trigger.matches(":focus-visible")) scheduleClose(); });
  trigger.addEventListener("focus", () => { if (trigger.matches(":focus-visible")) openSoon(); });
  // A press inside the card takes focus from the link; the card stays while the pointer is on it.
  trigger.addEventListener("blur", () => { if (!(current?.trigger === trigger && current.card.matches(":hover"))) scheduleClose(); });
  trigger.addEventListener("click", closeCodeCard);
}
