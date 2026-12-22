/**
 * Seen, saved and screened markers for Scholar result rows.
 *
 * Pure functions, no DOM and no storage. The content script records which results the user opens
 * (a map kept under one storage key), and shows a small marker on each row for: opened, saved,
 * and screened in a review project.
 *
 * Seen map shape (stored under SEEN_KEY, only ever on this device):
 *   { [key]: { firstSeen: ms, lastOpened: ms, opens: n } }
 * key is "cid:<Scholar cluster id>" when the row has one, else "t:<normalised title>".
 */

export const SEEN_KEY = "seenPapers";
export const SEEN_CAP = 20000;
export const SCREEN_STATUSES = ["include", "exclude", "maybe"];

/** Lowercase, letters and digits only, single spaces. Same idea as the row fingerprint in content.js. */
export function normalizeTitleKey(title) {
  const norm = String(title ?? "")
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, " ")
    .trim();
  return norm ? `t:${norm.slice(0, 200)}` : "";
}

/** Key a visit is recorded under: the cluster id when there is one, else the title key. "" when neither. */
export function seenKey({ clusterId, title } = {}) {
  const cid = String(clusterId ?? "").trim();
  if (cid) return `cid:${cid}`;
  return normalizeTitleKey(title);
}

/** Every key a row could have been recorded under, most specific first. */
export function seenKeys({ clusterId, title } = {}) {
  const out = [];
  const cid = String(clusterId ?? "").trim();
  if (cid) out.push(`cid:${cid}`);
  const t = normalizeTitleKey(title);
  if (t) out.push(t);
  return out;
}

function cleanEntry(e) {
  if (!e || typeof e !== "object") return null;
  const firstSeen = Number(e.firstSeen);
  const lastOpened = Number(e.lastOpened);
  if (!Number.isFinite(firstSeen) || !Number.isFinite(lastOpened) || firstSeen <= 0 || lastOpened <= 0) return null;
  const opens = Math.max(1, Math.floor(Number(e.opens)) || 1);
  return { firstSeen: Math.min(firstSeen, lastOpened), lastOpened, opens };
}

/** Looks a row up in the seen map; returns the entry or null. */
export function lookupSeen(seen, row) {
  if (!seen || typeof seen !== "object") return null;
  for (const k of seenKeys(row)) {
    const entry = cleanEntry(seen[k]);
    if (entry) return entry;
  }
  return null;
}

/** One pending visit, to be merged into the stored map later. */
export function recordVisit(pending, key, now) {
  if (!key || !pending) return pending;
  const t = Number(now);
  if (!Number.isFinite(t) || t <= 0) return pending;
  const prev = pending[key];
  pending[key] = prev
    ? { firstSeen: Math.min(prev.firstSeen, t), lastOpened: Math.max(prev.lastOpened, t), opens: prev.opens + 1 }
    : { firstSeen: t, lastOpened: t, opens: 1 };
  return pending;
}

/**
 * Evicts the entries with the oldest lastOpened until at most `cap` remain. Returns a new map when it
 * had to evict, the same object otherwise.
 */
export function capSeen(map, cap = SEEN_CAP) {
  const keys = Object.keys(map || {});
  if (keys.length <= cap) return map;
  const sorted = keys
    .map((k) => [k, Number(map[k]?.lastOpened) || 0])
    .sort((a, b) => b[1] - a[1])
    .slice(0, Math.max(0, cap));
  const out = {};
  for (const [k] of sorted) out[k] = map[k];
  return out;
}

/**
 * Merges pending visits into the stored map: firstSeen keeps the earliest, lastOpened the latest, and
 * opens add up. Malformed stored entries are dropped. The result is capped.
 */
export function mergeVisits(stored, pending, cap = SEEN_CAP) {
  const out = {};
  for (const [k, v] of Object.entries(stored && typeof stored === "object" ? stored : {})) {
    const e = cleanEntry(v);
    if (e) out[k] = e;
  }
  for (const [k, v] of Object.entries(pending && typeof pending === "object" ? pending : {})) {
    const e = cleanEntry(v);
    if (!e) continue;
    const prev = out[k];
    out[k] = prev
      ? { firstSeen: Math.min(prev.firstSeen, e.firstSeen), lastOpened: Math.max(prev.lastOpened, e.lastOpened), opens: prev.opens + e.opens }
      : e;
  }
  return capSeen(out, cap);
}

/** A reviewer-vote consensus, same rule as the review workspace: ties are a conflict. */
function consensus(votes) {
  if (!Array.isArray(votes) || !votes.length) return "unscreened";
  const counts = { include: 0, exclude: 0, maybe: 0 };
  for (const v of votes) if (v && counts[v.status] !== undefined) counts[v.status] += 1;
  const sorted = Object.entries(counts).sort((a, b) => b[1] - a[1]);
  if (sorted[0][1] === 0) return "unscreened";
  if (sorted[1][1] === sorted[0][1]) return "conflict";
  return sorted[0][0];
}

/** The screening status of one decision entry: override, then votes, then the plain status. */
export function decisionStatus(decision) {
  if (!decision || typeof decision !== "object") return "unscreened";
  if (SCREEN_STATUSES.includes(decision.overrideStatus)) return decision.overrideStatus;
  if (Array.isArray(decision.votes) && decision.votes.length) return consensus(decision.votes);
  return decision.status || "unscreened";
}

/**
 * Builds { [key]: "include" | "exclude" | "maybe" | "conflict" } from the review projects map. A paper is
 * reachable by its project id (the row key, "cid:..." for most) and by its title key. When several
 * projects decided the same paper, the most recently updated project wins. Unscreened papers are left out.
 */
export function buildScreenedMap(projects) {
  const list = Object.values(projects && typeof projects === "object" ? projects : {})
    .filter((p) => p && typeof p === "object")
    .sort((a, b) => String(a.updatedAt || "").localeCompare(String(b.updatedAt || "")));
  const out = {};
  for (const project of list) {
    const decisions = project.decisions && typeof project.decisions === "object" ? project.decisions : {};
    const papers = project.papers && typeof project.papers === "object" ? project.papers : {};
    for (const [id, decision] of Object.entries(decisions)) {
      const status = decisionStatus(decision);
      if (status !== "conflict" && !SCREEN_STATUSES.includes(status)) continue;
      out[id] = status;
      const tk = normalizeTitleKey(papers[id]?.title);
      if (tk) out[tk] = status;
    }
  }
  return out;
}

/** Screening status for a row, or "" when it is in no project's decisions. */
export function lookupScreened(screened, row) {
  if (!screened || typeof screened !== "object") return "";
  const keys = [];
  if (row?.key) keys.push(row.key);
  keys.push(...seenKeys(row));
  for (const k of keys) if (screened[k]) return screened[k];
  return "";
}

/** Local calendar date as YYYY-MM-DD. */
export function formatDay(ms) {
  const d = new Date(Number(ms));
  if (Number.isNaN(d.getTime())) return "";
  const p = (n) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}`;
}

/**
 * Markers to show on one row. Each is { kind, label, title }; label is visible text so meaning never
 * rests on colour alone. Order: screened, saved, opened.
 *   seenEntry: entry from lookupSeen or null; saved: boolean; screenedStatus: "" or a status.
 */
export function selectMarkers({ seenEntry, saved, screenedStatus } = {}) {
  const out = [];
  if (screenedStatus === "conflict") {
    out.push({ kind: "screened", status: "conflict", label: "Screened: conflict", title: "Screened in a review project; reviewers disagree" });
  } else if (SCREEN_STATUSES.includes(screenedStatus)) {
    out.push({ kind: "screened", status: screenedStatus, label: `Screened: ${screenedStatus}`, title: `Screened in a review project as ${screenedStatus}` });
  }
  if (saved) out.push({ kind: "saved", label: "Saved", title: "In your saved papers" });
  if (seenEntry) {
    const day = formatDay(seenEntry.lastOpened);
    const n = seenEntry.opens;
    const first = formatDay(seenEntry.firstSeen);
    let title = day ? `Opened ${day}` : "Opened";
    if (n > 1) title += `; ${n} times${first && first !== day ? `, first on ${first}` : ""}`;
    out.push({ kind: "opened", label: "Opened", title });
  }
  return out;
}

/** True when the row counts as opened for dimming. */
export function isOpened(seenEntry) {
  return !!seenEntry;
}

// --- Review progress, for resuming a review where it was left ---

function voteTime(v) {
  const t = Date.parse(v?.updatedAt || v?.createdAt || "");
  return Number.isFinite(t) ? t : 0;
}

/**
 * Quiet progress for one review project: { screened, total, included, lastKey }.
 *
 * total counts the project's papers; screened is every paper that is no longer unscreened (a reviewer
 * conflict counts as screened), the same numbers the workspace overview shows. lastKey is the paper with
 * the most recent timestamped vote, or null when no vote carries a time (overrides and decisions saved by
 * old versions have none).
 *
 * While the project is in blind mode only the active reviewer's own votes are counted, so the numbers
 * cannot reveal how the other reviewers voted.
 */
export function reviewProgress(project) {
  const out = { screened: 0, total: 0, included: 0, lastKey: null };
  if (!project || typeof project !== "object") return out;
  const papers = project.papers && typeof project.papers === "object" ? project.papers : {};
  const decisions = project.decisions && typeof project.decisions === "object" ? project.decisions : {};
  const blind = !!project.blindMode;
  const reviewerId = project.activeReviewerId || (Array.isArray(project.reviewers) && project.reviewers[0]?.id) || "you";
  let lastTime = 0;
  for (const id of Object.keys(papers)) {
    out.total += 1;
    const decision = decisions[id];
    const votes = Array.isArray(decision?.votes) ? decision.votes : [];
    let status;
    if (blind) {
      const own = votes.find((v) => v && v.reviewerId === reviewerId);
      status = own && SCREEN_STATUSES.includes(own.status) ? own.status : "unscreened";
    } else {
      status = decisionStatus(decision);
    }
    if (status === "unscreened" || (status !== "conflict" && !SCREEN_STATUSES.includes(status))) continue;
    out.screened += 1;
    if (status === "include") out.included += 1;
    for (const v of votes) {
      if (!v || (blind && v.reviewerId !== reviewerId) || !SCREEN_STATUSES.includes(v.status)) continue;
      const t = voteTime(v);
      if (t > lastTime) { lastTime = t; out.lastKey = id; }
    }
  }
  return out;
}

/** "Screened 18 of 42 · 5 included"; "" for an empty project. */
export function reviewProgressLine(progress) {
  const p = progress || {};
  if (!p.total) return "";
  return `Screened ${p.screened || 0} of ${p.total} · ${p.included || 0} included`;
}

/** True when the workspace should open at the last screened paper: some papers are still unscreened. */
export function shouldResumeReview(progress) {
  return !!progress && !!progress.lastKey && progress.screened < progress.total;
}
