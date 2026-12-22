/**
 * Decides whether a user should be grandfathered (keep all current
 * features free forever) based on how the extension was loaded.
 *
 * `reason` is `details.reason` from chrome.runtime.onInstalled:
 *   "install"              — brand new installation, no prior data.
 *   "update"                — already installed, updating to a new version.
 *   "chrome_update"         — Chrome itself updated; treat as update (existing user).
 *   "shared_module_update"  — treat as update (existing user).
 *
 * `existingValue` is whatever is already stored under the `grandfathered`
 * key, or `undefined` if it has never been set. Once set, it must never
 * change — this guards against a listener firing more than once.
 *
 * Scope of the promise: grandfathering covers the Pro features that existed
 * when Pro launched (the "legacy" entries in PRO_FEATURES below), not
 * features added afterwards. Those are "new" and need a real purchase, trial
 * or App Pass for everyone, grandfathered or not — see canUseFeature().
 */
export function decideGrandfathered(reason, existingValue) {
  if (existingValue !== undefined) return existingValue;
  return reason !== "install";
}

/**
 * Free trial length. ExtensionPay's trial page is opened with a matching
 * period string, and the trial itself is enforced here: ExtPay only reports
 * `trialStartedAt`, it doesn't end the trial for us.
 */
export const TRIAL_DAYS = 14;
const DAY_MS = 24 * 60 * 60 * 1000;

/** ms timestamp when a trial that started at `trialStartedAt` ends, or null if there is none. */
export function trialEndsAt(trialStartedAt) {
  if (!trialStartedAt) return null;
  const started = new Date(trialStartedAt).getTime();
  return Number.isFinite(started) ? started + TRIAL_DAYS * DAY_MS : null;
}

export function isTrialActive(extpayUser, now = Date.now()) {
  const ends = trialEndsAt(extpayUser?.trialStartedAt);
  return ends !== null && now < ends;
}

/**
 * Shapes the final entitlement status shown across the extension's UI.
 *
 * `paid` means "may use the legacy Pro features" (what every existing gate
 * checks). `purchased` is stricter: a real purchase, an active trial or an
 * active App Pass — never grandfathering alone. New Pro features gate on
 * `purchased` via canUseFeature().
 *
 * `grandfathered` always wins for display (a paying-but-also-grandfathered
 * user is still just "grandfathered": they don't need to see a subscription
 * status for a purchase they didn't need to make), but `purchased` still
 * reflects what they actually bought. Only filled in when the caller passed
 * ExtPay/App Pass state (the service worker skips those lookups for
 * grandfathered users unless asked, so the common path stays offline).
 */
/**
 * How long an ExtensionPay answer stays good when ExtensionPay cannot be reached. ExtPay keeps
 * the last user it fetched, but throws on a network failure instead of returning it, so without
 * this a paying user who is offline (or whose connection hangs) is treated as free and every
 * "new" Pro feature locks.
 */
export const EXTPAY_OFFLINE_GRACE_DAYS = 14;

/**
 * The user to trust when ExtensionPay is unreachable, or null.
 * `cached` is ExtPay's stored `extensionpay_user` (dates as strings); `lastOkAt` is when a live
 * lookup last succeeded (ms), null when unknown. A cancelled subscription is not trusted.
 */
export function offlineExtpayUser(cached, lastOkAt, now = Date.now()) {
  if (!cached || typeof cached !== "object") return null;
  if (lastOkAt != null && !(now - Number(lastOkAt) < EXTPAY_OFFLINE_GRACE_DAYS * DAY_MS)) return null;
  const user = { ...cached };
  for (const key of ["paidAt", "trialStartedAt", "installedAt", "subscriptionCancelAt"]) {
    if (typeof user[key] === "string") {
      const d = new Date(user[key]);
      user[key] = Number.isNaN(d.getTime()) ? null : d;
    }
  }
  if (user.subscriptionStatus === "canceled") user.paid = false;
  return user;
}

export function describeEntitlement({ grandfathered, extpayUser, appPass, now = Date.now() }) {
  const trial = isTrialActive(extpayUser, now);
  const appPassOk = appPass?.status === "ok";
  const purchased = !!extpayUser?.paid || appPassOk || trial;
  if (grandfathered) return { paid: true, tier: "grandfathered", purchased };
  if (extpayUser?.paid) return { paid: true, tier: extpayUser.plan?.nickname || "paid", purchased: true };
  // App Pass is a third way to be entitled, only ever consulted for users who
  // opted in (see sw.js). Anything but an explicit "ok" — including rate limits
  // and network errors — leaves the user on the free plan.
  if (appPassOk) return { paid: true, tier: "app-pass", purchased: true };
  if (trial) return { paid: true, tier: "trial", purchased: true, trialEndsAt: trialEndsAt(extpayUser.trialStartedAt) };
  // A trial that has run out: say when, so the plan line can tell "trial ended" from "never tried".
  const ended = trialPhase(extpayUser, now);
  if (ended.phase === "ended") return { paid: false, tier: "free", purchased: false, trialEndedAt: ended.endsAt };
  return { paid: false, tier: "free", purchased: false };
}

/**
 * Every Pro feature and which promise it falls under.
 *   "legacy" — existed when Pro launched; grandfathered installs keep it free forever.
 *   "new"    — added later; everyone needs a purchase, trial or App Pass.
 * To add a Pro feature, register it here as "new" and gate it with
 * canUseFeature(), not with `entitlement.paid` (which grandfathered users satisfy).
 */
export const PRO_FEATURES = {
  compareAuthors: "legacy",
  citationLineage: "legacy",
  extendedBibliometrics: "legacy",
  narrativeCv: "legacy",
  reviewWorkspace: "legacy",
  citationGraph: "legacy",
  popReport: "legacy",
  // Added after Pro launched: unlocked by a trial, purchase or App Pass for everyone, grandfathered or not.
  referenceImport: "new",
  riskOfBias: "new",
  screeningAgreement: "new",
  evidenceMatrix: "new",
  reviewSnapshots: "new",
  claimEvidenceChips: "new",
  reproSignals: "new",
  readingOrder: "new",
  // Optional on-device and bring-your-own-key AI features. Not grandfathered.
  triageCard: "new",
  askShortlist: "new",
  bibliographyCheck: "new",
  tenurePacket: "new",
  collectionPackets: "new",
  librarySimilarity: "new",
  watchLists: "new",
  zoteroExport: "new",
  obsidianExport: "new",
  latexPack: "new",
  wordRefList: "new",
  librarianReport: "new",
};

/** Unknown feature ids fail closed. `entitlement` must have been fetched with needPurchased for "new" features. */
export function canUseFeature(featureId, entitlement) {
  const kind = PRO_FEATURES[featureId];
  if (kind === undefined) return false;
  if (entitlement?.purchased) return true;
  return kind === "legacy" && entitlement?.tier === "grandfathered";
}

// How long a joinapppass.com answer is reused before asking again. getEntitlementStatus
// runs on every Scholar page load, so without this every page would hit their server
// (and their per-network rate limit). A valid pass is trusted for hours; "no pass" is
// rechecked soon so a just-completed activation shows up quickly; errors back off briefly.
const MINUTE = 60 * 1000;
export const APP_PASS_TTL_MS = {
  ok: 6 * 60 * MINUTE,
  no_apppass: 10 * MINUTE,
  rate_limited: MINUTE,
  unknown_error: MINUTE,
};

/** `cached` is `{ status, checkedAt }` as stored by the service worker. */
export function isAppPassCacheFresh(cached, now) {
  if (!cached || typeof cached.checkedAt !== "number") return false;
  const ttl = APP_PASS_TTL_MS[cached.status];
  if (ttl === undefined) return false;
  const age = now - cached.checkedAt;
  return age >= 0 && age < ttl;
}

/**
 * Callable from any extension context (content script via dynamic import,
 * popup, or options page) to get the current user's entitlement status.
 * Always resolves — never rejects — with { paid, tier, purchased }.
 *
 * Pass `{ needPurchased: true }` when gating a "new" Pro feature: that makes
 * the service worker look up ExtensionPay (and App Pass, if opted in) even for
 * grandfathered users, who are otherwise answered offline.
 */
export function getEntitlementStatus({ needPurchased = false } = {}) {
  return new Promise((resolve) => {
    chrome.runtime.sendMessage({ action: "getEntitlementStatus", needPurchased }, (response) => {
      resolve(response || { paid: false, tier: "free", purchased: false });
    });
  });
}

// ── Trial reminders (day 10 and the day it ends) ────────────────────────────────────────────────────────────────
// Shown only on the extension's own pages (the popup card and the Options Pro card) and as a short label on the
// toolbar icon: no "notifications" or "alarms" permission, nothing added to Google Scholar pages, and no request to
// ExtensionPay (the trial date is read from ExtPay's cached user). Only trials that started after this code first ran
// get them (PRO_NOTICES_SINCE_KEY), so trials started under 1.5.0 stay a clean comparison group for the funnel.

/** Days before the trial ends when the "ending soon" reminder appears: day 10 of a 14-day trial. */
export const TRIAL_ENDING_DAYS = 4;
/** chrome.storage.local key: ms timestamp of the first run of a version with trial reminders. */
export const PRO_NOTICES_SINCE_KEY = "proNoticesSince";
/** chrome.storage.local key: which reminders were dismissed or already seen, per trial start. */
export const PRO_NOTICES_STATE_KEY = "proNotices";

function toMs(value) {
  if (value == null || value === "") return null;
  const ms = value instanceof Date ? value.getTime() : new Date(value).getTime();
  return Number.isFinite(ms) ? ms : null;
}

/**
 * Where a user's trial stands: "none" (never started), "active", "ending" (the last TRIAL_ENDING_DAYS days),
 * "ended", or "paid" (a purchase wins over any trial). `daysLeft` is whole days, rounded up, while a trial runs.
 */
export function trialPhase(extpayUser, now = Date.now()) {
  if (extpayUser?.paid) return { phase: "paid" };
  const started = toMs(extpayUser?.trialStartedAt);
  if (started === null) return { phase: "none" };
  const endsAt = started + TRIAL_DAYS * DAY_MS;
  if (now >= endsAt) return { phase: "ended", startedAt: started, endsAt };
  const daysLeft = Math.max(1, Math.ceil((endsAt - now) / DAY_MS));
  return { phase: daysLeft <= TRIAL_ENDING_DAYS ? "ending" : "active", startedAt: started, endsAt, daysLeft };
}

/**
 * The trial reminder to show, or null. `since` is PRO_NOTICES_SINCE_KEY's value: a trial that started before it
 * gets nothing (unknown `since` also means nothing). `state` is PRO_NOTICES_STATE_KEY's value. `appPassOk` hides
 * reminders from someone whose App Pass already unlocks Pro.
 *   { kind: "ending", daysLeft, endsAt, badge: "4d" }  until dismissed
 *   { kind: "ended", endsAt, badge: "1" }               until seen once or dismissed
 */
export function trialNotice(extpayUser, { since, state, appPassOk = false, now = Date.now() } = {}) {
  // Anyone who has ever bought (a cancelled subscriber included) is past the trial; reminders would read wrong.
  if (appPassOk || toMs(extpayUser?.paidAt) !== null) return null;
  const t = trialPhase(extpayUser, now);
  if (t.phase !== "ending" && t.phase !== "ended") return null;
  const sinceMs = toMs(since);
  if (sinceMs === null || t.startedAt < sinceMs) return null;
  const s = state && typeof state === "object" ? state : {};
  const id = String(t.startedAt);
  if (t.phase === "ending") {
    if (s.endingDismissed === id || s.endedSeen === id) return null;
    return { kind: "ending", trialId: id, daysLeft: t.daysLeft, endsAt: t.endsAt, badge: `${t.daysLeft}d` };
  }
  if (s.endedSeen === id) return null;
  return { kind: "ended", trialId: id, endsAt: t.endsAt, badge: "1" };
}

/** Days a 1.5.0-era trial is followed for the funnel read (trial start to paid). */
export const BASELINE_FOLLOW_DAYS = 21;

/**
 * True while a trial that started before PRO_NOTICES_SINCE_KEY (or with the marker missing) is still inside its
 * BASELINE_FOLLOW_DAYS follow-up. Such a trial is in the comparison group, so it sees nothing new: no trial card,
 * no "trial ended" line, no reminder. After the window, or for later trials, this is false.
 */
export function inBaselineFollowUp(extpayUser, since, now = Date.now()) {
  if (toMs(extpayUser?.paidAt) !== null || extpayUser?.paid) return false;
  const started = toMs(extpayUser?.trialStartedAt);
  if (started === null) return false;
  const sinceMs = toMs(since);
  if (sinceMs !== null && started >= sinceMs) return false;
  return now < started + BASELINE_FOLLOW_DAYS * DAY_MS;
}

/** The state after a reminder was dismissed ("ending": until the trial ends; "ended": for good). */
export function dismissTrialNotice(state, notice) {
  const s = state && typeof state === "object" ? { ...state } : {};
  if (!notice?.trialId) return s;
  if (notice.kind === "ending") s.endingDismissed = notice.trialId;
  if (notice.kind === "ended") s.endedSeen = notice.trialId;
  return s;
}

/**
 * The plain names of the Pro features a grandfathered install keeps free forever, in PRO_FEATURES order.
 * tests/entitlement.test.mjs checks that every "legacy" id has a name here and that nothing else does.
 */
export const LEGACY_FEATURE_NAMES = {
  compareAuthors: "Author compare",
  citationLineage: "Idea lineage",
  extendedBibliometrics: "Extended bibliometrics",
  narrativeCv: "Research summary",
  reviewWorkspace: "Review workspace",
  citationGraph: "Citation graph",
  popReport: "Publish-or-Perish report",
};

export function foreverFeatureNames() {
  return Object.keys(PRO_FEATURES).filter((id) => PRO_FEATURES[id] === "legacy").map((id) => LEGACY_FEATURE_NAMES[id] || id);
}
