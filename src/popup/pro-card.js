// The popup's Pro card and trial reminders. Everything here is read from storage the extension already keeps:
// the `grandfathered` flag, ExtensionPay's cached user (chrome.storage.sync "extensionpay_user") and the App Pass
// cache. Opening the popup sends nothing to ExtensionPay or anywhere else; the buttons open the extension's own
// plans page (src/library/pro.html), where the trial and checkout start.
import {
  describeEntitlement,
  dismissTrialNotice,
  foreverFeatureNames,
  inBaselineFollowUp,
  offlineExtpayUser,
  trialNotice,
  trialPhase,
  PRO_NOTICES_SINCE_KEY,
  PRO_NOTICES_STATE_KEY,
  TRIAL_DAYS,
} from "../common/entitlement.js";
import { planById } from "../common/pro-plans.js";

const PAID_LABELS = { lifetime: "Lifetime", yearly: "Yearly", monthly: "Monthly", "app-pass": "App Pass" };

function shortDate(ms) {
  return new Date(ms).toLocaleDateString(undefined, { month: "long", day: "numeric" });
}

export const BUY_LABEL = "See plans and buy";
export const TRIAL_LABEL = `Try free for ${TRIAL_DAYS} days`;

/** "Pro: $20 a year, $40 once, or $3 a month", read from PRO_PLANS so it cannot drift from the plans page. */
export function directBuyPrices() {
  const [y, l, m] = ["yearly", "lifetime", "monthly"].map(planById);
  return `Pro: ${y.price} ${y.per}, ${l.price} ${l.per}, or ${m.price} ${m.per}`;
}

/** "$20 a year, about $1.67 a month" */
export function yearlyAnchor() {
  const y = planById("yearly");
  return `${y.price} ${y.per}, about $${(y.cents / 12 / 100).toFixed(2)} a month`;
}

/**
 * What the popup shows, as plain data: { notice, card }. `notice` is a trial reminder (or null); while one shows,
 * the card is null so the popup never repeats itself. Each has title, body, an optional list, the primary button's
 * label and, for a notice, the dismiss label.
 */
export function proCardModel({ entitlement, extpayUser, notice, since, now = Date.now() }) {
  // A trial from the 1.5.0 measurement window sees what 1.5.0 showed in the popup: nothing about Pro.
  if (!notice && inBaselineFollowUp(extpayUser, since, now)) return { notice: null, card: null };
  // Every buyer so far bought straight from the plans page, so the card leads with the prices and a buy button; the
  // trial stays as a secondary link while it is unused (Ben, 2026-12-20).
  const buy = BUY_LABEL;
  const prices = directBuyPrices();
  if (notice?.kind === "ending") {
    return {
      notice: {
        kind: "ending",
        title: `Your Pro trial ends in ${notice.daysLeft} day${notice.daysLeft === 1 ? "" : "s"}`,
        body: `It ends on ${shortDate(notice.endsAt)}. After that the Pro tools lock again; your library, badges and free tools stay as they are.`,
        prices,
        action: buy,
        dismiss: "Not now",
      },
      card: null,
    };
  }
  if (notice?.kind === "ended") {
    return {
      notice: {
        kind: "ended",
        title: "Your Pro trial has ended",
        body: "The Pro tools are locked again. Your library, badges and free tools are unchanged.",
        prices,
        action: buy,
        dismiss: "Dismiss",
      },
      card: null,
    };
  }

  const tier = entitlement?.tier || "free";
  const trial = trialPhase(extpayUser, now);
  const onTrial = trial.phase === "active" || trial.phase === "ending";
  if (entitlement?.purchased && !onTrial) {
    const label = PAID_LABELS[tier] || PAID_LABELS[extpayUser?.plan?.nickname] || "Pro";
    return {
      notice: null,
      card: {
        kind: "paid",
        title: "Pro is on",
        body: tier === "grandfathered"
          ? "Every Pro tool is unlocked, the newer ones included. Thank you for supporting Scholar Utility Belt."
          : `Plan: ${label}. Thank you for supporting Scholar Utility Belt.`,
        action: null,
      },
    };
  }
  // Offered only while the trial has never been started.
  const trialLink = trial.phase === "none" ? TRIAL_LABEL : null;

  if (onTrial) {
    return {
      notice: null,
      card: {
        kind: "trial",
        title: `Pro trial: ${trial.daysLeft} day${trial.daysLeft === 1 ? "" : "s"} left`,
        body: `Ends on ${shortDate(trial.endsAt)}. To keep Pro after that, buy a plan.`,
        prices,
        action: buy,
      },
    };
  }

  if (tier === "grandfathered") {
    return {
      notice: null,
      card: {
        kind: "forever",
        title: "Your early features stay free forever",
        body: "Newer tools, such as reference import, the review grids and the Profile report, come with Pro.",
        list: foreverFeatureNames(),
        listLabel: "Which features stay free",
        prices,
        action: buy,
        trialLink,
      },
    };
  }

  return {
    notice: null,
    card: {
      kind: "free",
      title: "Scholar Utility Belt Pro",
      body: trial.phase === "ended"
        ? "Literature-review tools, career documents and library exports. Your free trial has ended."
        : "Literature-review tools, career documents and library exports.",
      prices,
      action: buy,
      trialLink,
    },
  };
}

/** Reads the stored state the card needs. Never rejects; anything unreadable counts as absent. */
export async function readProState({ local = chrome.storage.local, sync = chrome.storage.sync } = {}) {
  const [s, l] = await Promise.all([
    sync.get("extensionpay_user").catch(() => ({})),
    local.get(["extensionpay_user", "grandfathered", "appPassOptIn", "appPassCache", PRO_NOTICES_SINCE_KEY, PRO_NOTICES_STATE_KEY]).catch(() => ({})),
  ]);
  const extpayUser = offlineExtpayUser(s?.extensionpay_user || l?.extensionpay_user || null, null);
  const appPass = l?.appPassOptIn === true && l?.appPassCache?.status === "ok" ? { status: "ok" } : null;
  return {
    extpayUser,
    grandfathered: l?.grandfathered === true,
    appPass,
    since: l?.[PRO_NOTICES_SINCE_KEY],
    noticeState: l?.[PRO_NOTICES_STATE_KEY],
  };
}

function el(doc, tag, className, text) {
  const node = doc.createElement(tag);
  if (className) node.className = className;
  if (text != null) node.textContent = text;
  return node;
}

function fill(doc, root, part, { onAction, onDismiss, onTrial = () => {} }) {
  root.replaceChildren();
  const titleId = `${root.id}Title`;
  const title = el(doc, "div", "pro-title", part.title);
  title.id = titleId;
  root.setAttribute("aria-labelledby", titleId);
  root.append(title, el(doc, "p", "pro-sub", part.body));
  if (part.list?.length) {
    // Folded by default: most popup users are early installs, and the card should not push the settings away.
    const details = el(doc, "details", "pro-details");
    details.append(el(doc, "summary", null, part.listLabel || "Details"));
    const ul = el(doc, "ul", "pro-list");
    for (const item of part.list) ul.append(el(doc, "li", null, item));
    details.append(ul);
    root.append(details);
  }
  if (part.prices) root.append(el(doc, "p", "pro-prices", part.prices));
  if (part.action || part.dismiss || part.trialLink) {
    const row = el(doc, "div", "pro-actions");
    if (part.action) {
      const b = el(doc, "button", "pro-primary", part.action);
      b.type = "button";
      b.addEventListener("click", onAction);
      row.append(b);
    }
    if (part.trialLink) {
      const t = el(doc, "button", "rating-text-btn", part.trialLink);
      t.type = "button";
      t.addEventListener("click", () => onTrial(t));
      row.append(t);
    }
    if (part.dismiss) {
      const d = el(doc, "button", "rating-text-btn", part.dismiss);
      d.type = "button";
      d.addEventListener("click", onDismiss);
      row.append(d);
    }
    root.append(row);
  }
  root.hidden = false;
}

/**
 * Fills #proNotice or #proCard. Returns true when a trial reminder is showing, so the rating card stays away.
 * An "ended" reminder counts as seen the first time it is shown, so it does not come back.
 */
export async function initProCard({ doc = document, local = chrome.storage.local, sync = chrome.storage.sync,
  runtime = chrome.runtime, action = chrome.action, closeWindow = () => window.close(), now = Date.now() } = {}) {
  const noticeEl = doc.getElementById("proNotice");
  const cardEl = doc.getElementById("proCard");
  if (!noticeEl || !cardEl) return false;
  let st;
  try {
    st = await readProState({ local, sync });
  } catch {
    return false;
  }
  const entitlement = describeEntitlement({ grandfathered: st.grandfathered, extpayUser: st.extpayUser, appPass: st.appPass, now });
  const notice = trialNotice(st.extpayUser, { since: st.since, state: st.noticeState, appPassOk: !!st.appPass, now });
  const model = proCardModel({ entitlement, extpayUser: st.extpayUser, notice, since: st.since, now });
  const openPlans = () => {
    try { runtime.sendMessage({ action: "openUpsellModal" }); } catch { /* the popup closes either way */ }
    closeWindow();
  };
  const settle = async () => {
    try {
      await local.set({ [PRO_NOTICES_STATE_KEY]: dismissTrialNotice(st.noticeState, notice) });
      await action?.setBadgeText?.({ text: "" });
    } catch { /* shown again next time, which is harmless */ }
  };
  if (model.notice) {
    fill(doc, noticeEl, model.notice, {
      onAction: openPlans,
      onDismiss: async () => { noticeEl.hidden = true; await settle(); },
    });
    if (notice.kind === "ended") await settle();
    return true;
  }
  // The trial link asks the service worker to open ExtensionPay's trial page: the first request to ExtensionPay
  // happens on this click, as it does from the plans page.
  const startTrial = (button) => {
    button.disabled = true;
    try {
      runtime.sendMessage({ action: "startTrial" }, (res) => {
        if (res?.ok) { closeWindow(); return; }
        button.disabled = false;
        button.textContent = res?.reason === "already_used"
          ? "The free trial was already used"
          : "Could not open the trial page; try the plans page";
      });
    } catch {
      button.disabled = false;
    }
  };
  if (model.card) fill(doc, cardEl, model.card, { onAction: openPlans, onDismiss: () => {}, onTrial: startTrial });
  return false;
}
