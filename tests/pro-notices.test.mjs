// Trial reminders, the popup's Pro card and the list of what early installs keep free forever
// (src/common/entitlement.js, src/popup/pro-card.js). Pinned clocks; no chrome APIs, no network.
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import {
  PRO_FEATURES, LEGACY_FEATURE_NAMES, TRIAL_DAYS, TRIAL_ENDING_DAYS, PRO_NOTICES_SINCE_KEY, PRO_NOTICES_STATE_KEY,
  trialPhase, trialNotice, dismissTrialNotice, foreverFeatureNames, describeEntitlement, offlineExtpayUser,
  inBaselineFollowUp, BASELINE_FOLLOW_DAYS,
} from "../src/common/entitlement.js";
import { proCardModel, readProState, yearlyAnchor, directBuyPrices, BUY_LABEL, TRIAL_LABEL } from "../src/popup/pro-card.js";
import { planById } from "../src/common/pro-plans.js";

const DAY = 24 * 60 * 60 * 1000;
const RELEASE = Date.UTC(2027, 0, 20, 12); // when the new version first ran on this install
const START = RELEASE + 2 * DAY; // a trial started after it
const user = (o = {}) => ({ paid: false, paidAt: null, trialStartedAt: new Date(START), ...o });

describe("trialPhase", () => {
  it("walks none, active, ending, ended", () => {
    assert.equal(trialPhase(null).phase, "none");
    assert.equal(trialPhase({ trialStartedAt: null }).phase, "none");
    assert.deepEqual(trialPhase(user(), START + DAY), { phase: "active", startedAt: START, endsAt: START + TRIAL_DAYS * DAY, daysLeft: TRIAL_DAYS - 1 });
    // Day 10 of 14: four days left is the first "ending" day.
    assert.equal(trialPhase(user(), START + (TRIAL_DAYS - TRIAL_ENDING_DAYS) * DAY - 1).phase, "active");
    const ending = trialPhase(user(), START + (TRIAL_DAYS - TRIAL_ENDING_DAYS) * DAY);
    assert.equal(ending.phase, "ending");
    assert.equal(ending.daysLeft, TRIAL_ENDING_DAYS);
    assert.equal(trialPhase(user(), START + TRIAL_DAYS * DAY - 1).daysLeft, 1);
    assert.equal(trialPhase(user(), START + TRIAL_DAYS * DAY).phase, "ended");
  });
  it("a purchase wins, and string dates from the cache work", () => {
    assert.equal(trialPhase(user({ paid: true }), START + DAY).phase, "paid");
    assert.equal(trialPhase({ trialStartedAt: new Date(START).toISOString() }, START + TRIAL_DAYS * DAY).phase, "ended");
    assert.equal(trialPhase({ trialStartedAt: "not a date" }).phase, "none");
  });
});

describe("trialNotice", () => {
  const endingAt = START + 11 * DAY;
  const endedAt = START + TRIAL_DAYS * DAY + DAY;
  it("shows day-10 and expiry reminders with a short toolbar label", () => {
    assert.equal(trialNotice(user(), { since: RELEASE, now: START + DAY }), null, "nothing mid-trial");
    const n = trialNotice(user(), { since: RELEASE, now: endingAt });
    assert.equal(n.kind, "ending");
    assert.equal(n.daysLeft, 3);
    assert.equal(n.badge, "3d");
    const e = trialNotice(user(), { since: RELEASE, now: endedAt });
    assert.equal(e.kind, "ended");
    assert.equal(e.badge, "1");
  });
  it("leaves trials that started before the release alone, and anyone when the marker is missing", () => {
    const early = user({ trialStartedAt: new Date(RELEASE - DAY) });
    assert.equal(trialNotice(early, { since: RELEASE, now: RELEASE + 10 * DAY }), null);
    assert.equal(trialNotice(early, { since: RELEASE, now: RELEASE + 20 * DAY }), null);
    assert.equal(trialNotice(user(), { since: undefined, now: endingAt }), null);
    assert.equal(trialNotice(user(), { since: "junk", now: endingAt }), null);
    // A trial that started exactly at the marker counts.
    assert.equal(trialNotice(user({ trialStartedAt: new Date(RELEASE) }), { since: RELEASE, now: RELEASE + 11 * DAY }).kind, "ending");
  });
  it("never reminds a buyer (a cancelled one included), an App Pass holder or someone who never tried", () => {
    assert.equal(trialNotice(user({ paid: true, paidAt: new Date(START) }), { since: RELEASE, now: endingAt }), null);
    assert.equal(trialNotice(user({ paid: false, paidAt: new Date(START), subscriptionStatus: "canceled" }), { since: RELEASE, now: endedAt }), null);
    assert.equal(trialNotice(user(), { since: RELEASE, now: endingAt, appPassOk: true }), null);
    assert.equal(trialNotice({ paid: false, trialStartedAt: null }, { since: RELEASE, now: endingAt }), null);
  });
  it("a dismissed day-10 reminder stays away until the trial ends; the expiry one shows once", () => {
    const n = trialNotice(user(), { since: RELEASE, now: endingAt });
    const s1 = dismissTrialNotice(undefined, n);
    assert.equal(trialNotice(user(), { since: RELEASE, state: s1, now: endingAt + DAY }), null);
    const e = trialNotice(user(), { since: RELEASE, state: s1, now: endedAt });
    assert.equal(e.kind, "ended");
    const s2 = dismissTrialNotice(s1, e);
    assert.equal(trialNotice(user(), { since: RELEASE, state: s2, now: endedAt + 30 * DAY }), null);
    assert.deepEqual(dismissTrialNotice({ a: 1 }, null), { a: 1 });
  });
  it("uses its own storage keys", () => {
    assert.equal(PRO_NOTICES_SINCE_KEY, "proNoticesSince");
    assert.equal(PRO_NOTICES_STATE_KEY, "proNotices");
  });
});

describe("what early installs keep free forever", () => {
  it("names every legacy Pro feature and nothing else", () => {
    const legacy = Object.keys(PRO_FEATURES).filter((id) => PRO_FEATURES[id] === "legacy");
    assert.deepEqual(Object.keys(LEGACY_FEATURE_NAMES).sort(), [...legacy].sort());
    assert.equal(foreverFeatureNames().length, legacy.length);
    for (const name of foreverFeatureNames()) assert.match(name, /^[A-Z][A-Za-z -]+$/);
  });
  it("the career citation rank (top-2% data) is free for everyone, so it is never on a Pro list", () => {
    for (const id of Object.keys(PRO_FEATURES)) assert.doesNotMatch(id, /top2|career/i);
    for (const name of foreverFeatureNames()) assert.doesNotMatch(name, /top|2%|rank/i);
  });
});

describe("describeEntitlement says when a trial ended", () => {
  it("adds trialEndedAt only to an ended trial", () => {
    const ended = describeEntitlement({ grandfathered: false, extpayUser: user(), now: START + 20 * DAY });
    assert.deepEqual(ended, { paid: false, tier: "free", purchased: false, trialEndedAt: START + TRIAL_DAYS * DAY });
    assert.deepEqual(describeEntitlement({ grandfathered: false, extpayUser: { paid: false } }), { paid: false, tier: "free", purchased: false });
  });
});

describe("the popup's Pro card", () => {
  const model = (o) => proCardModel({ now: START + DAY, since: RELEASE, ...o });
  const PRICES = "Pro: $20 a year, $40 once, or $3 a month";
  it("prices come from PRO_PLANS, in the order Yearly, Lifetime, Monthly", () => {
    assert.equal(directBuyPrices(), PRICES);
    const y = planById("yearly"), l = planById("lifetime"), m = planById("monthly");
    assert.equal(directBuyPrices(), `Pro: ${y.price} ${y.per}, ${l.price} ${l.per}, or ${m.price} ${m.per}`);
    assert.equal(BUY_LABEL, "See plans and buy");
    assert.equal(TRIAL_LABEL, `Try free for ${TRIAL_DAYS} days`);
  });
  it("a reminder replaces the card, with prices, the buy button and a dismiss button", () => {
    const n = trialNotice(user(), { since: RELEASE, now: START + 11 * DAY });
    const m = model({ entitlement: { tier: "trial", purchased: true }, extpayUser: user(), notice: n, now: START + 11 * DAY });
    assert.equal(m.card, null);
    assert.equal(m.notice.title, "Your Pro trial ends in 3 days");
    assert.equal(m.notice.prices, PRICES);
    assert.equal(m.notice.action, BUY_LABEL);
    assert.equal(m.notice.dismiss, "Not now");
    assert.match(m.notice.body, /library, badges and free tools stay as they are/);
    const e = model({ entitlement: { tier: "free" }, extpayUser: user(), notice: { kind: "ended", endsAt: START + TRIAL_DAYS * DAY } });
    assert.equal(e.notice.title, "Your Pro trial has ended");
    assert.equal(e.notice.prices, PRICES);
    assert.equal(e.notice.action, BUY_LABEL);
  });
  it("grandfathered: one plain line, the list folded, buy framed as the newer features, trial link while unused", () => {
    const m = model({ entitlement: { tier: "grandfathered", purchased: false }, extpayUser: null });
    assert.equal(m.card.kind, "forever");
    assert.equal(m.card.title, "Your early features stay free forever");
    assert.match(m.card.body, /^Newer tools, such as reference import.*come with Pro\.$/);
    assert.deepEqual(m.card.list, foreverFeatureNames());
    assert.equal(m.card.prices, PRICES);
    assert.equal(m.card.action, BUY_LABEL);
    assert.equal(m.card.trialLink, TRIAL_LABEL);
    const used = model({ entitlement: { tier: "grandfathered", purchased: false }, extpayUser: user(), now: START + 40 * DAY });
    assert.equal(used.card.trialLink, null, "no trial link once the trial was used");
  });
  it("free, trial, paid and ended-trial states", () => {
    const free = model({ entitlement: { tier: "free", purchased: false }, extpayUser: { paid: false } });
    assert.equal(free.card.kind, "free");
    assert.equal(free.card.prices, PRICES);
    assert.equal(free.card.action, BUY_LABEL);
    assert.equal(free.card.trialLink, TRIAL_LABEL);
    const t = model({ entitlement: { tier: "trial", purchased: true }, extpayUser: user() });
    assert.equal(t.card.title, `Pro trial: ${TRIAL_DAYS - 1} days left`);
    assert.equal(t.card.prices, PRICES);
    assert.equal(t.card.action, BUY_LABEL);
    assert.equal(t.card.trialLink, undefined);
    const gfTrial = model({ entitlement: { tier: "grandfathered", purchased: true }, extpayUser: user() });
    assert.equal(gfTrial.card.kind, "trial", "a grandfathered user on a trial sees the trial, not 'Pro is on'");
    const yearly = model({ entitlement: { tier: "yearly", purchased: true }, extpayUser: { paid: true } });
    assert.equal(yearly.card.body, "Plan: Yearly. Thank you for supporting Scholar Utility Belt.");
    assert.equal(yearly.card.action, null);
    assert.equal(yearly.card.prices, undefined, "buyers see no prices");
    assert.equal(model({ entitlement: { tier: "paid", purchased: true }, extpayUser: { paid: true } }).card.kind, "paid");
    assert.equal(model({ entitlement: { tier: "grandfathered", purchased: true }, extpayUser: { paid: true, plan: { nickname: "lifetime" } } }).card.kind, "paid");
    assert.equal(model({ entitlement: { tier: "app-pass", purchased: true }, extpayUser: null }).card.action, null);
    const lapsed = model({ entitlement: { tier: "free", purchased: false }, extpayUser: user(), now: START + 30 * DAY });
    assert.equal(lapsed.card.action, BUY_LABEL);
    assert.equal(lapsed.card.trialLink, null);
    assert.match(lapsed.card.body, /free trial has ended/);
  });
  it("the price anchor follows the plan table", () => {
    assert.equal(yearlyAnchor(), "$20 a year, about $1.67 a month");
  });
  it("the buy button opens the extension's own plans page; the trial link asks the worker to start the trial", () => {
    const src = readFileSync(new URL("../src/popup/pro-card.js", import.meta.url), "utf8");
    assert.match(src, /const openPlans = \(\) => \{\s*try \{ runtime\.sendMessage\(\{ action: "openUpsellModal" \}\)/);
    assert.match(src, /onAction: openPlans/);
    assert.match(src, /sendMessage\(\{ action: "startTrial" \}/);
    const sw = readFileSync(new URL("../src/sw.js", import.meta.url), "utf8");
    assert.match(sw, /msg\?\.action === "openUpsellModal"[\s\S]{0,600}src\/library\/pro\.html/);
  });
});

describe("readProState reads storage only", () => {
  const store = (data, fail = false) => ({ get: async (keys) => {
    if (fail) throw new Error("get");
    const out = {};
    for (const k of [].concat(keys)) if (k in data) out[k] = data[k];
    return out;
  } });
  it("prefers ExtPay's synced user, parses its dates and ignores App Pass unless opted in", async () => {
    const st = await readProState({
      sync: store({ extensionpay_user: { paid: false, trialStartedAt: new Date(START).toISOString() } }),
      local: store({ grandfathered: true, appPassCache: { status: "ok" }, [PRO_NOTICES_SINCE_KEY]: RELEASE }),
    });
    assert.equal(st.grandfathered, true);
    assert.equal(st.extpayUser.trialStartedAt.getTime(), START);
    assert.equal(st.appPass, null);
    assert.equal(st.since, RELEASE);
    const opted = await readProState({ sync: store({}), local: store({ appPassOptIn: true, appPassCache: { status: "ok" } }) });
    assert.deepEqual(opted.appPass, { status: "ok" });
    assert.deepEqual(offlineExtpayUser(null, null), null);
  });
  it("survives unreadable storage", async () => {
    const st = await readProState({ sync: store({}, true), local: store({}, true) });
    assert.equal(st.extpayUser, null);
    assert.equal(st.grandfathered, false);
  });
});

describe("no new reach", () => {
  it("the popup card makes no request: no fetch, no ExtPay call, only the plans page message", () => {
    const src = readFileSync(new URL("../src/popup/pro-card.js", import.meta.url), "utf8");
    assert.doesNotMatch(src, /\bfetch\(|ExtPay\(|getUser\(|needPurchased/);
    assert.match(src, /action: "openUpsellModal"/);
  });
  it("the service worker's toolbar label reads storage only", () => {
    const sw = readFileSync(new URL("../src/sw.js", import.meta.url), "utf8");
    const body = sw.slice(sw.indexOf("async function refreshTrialBadge"), sw.indexOf("// What's-new page"));
    assert.ok(body.length > 100);
    assert.doesNotMatch(body, /\bfetch\(|ExtPay\(|getUser\(/);
  });
});

describe("1.5.0-era trials stay the comparison group", () => {
  const early = user({ trialStartedAt: new Date(RELEASE - 5 * DAY) });
  const startedEarly = RELEASE - 5 * DAY;
  it("inBaselineFollowUp covers trials before the marker for BASELINE_FOLLOW_DAYS, nothing else", () => {
    assert.equal(BASELINE_FOLLOW_DAYS, 21);
    assert.equal(inBaselineFollowUp(early, RELEASE, RELEASE + DAY), true);
    assert.equal(inBaselineFollowUp(early, RELEASE, startedEarly + 21 * DAY - 1), true);
    assert.equal(inBaselineFollowUp(early, RELEASE, startedEarly + 21 * DAY), false);
    assert.equal(inBaselineFollowUp(early, undefined, RELEASE + DAY), true, "no marker: treat as baseline");
    assert.equal(inBaselineFollowUp(user(), RELEASE, START + DAY), false, "a new trial is not baseline");
    assert.equal(inBaselineFollowUp(user({ trialStartedAt: new Date(startedEarly), paid: true, paidAt: new Date(RELEASE) }), RELEASE, RELEASE + DAY), false);
    assert.equal(inBaselineFollowUp({ paid: false, trialStartedAt: null }, RELEASE, RELEASE), false);
  });
  it("the popup shows nothing about Pro to them during the follow-up, mid-trial or after it ended", () => {
    const mid = proCardModel({ entitlement: { tier: "trial", purchased: true }, extpayUser: early, since: RELEASE, now: RELEASE + DAY });
    assert.deepEqual(mid, { notice: null, card: null });
    const ended = proCardModel({ entitlement: { tier: "free", purchased: false }, extpayUser: early, since: RELEASE, now: startedEarly + 15 * DAY });
    assert.deepEqual(ended, { notice: null, card: null });
    const gf = proCardModel({ entitlement: { tier: "grandfathered", purchased: true }, extpayUser: early, since: RELEASE, now: RELEASE + DAY });
    assert.deepEqual(gf, { notice: null, card: null });
    assert.equal(trialNotice(early, { since: RELEASE, now: startedEarly + 15 * DAY }), null);
  });
  it("after the follow-up they get the normal card", () => {
    const later = proCardModel({ entitlement: { tier: "free", purchased: false }, extpayUser: early, since: RELEASE, now: startedEarly + 30 * DAY });
    assert.equal(later.card.kind, "free");
  });
});

describe("successes are recorded where papers are saved and BibTeX is copied", () => {
  const src = (f) => readFileSync(new URL(f, import.meta.url), "utf8");
  it("upsertPaper records a win for a newly saved paper only (every save path goes through it)", () => {
    const storage = src("../src/common/storage.js");
    assert.match(storage, /import \{ recordWin \} from "\.\/rating-prompt\.js";/);
    assert.match(storage, /if \(!existing\) recordWin\(\)/);
  });
  it("both BibTeX copy buttons record a win", () => {
    const content = src("../src/content/content.js");
    const n = (content.match(/m\.recordWin\(\)/g) || []).length;
    assert.equal(n, 2);
  });
});

describe("upsertPaper sets the win in storage", () => {
  it("a new paper sets ratingPrompt.lastWinAt; an edit to a saved paper does not", async () => {
    const store = {};
    globalThis.chrome = { storage: { local: {
      get: async (k) => {
        if (typeof k === "string") return { [k]: store[k] };
        if (Array.isArray(k)) return Object.fromEntries(k.map((x) => [x, store[x]]));
        const out = {}; for (const [x, d] of Object.entries(k || {})) out[x] = x in store ? store[x] : d; return out;
      },
      set: async (o) => { Object.assign(store, JSON.parse(JSON.stringify(o))); },
    } } };
    const { upsertPaper } = await import("../src/common/storage.js");
    await upsertPaper({ key: "p1", title: "A" });
    await new Promise((r) => setTimeout(r, 20));
    const first = store.ratingPrompt?.lastWinAt;
    assert.ok(Number.isFinite(first));
    assert.equal(store.ratingPrompt.wins, 1);
    await upsertPaper({ key: "p1", title: "A", tags: ["x"] });
    await new Promise((r) => setTimeout(r, 20));
    assert.equal(store.ratingPrompt.wins, 1);
    delete globalThis.chrome;
  });
});
