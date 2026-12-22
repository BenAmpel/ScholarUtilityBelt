/**
 * Scholar Utility Belt Pro plans, as configured in ExtensionPay. The prices are written here, not fetched:
 * the extension promises to make no request to extensionpay.com until the user starts a trial or opens the
 * payment or sign-in page, so the plans page and the Pro dialog must be able to show prices offline.
 * If a price changes in ExtensionPay, change it here too (tests/pro-plans.test.mjs pins these values).
 */

export const PRO_PLANS = [
  { id: "lifetime", cents: 4000, interval: "once", label: "Lifetime", price: "$40", per: "once",
    note: "One payment. No renewal." },
  { id: "yearly", cents: 2000, interval: "year", label: "Yearly", price: "$20", per: "a year",
    note: "Renews each year. 44% less than paying monthly." },
  { id: "monthly", cents: 300, interval: "month", label: "Monthly", price: "$3", per: "a month",
    note: "Renews each month." },
];

export const PLAN_IDS = PRO_PLANS.map((p) => p.id);

// Preselected on the plans page. Yearly is the middle option: a lower first charge than lifetime with a real saving
// over monthly, so the default does not push the largest payment (round-2 reviewer feedback, 2026-12-19).
export const DEFAULT_PLAN = "yearly";

/** True for a plan nickname the checkout may be opened with. Anything else is refused. */
export function isPlanId(id) {
  return typeof id === "string" && PLAN_IDS.includes(id);
}

export function planById(id) {
  return PRO_PLANS.find((p) => p.id === id) || null;
}

/** "$3 a month, $20 a year or $40 once" */
export function priceSummary() {
  const life = planById("lifetime");
  const year = planById("yearly");
  const month = planById("monthly");
  return `${month.price} ${month.per}, ${year.price} ${year.per} or ${life.price} ${life.per}`;
}

/** Saving of the yearly plan against twelve monthly payments, as a whole percent. */
export function yearlySavingPercent() {
  const year = planById("yearly").cents;
  const month = planById("monthly").cents;
  return Math.round((1 - year / (month * 12)) * 100);
}

/** The checkout button's label for a plan. */
export function checkoutLabel(id) {
  const p = planById(id) || planById(DEFAULT_PLAN);
  return `Continue to Stripe checkout: ${p.price} ${p.per}`;
}

/** What Pro adds, grouped, for the plans page. Kept short; the Options page links to the full list. */
export const PRO_GROUPS = [
  { title: "Literature reviews", items: "Review workspace, reference import, risk-of-bias grid, screening agreement, evidence matrix and snapshots." },
  { title: "Authors and citations", items: "Author compare, idea lineage, citation graph, extended bibliometrics and the Publish-or-Perish report." },
  { title: "Your library", items: "Zotero, Obsidian, LaTeX and Word exports, collection packets, watch lists, similar papers and duplicates." },
  { title: "Career documents", items: "Profile report for tenure and promotion files, research summary and the bibliography checker." },
];
