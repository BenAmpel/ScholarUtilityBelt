import { describe, it } from "node:test";
import assert from "node:assert/strict";

const P = await import("../src/common/pro-plans.js");

describe("pro plans", () => {
  it("match the plans configured in ExtensionPay", () => {
    // From extensionpay.com/extension/scholar-utility-belt/api/v2/current-plans on 2026-12-19.
    assert.deepEqual(P.PRO_PLANS.map((p) => [p.id, p.cents, p.interval]), [
      ["lifetime", 4000, "once"], ["yearly", 2000, "year"], ["monthly", 300, "month"],
    ]);
    for (const p of P.PRO_PLANS) assert.equal(p.price, `$${p.cents / 100}`);
  });
  it("accepts only known plan ids", () => {
    for (const id of ["lifetime", "yearly", "monthly"]) assert.ok(P.isPlanId(id));
    for (const id of ["", "Lifetime", "free", "x/y", null, undefined, 3]) assert.equal(P.isPlanId(id), false);
  });
  it("states the saving and prices correctly", () => {
    assert.equal(P.yearlySavingPercent(), 44);
    assert.match(P.planById("yearly").note, new RegExp(`${P.yearlySavingPercent()}% less`));
    assert.equal(P.priceSummary(), "$3 a month, $20 a year or $40 once");
    assert.equal(P.checkoutLabel("lifetime"), "Continue to Stripe checkout: $40 once");
    assert.equal(P.checkoutLabel("monthly"), "Continue to Stripe checkout: $3 a month");
    assert.equal(P.checkoutLabel("bogus"), "Continue to Stripe checkout: $20 a year");
    assert.equal(P.DEFAULT_PLAN, "yearly");
  });
  it("has no hype words or emoji", () => {
    const text = JSON.stringify([P.PRO_PLANS, P.PRO_GROUPS]);
    assert.doesNotMatch(text, /popular|best value|!|\p{Extended_Pictographic}/u);
  });
});
