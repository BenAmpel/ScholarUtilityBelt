import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync, existsSync } from "node:fs";

const { PLAN_IDS } = await import("../src/common/pro-plans.js");
const read = (p) => readFileSync(new URL(`../${p}`, import.meta.url), "utf8");

describe("Pro checkout wiring", () => {
  const sw = read("src/sw.js");

  it("the service worker accepts exactly the plans the plans page offers", () => {
    const m = sw.match(/const CHECKOUT_PLANS = (\[[^\]]*\]);/);
    assert.ok(m, "CHECKOUT_PLANS not found in sw.js");
    assert.deepEqual(JSON.parse(m[1]).sort(), [...PLAN_IDS].sort());
  });

  it("Unlock Pro opens the extension's own plans page, not ExtensionPay", () => {
    const block = sw.slice(sw.indexOf('msg?.action === "openUpsellModal"'), sw.indexOf('msg?.action === "openCheckout"'));
    assert.match(block, /src\/library\/pro\.html/);
    assert.doesNotMatch(block, /openPaymentPage/);
    assert.ok(existsSync(new URL("../src/library/pro.html", import.meta.url)));
  });

  it("the plans page makes no network request of its own and sets text without innerHTML", () => {
    const js = read("src/library/pro.js");
    assert.doesNotMatch(js, /fetch\(|XMLHttpRequest|innerHTML|getPlans/);
  });

  it("the plans page shows no refund promise (none is published for Scholar Utility Belt Pro)", () => {
    assert.doesNotMatch(read("src/library/pro.html"), /refund/i);
  });
});
