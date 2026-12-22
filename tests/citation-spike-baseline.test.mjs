import { describe, it } from "node:test";
import assert from "node:assert/strict";

const { citationSpikeDecision } = await import("../src/common/quality.js");

const settings = { citationSpikeThresholdPct: 50, citationSpikeMonths: 6 };
const at = (y, m, d = 15) => new Date(y, m, d);

describe("citationSpikeDecision", () => {
  it("seeds a baseline when there is none or it is unusable", () => {
    assert.equal(citationSpikeDecision(undefined, 10, at(2026, 0), settings).action, "seed");
    assert.equal(citationSpikeDecision({ citations: 0, date: at(2026, 0).toISOString() }, 10, at(2026, 1), settings).action, "seed");
  });
  it("keeps a baseline younger than the window instead of overwriting it", () => {
    const snap = { citations: 10, date: at(2026, 0).toISOString() };
    for (let m = 1; m <= 4; m++) assert.equal(citationSpikeDecision(snap, 10 + m * 5, at(2026, m), settings).action, "keep", `month ${m}`);
  });
  it("a monthly visitor reaches a spike: 10 to 40 over 6 months shows a badge", () => {
    // Simulate the stored snapshot the way renderCitationSpikeBadge applies the decision on each monthly visit.
    let snap = { citations: 10, date: at(2026, 0).toISOString() };
    const counts = [10, 15, 20, 25, 30, 35, 40];
    let badges = 0, pct = 0;
    for (let m = 1; m <= 6; m++) {
      const d = citationSpikeDecision(snap, counts[m], at(2026, m), settings);
      if (d.action === "badge") { badges++; pct = d.pct; }
      if (d.action === "seed" || d.action === "rebase" || d.action === "badge") snap = { citations: counts[m], date: at(2026, m).toISOString() };
    }
    assert.equal(badges, 1);
    assert.equal(pct, 250); // 10 -> 35 at month 5, the first visit past the window
  });
  it("rebases after a full window without a spike, and badges with the percentage when over the threshold", () => {
    const snap = { citations: 100, date: at(2026, 0).toISOString() };
    assert.equal(citationSpikeDecision(snap, 120, at(2026, 6), settings).action, "rebase");
    const { action, monthsAgo, pct } = citationSpikeDecision(snap, 200, at(2026, 6), settings);
    assert.deepEqual({ action, monthsAgo, pct }, { action: "badge", monthsAgo: 6, pct: 100 });
  });
});
