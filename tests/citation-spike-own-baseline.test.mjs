import { describe, it } from "node:test";
import assert from "node:assert/strict";

const { citationSpikeDecision, spikeBaselineOf } = await import("../src/common/quality.js");

const settings = { citationSpikeThresholdPct: 50, citationSpikeMonths: 6 };
const at = (y, m, d = 15) => new Date(y, m, d);

// What the Emerging badge does to the shared snapshot: once it is over 30 days old, re-stamp it with today's
// count (history keeps the last 3 points) and carry entry.spike forward untouched, as setCitationSnapshot does.
function emergingRestamp(snap, citations, now) {
  const days = (now - new Date(snap.date)) / 86400000;
  if (days <= 30) return snap;
  const next = { citations, date: now.toISOString() };
  const history = [...(snap.history || [{ citations: snap.citations, date: snap.date }]), next].slice(-3);
  return { ...next, history, ...(snap.spike ? { spike: snap.spike } : {}) };
}

describe("citation spike baseline is separate from the Emerging snapshot", () => {
  it("a monthly visitor with Emerging on still reaches a spike", () => {
    let snap = { citations: 10, date: at(2026, 0).toISOString(), spike: { citations: 10, date: at(2026, 0).toISOString() } };
    const counts = [10, 15, 20, 25, 30, 35, 40];
    let badges = 0;
    for (let m = 1; m <= 6; m++) {
      const now = at(2026, m);
      snap = emergingRestamp(snap, counts[m], now); // Emerging runs on the same page
      const d = citationSpikeDecision(snap, counts[m], now, settings);
      if (d.action === "badge") badges++;
      if (d.action === "badge" || d.action === "seed" || d.action === "rebase") {
        snap = { ...snap, spike: { citations: counts[m], date: now.toISOString() } };
      }
    }
    assert.equal(badges, 1);
  });
  it("an entry saved before the spike baseline existed uses its oldest history point", () => {
    const snap = {
      citations: 30, date: at(2026, 5).toISOString(),
      history: [{ citations: 10, date: at(2026, 0).toISOString() }, { citations: 20, date: at(2026, 3).toISOString() }, { citations: 30, date: at(2026, 5).toISOString() }],
    };
    assert.equal(spikeBaselineOf(snap).citations, 10);
    const d = citationSpikeDecision(snap, 40, at(2026, 6), settings);
    assert.equal(d.action, "badge");
    assert.equal(d.base.citations, 10);
  });
  it("prefers the stored spike baseline over the shared snapshot", () => {
    const snap = { citations: 30, date: at(2026, 5).toISOString(), spike: { citations: 12, date: at(2026, 0).toISOString() } };
    assert.equal(spikeBaselineOf(snap).citations, 12);
  });
});
