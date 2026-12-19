import { describe, it } from "node:test";
import assert from "node:assert/strict";

const {
  SEEN_CAP, normalizeTitleKey, seenKey, seenKeys, lookupSeen, recordVisit, capSeen, mergeVisits,
  decisionStatus, buildScreenedMap, lookupScreened, formatDay, selectMarkers,
} = await import("../src/common/seen-markers.js");

describe("keys", () => {
  it("prefers the cluster id, falls back to a normalised title, else empty", () => {
    assert.equal(seenKey({ clusterId: "123", title: "X" }), "cid:123");
    assert.equal(seenKey({ title: "  Deep   Learning: A Survey! " }), "t:deep learning a survey");
    assert.equal(seenKey({}), "");
    assert.equal(seenKey(), "");
    assert.equal(normalizeTitleKey("!!!"), "");
  });
  it("lists both keys, most specific first", () => {
    assert.deepEqual(seenKeys({ clusterId: "9", title: "A b" }), ["cid:9", "t:a b"]);
  });
  it("caps very long titles", () => {
    assert.equal(normalizeTitleKey("a".repeat(500)).length, 202);
  });
});

describe("recordVisit and mergeVisits", () => {
  it("counts repeated opens in one burst", () => {
    const p = {};
    recordVisit(p, "cid:1", 1000);
    recordVisit(p, "cid:1", 3000);
    assert.deepEqual(p["cid:1"], { firstSeen: 1000, lastOpened: 3000, opens: 2 });
  });
  it("ignores empty keys and bad times", () => {
    const p = {};
    recordVisit(p, "", 1000);
    recordVisit(p, "cid:1", NaN);
    recordVisit(p, "cid:1", 0);
    assert.deepEqual(p, {});
  });
  it("merges into stored: earliest firstSeen, latest lastOpened, summed opens", () => {
    const stored = { "cid:1": { firstSeen: 500, lastOpened: 900, opens: 2 } };
    const pending = { "cid:1": { firstSeen: 1000, lastOpened: 2000, opens: 1 }, "t:x": { firstSeen: 5, lastOpened: 5, opens: 1 } };
    const out = mergeVisits(stored, pending);
    assert.deepEqual(out["cid:1"], { firstSeen: 500, lastOpened: 2000, opens: 3 });
    assert.deepEqual(out["t:x"], { firstSeen: 5, lastOpened: 5, opens: 1 });
  });
  it("does not change its inputs", () => {
    const stored = { a: { firstSeen: 1, lastOpened: 2, opens: 1 } };
    const pending = { a: { firstSeen: 3, lastOpened: 4, opens: 1 } };
    mergeVisits(stored, pending);
    assert.deepEqual(stored.a, { firstSeen: 1, lastOpened: 2, opens: 1 });
  });
  it("drops malformed entries and survives junk input", () => {
    const out = mergeVisits({ bad: "x", worse: { firstSeen: "no" }, ok: { firstSeen: 1, lastOpened: 2, opens: 1 } }, null);
    assert.deepEqual(Object.keys(out), ["ok"]);
    assert.deepEqual(mergeVisits(undefined, undefined), {});
  });
  it("repairs odd values (opens below 1, firstSeen after lastOpened)", () => {
    const out = mergeVisits({ a: { firstSeen: 10, lastOpened: 5, opens: 0 } }, {});
    assert.deepEqual(out.a, { firstSeen: 5, lastOpened: 5, opens: 1 });
  });
});

describe("capSeen", () => {
  it("returns the same map under the cap", () => {
    const m = { a: { firstSeen: 1, lastOpened: 1, opens: 1 } };
    assert.equal(capSeen(m, 5), m);
  });
  it("evicts the oldest lastOpened first", () => {
    const m = {};
    for (let i = 1; i <= 10; i++) m[`k${i}`] = { firstSeen: i, lastOpened: i, opens: 1 };
    const out = capSeen(m, 3);
    assert.deepEqual(Object.keys(out).sort(), ["k10", "k8", "k9"]);
  });
  it("mergeVisits applies the cap, keeping a fresh visit", () => {
    const stored = {};
    for (let i = 1; i <= SEEN_CAP; i++) stored[`k${i}`] = { firstSeen: i, lastOpened: i, opens: 1 };
    const out = mergeVisits(stored, { fresh: { firstSeen: SEEN_CAP + 5, lastOpened: SEEN_CAP + 5, opens: 1 } });
    assert.equal(Object.keys(out).length, SEEN_CAP);
    assert.ok(out.fresh);
    assert.equal(out.k1, undefined);
  });
  it("a cap of zero empties the map", () => {
    assert.deepEqual(capSeen({ a: { firstSeen: 1, lastOpened: 1, opens: 1 } }, 0), {});
  });
});

describe("lookupSeen", () => {
  const seen = { "cid:1": { firstSeen: 1, lastOpened: 2, opens: 1 }, "t:a paper": { firstSeen: 3, lastOpened: 4, opens: 1 } };
  it("finds by cluster id, then by title", () => {
    assert.equal(lookupSeen(seen, { clusterId: "1", title: "Other" }).lastOpened, 2);
    assert.equal(lookupSeen(seen, { clusterId: "2", title: "A Paper" }).lastOpened, 4);
    assert.equal(lookupSeen(seen, { title: "Nothing" }), null);
    assert.equal(lookupSeen(null, { title: "A paper" }), null);
  });
});

describe("screening status", () => {
  it("override wins, then votes, then status", () => {
    assert.equal(decisionStatus({ overrideStatus: "exclude", votes: [{ status: "include" }] }), "exclude");
    assert.equal(decisionStatus({ votes: [{ status: "include" }, { status: "include" }, { status: "exclude" }] }), "include");
    assert.equal(decisionStatus({ votes: [{ status: "include" }, { status: "exclude" }] }), "conflict");
    assert.equal(decisionStatus({ status: "maybe" }), "maybe");
    assert.equal(decisionStatus({}), "unscreened");
    assert.equal(decisionStatus(null), "unscreened");
  });
  const projects = {
    old: { updatedAt: "2026-01-01", papers: { "cid:1": { title: "First Paper" } }, decisions: { "cid:1": { status: "exclude" } } },
    new: { updatedAt: "2026-06-01", papers: { "cid:1": { title: "First Paper" }, "doi:x": { title: "Second paper" } },
      decisions: { "cid:1": { status: "include" }, "doi:x": { status: "maybe" }, "cid:3": { status: "unscreened" } } },
  };
  it("the latest project wins and unscreened is left out", () => {
    const m = buildScreenedMap(projects);
    assert.equal(m["cid:1"], "include");
    assert.equal(m["doi:x"], "maybe");
    assert.equal(m["cid:3"], undefined);
  });
  it("a paper decided under a DOI id is still found by its title", () => {
    const m = buildScreenedMap(projects);
    assert.equal(lookupScreened(m, { key: "cid:77", clusterId: "77", title: "Second Paper" }), "maybe");
    assert.equal(lookupScreened(m, { key: "cid:1", clusterId: "1", title: "x" }), "include");
    assert.equal(lookupScreened(m, { key: "cid:5", title: "Unrelated" }), "");
    assert.equal(lookupScreened(null, {}), "");
  });
  it("copes with missing or odd project shapes", () => {
    assert.deepEqual(buildScreenedMap(null), {});
    assert.deepEqual(buildScreenedMap({ a: null, b: { decisions: "x" }, c: { decisions: { z: { status: "include" } } } }), { z: "include" });
  });
});

describe("selectMarkers", () => {
  const entry = { firstSeen: new Date(2026, 0, 5, 12).getTime(), lastOpened: new Date(2026, 1, 9, 12).getTime(), opens: 3 };
  it("returns nothing for an untouched row", () => {
    assert.deepEqual(selectMarkers({}), []);
    assert.deepEqual(selectMarkers(), []);
  });
  it("shows text labels in the order screened, saved, opened", () => {
    const m = selectMarkers({ seenEntry: entry, saved: true, screenedStatus: "include" });
    assert.deepEqual(m.map((x) => x.label), ["Screened: include", "Saved", "Opened"]);
    assert.deepEqual(m.map((x) => x.kind), ["screened", "saved", "opened"]);
  });
  it("puts the date and count in the Opened title", () => {
    const m = selectMarkers({ seenEntry: entry });
    assert.equal(m[0].title, "Opened 2026-02-09; 3 times, first on 2026-01-05");
    assert.equal(selectMarkers({ seenEntry: { firstSeen: entry.lastOpened, lastOpened: entry.lastOpened, opens: 1 } })[0].title, "Opened 2026-02-09");
  });
  it("labels a conflict and ignores unknown statuses", () => {
    assert.equal(selectMarkers({ screenedStatus: "conflict" })[0].label, "Screened: conflict");
    assert.deepEqual(selectMarkers({ screenedStatus: "banana" }), []);
  });
  it("formatDay rejects bad input", () => {
    assert.equal(formatDay("x"), "");
  });
});
