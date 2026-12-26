import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { join } from "node:path";

const bp = await import("../src/common/badge-prefs.js");
const { DEFAULT_SETTINGS } = await import("../src/common/storage.js");
const { LIST_EDITIONS } = await import("../src/common/quality.js");
const {
  RANKING_PREFS_KEY, DEFAULT_PRIMARY, MAX_PRIMARY, BUSINESS_GROUP, BUSINESS_LISTS,
  rankingSystems, normalizePrefs, rankingPrefChoices, splitBadges, badgeStrength, badgeTooltip, emergingText,
  EMERGING_MIN_PCT,
} = bp;

const root = fileURLToPath(new URL("..", import.meta.url));
const b = (kind, text, metadata = {}) => ({ kind, text, metadata });
const Q1 = () => b("quartile", "Q1", { quartile: "Q1" });
const ABS4 = () => b("abs", "ABS 4", { rank: "4" });
const ABDC_AS = () => b("abdc", "ABDC A*", { rank: "A*" });
const FT50 = () => b("ft50", "FT50");
const CORE_A = () => b("core", "CORE A*", { rank: "A*" });
const SSRN = () => b("preprint", "SSRN", { system: "Pre-print server" });

describe("badge-prefs constants", () => {
  it("keeps the contract names", () => {
    assert.equal(RANKING_PREFS_KEY, "primaryRankings");
    assert.deepEqual(DEFAULT_PRIMARY, ["quartile", "business"]);
    assert.ok(DEFAULT_PRIMARY.length <= MAX_PRIMARY);
  });
  it("storage default equals DEFAULT_PRIMARY", () => {
    assert.deepEqual(DEFAULT_SETTINGS[RANKING_PREFS_KEY], DEFAULT_PRIMARY);
  });
  it("is built as a dynamically loaded module", () => {
    assert.match(readFileSync(join(root, "build.js"), "utf8"), /'src\/common\/badge-prefs\.js',\s*'--bundle=false'/);
  });
});

describe("rankingSystems", () => {
  const systems = rankingSystems();
  const byId = Object.fromEntries(systems.map((s) => [s.id, s]));
  it("has one entry per badged system with the documented shape", () => {
    for (const id of ["quartile", "abs", "abdc", "vhb", "fnege", "ft50", "utd24", "core", "ccf", "era", "norwegian", "kci", "tssci", "h5", "if", "jcr", "custom", "top2pct"]) {
      assert.ok(byId[id], id);
      assert.equal(typeof byId[id].label, "string");
      assert.ok(byId[id].label.length > 0);
      assert.equal(typeof byId[id].source, "string");
      assert.ok(byId[id].year === null || Number.isInteger(byId[id].year), id);
    }
    assert.equal(new Set(systems.map((s) => s.id)).size, systems.length);
  });
  it("reads years from the edition table and never invents one", () => {
    assert.equal(byId.quartile.year, 2024);
    assert.equal(byId.quartile.source, "SCImago Journal Rank");
    assert.equal(byId.abdc.year, 2025);
    assert.equal(byId.abs.year, 2024);
    assert.equal(byId.vhb.year, 2024);
    assert.equal(byId.fnege.year, 2025);
    assert.equal(byId.era.year, 2023);
    assert.equal(byId.h5.year, 2025);
    assert.equal(byId.if.year, 2024);
    for (const id of ["ft50", "utd24", "ccf", "norwegian", "core", "jcr", "custom"]) assert.equal(byId[id].year, null, id);
    // Every number matches the table it came from.
    for (const s of systems) if (s.year && LIST_EDITIONS[s.id]) assert.ok(String(LIST_EDITIONS[s.id].edition).startsWith(String(s.year)), s.id);
  });
  it("pins the top-2% year to the dataset build script", () => {
    const script = readFileSync(join(root, "scripts/build_top2pct.mjs"), "utf8");
    const year = Number(script.match(/const DATASET = \{[^}]*year:\s*(\d{4})/)[1]);
    assert.equal(byId.top2pct.year, year);
    assert.equal(byId.top2pct.scope, "researcher");
  });
  it("top-2% is never offered as a row list", () => {
    const values = rankingPrefChoices().map((c) => c.value);
    assert.ok(!values.includes("top2pct"));
    assert.equal(values[0], BUSINESS_GROUP);
    assert.ok(values.includes("quartile") && values.includes("core"));
  });
});

describe("normalizePrefs", () => {
  it("falls back to the default for missing, empty or junk input", () => {
    assert.deepEqual(normalizePrefs(undefined), DEFAULT_PRIMARY);
    assert.deepEqual(normalizePrefs([]), DEFAULT_PRIMARY);
    assert.deepEqual(normalizePrefs(["nope", 3, null]), DEFAULT_PRIMARY);
    assert.deepEqual(normalizePrefs("quartile"), DEFAULT_PRIMARY);
  });
  it("drops unknown ids and repeats, keeps order, caps at two", () => {
    assert.deepEqual(normalizePrefs(["core", "core", "x", "ccf", "abdc"]), ["core", "ccf"]);
    assert.deepEqual(normalizePrefs(["top2pct", "vhb"]), ["vhb"]);
  });
});

describe("splitBadges", () => {
  it("default: best quartile, then the first business list in BUSINESS_LISTS order", () => {
    const row = [ABDC_AS(), b("vhb", "VHB A+", { rank: "A+" }), ABS4(), Q1(), FT50(), b("h5", "h5: 120", { h5: 120 })];
    const { primary, rest, status } = splitBadges(row, undefined);
    assert.deepEqual(primary.map((x) => x.kind), ["quartile", "abs"]);
    assert.deepEqual(rest.map((x) => x.kind), ["abdc", "vhb", "ft50", "h5"]);
    assert.deepEqual(status, []);
    assert.equal(BUSINESS_LISTS[0], "abs");
  });
  it("returns the same objects, and every badge exactly once", () => {
    const row = [Q1(), ABS4(), ABDC_AS(), SSRN()];
    const { primary, rest, status } = splitBadges(row, ["abdc"]);
    const all = [...primary, ...rest, ...status];
    assert.equal(all.length, row.length);
    for (const x of row) assert.ok(all.includes(x));
  });
  it("follows the user's order, not the row's", () => {
    const row = [Q1(), ABS4(), CORE_A()];
    assert.deepEqual(splitBadges(row, ["core", "quartile"]).primary.map((x) => x.kind), ["core", "quartile"]);
  });
  it("never puts more than two in primary", () => {
    const row = [Q1(), ABS4(), ABDC_AS(), FT50()];
    assert.equal(splitBadges(row, ["quartile", "abs", "abdc"]).primary.length, 2);
  });
  it("takes one JCR badge per slot", () => {
    const row = [b("jcr", "JIF Q1", { quartile: "Q1" }), b("jcr", "JCI Q2", { quartile: "Q2" }), Q1()];
    const { primary, rest } = splitBadges(row, ["jcr"]);
    assert.deepEqual(primary.map((x) => x.text), ["JIF Q1"]);
    assert.deepEqual(rest.map((x) => x.text), ["JCI Q2", "Q1"]);
  });
  it("one preferred list matching gives one primary badge", () => {
    const { primary } = splitBadges([Q1(), CORE_A()], ["quartile", "ccf"]);
    assert.deepEqual(primary.map((x) => x.kind), ["quartile"]);
  });
  it("no preferred match: the single strongest badge", () => {
    const row = [b("h5", "h5: 30", { h5: 30 }), CORE_A(), b("ccf", "CCF B", { rank: "B" })];
    const { primary, rest } = splitBadges(row, ["quartile", "business"]);
    assert.deepEqual(primary.map((x) => x.kind), ["core"]);
    assert.equal(rest.length, 2);
  });
  it("strongest-badge ties go to the earlier badge", () => {
    const row = [FT50(), b("utd24", "UTD24")];
    assert.equal(splitBadges(row, ["ccf"]).primary[0].kind, "ft50");
  });
  it("keeps pre-print and Findings labels out of the ranking slots, in status", () => {
    const findings = b("findings", "ACL Findings");
    const { primary, rest, status } = splitBadges([SSRN(), findings, Q1()], undefined);
    assert.deepEqual(primary.map((x) => x.kind), ["quartile"]);
    assert.deepEqual(rest, []);
    assert.deepEqual(status.map((x) => x.kind), ["preprint", "findings"]);
  });
  it("status-only and empty rows", () => {
    assert.deepEqual(splitBadges([SSRN()], undefined).primary, []);
    assert.deepEqual(splitBadges([], ["quartile"]), { primary: [], rest: [], status: [] });
    assert.deepEqual(splitBadges(null, null), { primary: [], rest: [], status: [] });
  });
});

describe("badgeStrength", () => {
  it("orders grades within a list and puts top grades level across lists", () => {
    assert.ok(badgeStrength(b("abdc", "ABDC A*", { rank: "A*" })) > badgeStrength(b("abdc", "ABDC A", { rank: "A" })));
    assert.ok(badgeStrength(b("abs", "ABS 4*", { rank: "4*" })) > badgeStrength(ABS4()));
    assert.ok(badgeStrength(Q1()) > badgeStrength(b("quartile", "Q3", { quartile: "Q3" })));
    assert.equal(badgeStrength(FT50()), 1);
    assert.equal(badgeStrength(b("vhb", "VHB A+", { rank: "A+" })), 1);
    assert.equal(badgeStrength(b("norwegian", "Level 2", { level: "2" })), 0.85);
    assert.equal(badgeStrength(b("jcr", "JIF Q2", { quartile: "Q2" })), 0.55);
    assert.equal(badgeStrength(b("mystery", "?")), 0);
  });
  it("caps open-ended numbers below the top grade", () => {
    assert.equal(badgeStrength(b("h5", "h5: 400", { h5: 400 })), 0.9);
    assert.equal(badgeStrength(b("if", "IF 50.0", { impact: 50 })), 0.9);
    assert.equal(badgeStrength(b("h5", "h5: x", {})), 0);
  });
});

describe("badgeTooltip", () => {
  it("names the list, year and grade", () => {
    assert.equal(badgeTooltip(Q1()), "SCImago Journal Rank 2024: Q1, the best quartile across the journal's subject categories");
    assert.equal(badgeTooltip(ABDC_AS()), "ABDC Journal Quality List 2025: rank A*");
    assert.equal(badgeTooltip(FT50()), "Financial Times 50 research journals: listed");
    assert.equal(badgeTooltip(b("norwegian", "Level 2", { level: "2" })), "Norwegian Register for Scientific Journals: Level 2");
    assert.equal(badgeTooltip(b("h5", "h5: 85", { h5: 85 })), "Google Scholar Metrics 2025: h5-index 85");
    assert.equal(badgeTooltip(b("if", "IF 7.3", { impact: 7.31 })), "Journal Impact Factor 2024: 7.3");
  });
  it("leaves out a year the repo does not record", () => {
    assert.ok(!/\d{4}/.test(badgeTooltip(b("ccf", "CCF A", { rank: "A" }))));
    assert.ok(!/\d{4}/.test(badgeTooltip(CORE_A())));
  });
  it("uses the year of an imported file when given", () => {
    assert.match(badgeTooltip(Q1(), { quartilesMeta: { year: 2025 } }), /^SCImago Journal Rank 2025: Q1/);
  });
  it("names a JCR category when the import has one", () => {
    const jcr = b("jcr", "JIF Q1", { quartile: "Q1", system: "JCR Journal Impact Factor", jcrData: { category: "Computer Science, Information Systems" } });
    assert.equal(badgeTooltip(jcr, { jcrMeta: { year: 2024 } }), "Journal Citation Reports 2024: Q1 in Computer Science, Information Systems (Journal Impact Factor)");
  });
  it("keeps the close-match warning", () => {
    const near = b("abdc", "ABDC A", { rank: "A", nearMatch: "journal of x research" });
    assert.match(badgeTooltip(near), /Close match, not exact: the list entry is "journal of x research"$/);
    const vetted = b("abdc", "ABDC A", { rank: "A", nearMatch: "journal of x jx", nearMatchVetted: true });
    assert.match(badgeTooltip(vetted), /Listed as "journal of x jx"$/);
  });
  it("describes non-ranking labels plainly", () => {
    assert.match(badgeTooltip(SSRN()), /not a peer-reviewed venue/);
    assert.match(badgeTooltip(b("custom", "Gold", { listName: "Dept list" })), /^Your list "Dept list": Gold$/);
    assert.equal(badgeTooltip(null), "");
  });
});

describe("emergingText", () => {
  it("replaces 'Emerging ~-29%' with a peer comparison, not a trend", () => {
    const t = emergingText(-29);
    assert.equal(t.short, "Cited less than peers");
    assert.equal(t.explain, "This paper has 29% fewer citations than the median of the papers from the same venue and year seen on Scholar pages.");
    assert.doesNotMatch(t.short + t.explain, /slow|rising|trend|emerging/i);
  });
  it("above peers, and large gaps as a multiple", () => {
    assert.equal(emergingText(45).short, "Cited more than peers");
    assert.equal(emergingText(240).explain, "This paper has about 3.4 times as many citations as the median of the papers from the same venue and year seen on Scholar pages.");
    assert.equal(emergingText(100).explain, "This paper has about 2 times as many citations as the median of the papers from the same venue and year seen on Scholar pages.");
  });
  it("hides weak or missing signals", () => {
    assert.equal(emergingText(EMERGING_MIN_PCT - 0.1).short, null);
    assert.equal(emergingText(-9).short, null);
    assert.equal(emergingText(EMERGING_MIN_PCT).short, "Cited more than peers");
    assert.deepEqual(emergingText(null), { short: null, explain: "" });
    assert.deepEqual(emergingText(Number.NaN), { short: null, explain: "" });
    assert.deepEqual(emergingText("12"), { short: null, explain: "" });
  });
  it("says when the comparison is a yearly rate or a small sample", () => {
    assert.equal(emergingText({ pct: -40, basis: "rate" }).explain,
      "This paper gains citations 40% slower per year than the median of the papers from the same venue and year seen on Scholar pages.");
    assert.equal(emergingText({ pct: 30, lowConfidence: true }).explain,
      "This paper has 30% more citations than the median of the papers from the same venue and year seen on Scholar pages, and only a few such papers have been seen so far.");
  });
  it("names OpenAlex when that is the comparison group", () => {
    assert.equal(emergingText({ pct: -29, source: "openalex" }).explain,
      "This paper has 29% fewer citations than the median paper OpenAlex lists for the same venue and year.");
  });
  it("says 'no citations yet' at -100%", () => {
    const t = emergingText(-100);
    assert.equal(t.short, "Cited less than peers");
    assert.equal(t.explain, "This paper has no citations yet, while the median of the papers from the same venue and year seen on Scholar pages has some.");
  });
  it("every explanation is one sentence", () => {
    for (const v of [-100, -80, -29, 15, 99.6, 300, { pct: 500, basis: "rate", lowConfidence: true }]) {
      const e = emergingText(v).explain;
      assert.equal((e.match(/\.(\s|$)/g) || []).length, 1, e);
    }
  });
});
