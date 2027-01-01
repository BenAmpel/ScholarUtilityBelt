import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";

const root = new URL("..", import.meta.url);
const bundled = JSON.parse(gunzipSync(readFileSync(new URL("src/data/scimago_2025_quartiles.json.gz", root))).toString("utf8"));
const buildScript = readFileSync(new URL("scripts/build_scimago_quartiles.py", root), "utf8");

// Issue 142: a user expected Q2 for Services Marketing Quarterly. The bundled value is SCImago's "SJR Best Quartile"
// column: Q3 in the 2024 export, Q2 in the 2025 one (scimagojr 2025.csv). A different quartile elsewhere is another edition or a single
// subject category, not a different rule here.
describe("bundled SJR 2025 quartiles", () => {
  it("pins Services Marketing Quarterly to the 2025 source value", () => {
    assert.equal(bundled.meta.year, 2025);
    assert.equal(bundled.index["services marketing quarterly"], "Q2");
  });

  it("is built from SCImago's best-quartile column, keeping the best when titles collide", () => {
    assert.match(buildScript, /"SJR Best Quartile"/);
    assert.match(buildScript, /idx\[k\] = best_quartile\(idx\.get\(k, ""\), q\)/);
    assert.match(buildScript, /int\(qa\[1\]\) <= int\(qb\[1\]\)/);
  });

  it("lists a journal SCImago renamed under the short name Scholar shows too", () => {
    assert.equal(bundled.index["endocrinology"], bundled.index["endocrinology united states"]);
    assert.equal(bundled.index["quaternary research"], "Q1");
    assert.equal(bundled.index["international small business journal"], "Q1");
    assert.equal(bundled.index["theranostics"], undefined); // SCImago marks it discontinued, without a quartile
  });

  it("holds only Q1 to Q4 values", () => {
    for (const q of Object.values(bundled.index)) assert.match(q, /^Q[1-4]$/);
  });
});

// Importing an export: which year it is, and how it differs from the built-in list. The journals are invented.
const q = await import("../src/common/quality.js");
const { badgeTooltip } = await import("../src/common/badge-prefs.js");

const BUILT_IN = {
  meta: bundled.meta,
  index: { "alpha letters": "Q1", "beta review": "Q2", "gamma studies": "Q3", "delta notes": "Q4", "epsilon 2000": "Q1" },
};
const exportOf = (header, rows) => [`Rank;Title;SJR Best Quartile;${header}`, ...rows.map(([t, v], i) => `${i + 1};"${t}";${v};5`)].join("\n");
const ROWS = [
  ["Alpha Letters", "Q1"],
  ["The Beta Review", "Q1"], // changed
  ["Gamma Studies", "Q4"], // the better of two rows for one title is kept, so this journal is unchanged
  ["Gamma Studies", "Q3"],
  ["Gamma Studies", "Q4"],
  ["Epsilon 2000", "Q2"], // changed, under a name that normalization shortens
  ["Zeta Bulletin", "Q2"], // new
  ["Eta Gazette", "-"], // no quartile, not counted
]; // "Delta Notes" is absent

describe("the year of an imported SJR file", () => {
  const year = (header) => q.parseScimagoCsv(exportOf(header, ROWS)).year;

  it("comes from the Total Docs. (year) column, not from Total Docs. (3years)", () => {
    assert.equal(year("Total Docs. (2023);Total Docs. (3years)"), 2023);
    assert.equal(year("Total Docs. (3years);Total Docs. (2022)"), 2022);
    assert.equal(year("Total Docs. (3years);Total Refs."), null);
    assert.equal(year("Total Docs. (2023);Total Docs. (2022)"), null);
  });

  it("is found in an HTML table's header cells by the same rule", () => {
    assert.equal(q.scimagoFromRows(["Title", "SJR Best Quartile", "Total Docs. (2021)"], [["A", "Q1", "3"]]).year, 2021);
    assert.equal(q.scimagoFromRows(["Name", "Rank"], [["A", "1"]]), null);
  });

  it("can come from the file name, unless the name is not clear", () => {
    assert.equal(q.scimagoFileYear("scimagojr 2024.csv"), 2024);
    assert.equal(q.scimagoFileYear("scimagojr_2021.csv"), 2021);
    assert.equal(q.scimagoFileYear("saved 2026 scimagojr-2020.xls"), 2020);
    assert.equal(q.scimagoFileYear("scimagojr.csv"), null);
    assert.equal(q.scimagoFileYear("journals-20240105.csv"), null);
    assert.equal(q.scimagoFileYear("2019 to 2023.csv"), null);
  });

  it("still refuses a file without the two columns", () => {
    assert.throws(() => q.parseScimagoCsv("a;b\n1;2"), /CSV missing columns: Title and Best Quartile\./);
  });
});

describe("an imported SJR list against the built-in one", () => {
  const imported = q.parseScimagoCsv(exportOf("Total Docs. (2023)", ROWS));
  const counts = q.compareQuartileLists(imported.index, BUILT_IN);
  const meta = { source: "SCImago (SJR export)", importedAt: "2026-12-24T10:00:00Z", year: imported.year };

  it("counts changed, new and absent journals", () => {
    assert.deepEqual(counts, { year: "2025", changed: 2, added: 1, absent: 1 });
    assert.equal(
      q.quartileListSummary(imported.index, meta, counts),
      "Quartiles in use: your imported SCImago file, 2023. Compared with the built-in 2025 list, 2 journals have a different quartile, 1 is new and 1 built-in journal is not in this list. Imported 2026-12-24. Rows in the Quartiles CSV box override it."
    );
  });

  it("states no count when the built-in list cannot be read", () => {
    assert.throws(() => q.compareQuartileLists(imported.index, {}), /empty/);
    const text = q.quartileListSummary(imported.index, { ...meta, year: null }, null);
    assert.match(text, /^Quartiles in use: your imported SCImago file, year not recorded\. It could not be compared with the built-in list\./);
    assert.doesNotMatch(text, /different quartile|2025 list/);
  });

  it("tells the built-in list and no list from an imported one", () => {
    assert.equal(q.quartileListSummary(BUILT_IN.index, bundled.meta, null), "Quartiles in use: the built-in SCImago Journal Rank list, 2025.");
    assert.match(q.quartileListSummary({}, null, null), /^No SJR list is loaded\./);
  });

  it("finds nothing different in the built-in list written out and imported again", () => {
    const text = ["Title;SJR Best Quartile", ...Object.entries(bundled.index).map(([t, v]) => `"${t}";${v}`)].join("\n");
    const again = q.parseScimagoCsv(text);
    assert.deepEqual(q.compareQuartileLists(again.index, bundled), { year: "2025", changed: 0, added: 0, absent: 0 });
  });
});

describe("an imported list with no recorded year", () => {
  // As older versions stored a file import: no year.
  const meta = { quartilesMeta: { source: "SCImago (SJR export)", importedAt: "2025-01-01T00:00:00Z", rowCount: 1 } };
  const extra = { quartilesIndex: { "alpha letters": "Q1" }, ...meta };

  class El {
    constructor() { this.children = []; this.textContent = ""; this.attrs = {}; }
    setAttribute(k, v) { this.attrs[k] = v; }
    appendChild(c) { this.children.push(c); return c; }
    addEventListener() {}
    text() { return [this.textContent, ...Object.values(this.attrs), ...this.children.map((c) => c.text())].join(" "); }
  }
  const doc = { createElement: () => new El() };

  const shown = (settings) => {
    const idx = q.compileQualityIndex(settings, extra);
    const badge = q.qualityBadgesForVenue("Alpha Letters", idx).find((b) => b.kind === "quartile");
    const correction = { ...q.quartileCorrection(badge, idx), meta: meta.quartilesMeta, onChoose() {} };
    const note = q.renderRankDiffers(doc, badge, { onOpenOptions() {}, correction });
    const panel = q.renderBadgeExplanation(doc, badge, meta);
    return [badgeTooltip(badge, meta), badge.metadata.system, q.explainBadge(badge, meta).edition, note.text(), panel.text()].join(" | ");
  };

  it("never shows the built-in list's year", () => {
    for (const settings of [{}, { qualityQuartiles: "Alpha Letters,Q2" }]) {
      const text = shown(settings);
      assert.match(text, /year not recorded/);
      assert.match(text, /Edition not recorded/);
      assert.doesNotMatch(text, /2024|2025/);
    }
  });

  it("the built-in list says 2025", () => {
    assert.equal(q.quartileListYear(bundled.meta), "2025");
    assert.equal(q.quartileListYear(null), "2025");
    assert.equal(q.quartileListYear({ source: "SCImago (download)", year: 2022 }), "2022");
  });
});
