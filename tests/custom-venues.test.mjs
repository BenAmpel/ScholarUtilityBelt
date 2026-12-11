import { describe, it } from "node:test";
import assert from "node:assert/strict";

const { mergeCustomVenueList, describeMerge, parseCustomVenueCsv, describeImportDetail, compileCustomVenueIndex, cleanListName, MAX_ROWS, MAX_LABEL_LENGTH } =
  await import("../src/common/custom-venues.js");
const { customBadgeForVenue } = await import("../src/common/quality.js");

describe("parseCustomVenueCsv", () => {
  it("reads a headered file in any column order", () => {
    const r = parseCustomVenueCsv("Tier,Journal\nA,MIS Quarterly\nB,Decision Support Systems\n");
    assert.deepEqual(r.entries, [["MIS Quarterly", "A"], ["Decision Support Systems", "B"]]);
    assert.equal(r.error, "");
  });

  it("reads a headerless two-column file", () => {
    const r = parseCustomVenueCsv("Nature,Tier 1\nScience,Tier 1\n");
    assert.deepEqual(r.entries, [["Nature", "Tier 1"], ["Science", "Tier 1"]]);
  });

  it("handles quotes, embedded commas, doubled quotes, CRLF and a BOM", () => {
    const r = parseCustomVenueCsv('\uFEFFvenue,tier\r\n"Journal of ""Big"", Small Data",A\r\n');
    assert.deepEqual(r.entries, [['Journal of "Big", Small Data', "A"]]);
  });

  it("detects semicolon and tab delimiters", () => {
    assert.deepEqual(parseCustomVenueCsv("venue;rank\nNature;A").entries, [["Nature", "A"]]);
    assert.deepEqual(parseCustomVenueCsv("venue\ttier\nNature\tA").entries, [["Nature", "A"]]);
  });

  it("skips rows missing a venue or label and repeated venues, and counts them", () => {
    const r = parseCustomVenueCsv("venue,tier\nNature,A\n,B\nScience,\nnature,C\n");
    assert.deepEqual(r.entries, [["Nature", "A"]]);
    assert.equal(r.skipped, 3);
  });

  it("loads a raw JCR export: title lines, extra columns, copyright footer", () => {
    const jcr = [
      "Journal Citation Reports,,,,",
      '"Selected category: COMPUTER SCIENCE, INFORMATION SYSTEMS (invented sample)",,,,',
      "",
      "Journal name,JCR Abbreviation,ISSN,JIF Quartile,2024 JIF",
      "Example Journal of Testing,EX J TEST,1111-2222,Q1,12.5",
      '"Annals of Made-Up Data, Part B",ANN MADE UP,3333-4444,Q3,2.1',
      "Sample Letters,SAMPLE LETT,5555-6666,N/A,0.4",
      "",
      "Copyright (c) 2025 Example Publisher. All rights reserved.,,,,",
      '"By exporting the selected data, you agree to the invented terms of use.",,,,',
    ].join("\r\n");
    const r = parseCustomVenueCsv(jcr);
    assert.deepEqual(r.entries, [
      ["Example Journal of Testing", "Q1"],
      ["Annals of Made-Up Data, Part B", "Q3"],
      ["Sample Letters", "N/A"],
    ]);
    assert.equal(r.skipped, 0);
    assert.equal(r.error, "");
    assert.equal(r.titleRows, 2);
    assert.equal(r.footerRows, 2);
    assert.equal(r.venueHeader, "Journal name");
    assert.equal(r.labelHeader, "JIF Quartile");
    assert.equal(
      describeImportDetail(r),
      'Skipped 2 title rows and 2 footer rows. Venue from "Journal name", tier from "JIF Quartile".'
    );
  });

  it("reports no skipped rows for a plain headered file, and names the columns", () => {
    const r = parseCustomVenueCsv("Tier,Journal\nA,Example Journal\n");
    assert.equal(r.titleRows, 0);
    assert.equal(r.footerRows, 0);
    assert.equal(r.venueHeader, "Journal");
    assert.equal(r.labelHeader, "Tier");
    assert.equal(describeImportDetail(r), 'Venue from "Journal", tier from "Tier".');
  });

  it("reports no column names for a headerless file", () => {
    const r = parseCustomVenueCsv("Example Journal,A\n");
    assert.equal(r.venueHeader, "");
    assert.equal(describeImportDetail(r), "");
  });

  it("describeImportDetail uses singular wording and omits zero parts", () => {
    assert.equal(describeImportDetail({ titleRows: 1, footerRows: 0, venueHeader: "", labelHeader: "" }), "Skipped 1 title row.");
    assert.equal(describeImportDetail({ titleRows: 0, footerRows: 1, venueHeader: "J", labelHeader: "" }), 'Skipped 1 footer row. Venue from "J".');
    assert.equal(describeImportDetail(null), "");
    assert.equal(describeImportDetail({}), "");
  });

  it("accepts Journal Name and Category Quartile aliases in any case, and ignores JCR Abbreviation", () => {
    const r = parseCustomVenueCsv("Title line\n  JCR ABBREVIATION , category quartile , JOURNAL NAME \nEX J,Q2,Example Journal\n");
    assert.deepEqual(r.entries, [["Example Journal", "Q2"]]);
  });

  it("reads a semicolon JCR export with a title line that has no delimiter", () => {
    const r = parseCustomVenueCsv("Journal Citation Reports\nJournal name;JIF Quartile\nExample Journal;Q1\nCopyright (c) 2025 Example\n");
    assert.deepEqual(r.entries, [["Example Journal", "Q1"]]);
    assert.equal(r.skipped, 0);
  });

  it("still counts a venue without a tier as skipped when the header is on the first row", () => {
    const r = parseCustomVenueCsv("Journal name,JIF Quartile\nExample Journal,Q1\nLonely Journal,\n");
    assert.deepEqual(r.entries, [["Example Journal", "Q1"]]);
    assert.equal(r.skipped, 1);
  });

  it("truncates long labels", () => {
    const r = parseCustomVenueCsv(`venue,tier\nNature,${"x".repeat(40)}`);
    assert.equal(r.entries[0][1].length, MAX_LABEL_LENGTH);
  });

  it("caps the number of rows", () => {
    const rows = Array.from({ length: MAX_ROWS + 5 }, (_, i) => `Journal Number ${i} Quarterly,A`).join("\n");
    const r = parseCustomVenueCsv(rows);
    assert.equal(r.entries.length, MAX_ROWS);
    assert.equal(r.truncated, true);
  });

  it("reports an error for empty or unusable input", () => {
    assert.match(parseCustomVenueCsv("").error, /empty/i);
    assert.match(parseCustomVenueCsv("   \n  ").error, /empty/i);
    assert.match(parseCustomVenueCsv("venue,tier\n,\n").error, /no usable rows/i);
    assert.match(parseCustomVenueCsv("justonecolumn\nNature").error, /no usable rows/i);
  });

  it("never throws on odd input", () => {
    for (const bad of [null, undefined, 42, '"unterminated,A', "\u0000\u0001"]) {
      assert.doesNotThrow(() => parseCustomVenueCsv(bad));
    }
  });
});

describe("custom badge lookup", () => {
  const entries = [["MIS Quarterly", "A"], ["Information Systems Research", "A"], ["Decision Support Systems", "B"]];
  const custom = { name: "Dean's list", map: compileCustomVenueIndex(entries) };

  it("matches ignoring case and punctuation", () => {
    const b = customBadgeForVenue("mis quarterly.", custom);
    assert.equal(b.kind, "custom");
    assert.equal(b.text, "A");
    assert.match(b.metadata.system, /Dean's list/);
  });

  it("matches a Scholar venue string that continues past the listed name", () => {
    assert.equal(customBadgeForVenue("Decision Support Systems 142", custom)?.text, "B");
  });

  it("returns null for unlisted venues, an empty venue, or no list", () => {
    assert.equal(customBadgeForVenue("Journal of Unrelated Things", custom), null);
    assert.equal(customBadgeForVenue("", custom), null);
    assert.equal(customBadgeForVenue("MIS Quarterly", null), null);
    assert.equal(customBadgeForVenue("MIS Quarterly", { name: "x", map: new Map() }), null);
  });
});

describe("cleanListName", () => {
  it("trims, collapses whitespace, limits length and defaults", () => {
    assert.equal(cleanListName("  Dean   list "), "Dean list");
    assert.equal(cleanListName("x".repeat(100)).length, 40);
    assert.equal(cleanListName(""), "My list");
    assert.equal(cleanListName(undefined), "My list");
  });
});

describe("mergeCustomVenueList", () => {
  const base = () => ({ name: "Dept", uploadedAt: "2026-01-01T00:00:00.000Z", entries: [["MIS Quarterly", "A"], ["Nature", "B"]] });
  const now = new Date("2026-11-16T00:00:00Z");

  it("adds new venues and keeps existing entries", () => {
    const r = mergeCustomVenueList(base(), [["Science", "A"], ["Cell", "C"]], { now });
    assert.deepEqual(r.list.entries, [["MIS Quarterly", "A"], ["Nature", "B"], ["Science", "A"], ["Cell", "C"]]);
    assert.equal(r.added, 2);
    assert.equal(r.updated, 0);
    assert.equal(r.list.name, "Dept");
  });

  it("matches duplicates by normalized name and the uploaded row wins", () => {
    const r = mergeCustomVenueList(base(), [["NATURE.", "A*"], ["mis quarterly", "A"], ["Cell", "C"]], { now });
    assert.deepEqual(r.list.entries[1], ["NATURE.", "A*"]);
    assert.equal(r.list.entries.length, 3);
    assert.equal(r.added, 1);
    assert.equal(r.updated, 1);
    assert.equal(r.unchanged, 1);
    assert.equal(describeMerge(r).startsWith("Added 1 venue, updated 1."), true);
  });

  it("does not change its inputs", () => {
    const b = base();
    mergeCustomVenueList(b, [["Nature", "Z"]], { now });
    assert.deepEqual(b, base());
  });

  it("starts a list when none exists", () => {
    const r = mergeCustomVenueList(null, [["Nature", "A"]], { name: "  Mine ", now });
    assert.equal(r.list.name, "Mine");
    assert.deepEqual(r.list.entries, [["Nature", "A"]]);
  });

  it("stops at MAX_ROWS and counts what was dropped", () => {
    const full = { name: "x", uploadedAt: "", entries: Array.from({ length: MAX_ROWS }, (_, i) => [`Journal ${i} Alpha`, "A"]) };
    const r = mergeCustomVenueList(full, [["Brand New Venue", "A"], ["Journal 3 Alpha", "B"]], { now });
    assert.equal(r.added, 0);
    assert.equal(r.dropped, 1);
    assert.equal(r.updated, 1);
    assert.equal(r.list.entries.length, MAX_ROWS);
  });

  it("replace path is unchanged: a parsed upload is stored as the whole list", () => {
    const parsed = parseCustomVenueCsv("venue,tier\nScience,A\n");
    assert.deepEqual(parsed.entries, [["Science", "A"]]);
  });
});
