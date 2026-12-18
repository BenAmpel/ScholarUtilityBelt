import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { csvCell } from "../src/common/bibtex.js";
import { searchLogToCsv } from "../src/common/reference-import.js";

// A bare carriage return is a row break in some spreadsheets, so a field holding one must be quoted, otherwise a
// following "=1+1" would start a new row as a formula.
describe("CSV fields with a bare carriage return are quoted", () => {
  it("shared csvCell (used by the library export)", () => {
    assert.equal(csvCell("abc\r=1+1"), '"abc\r=1+1"');
    assert.equal(csvCell("=1+1"), "'=1+1");
  });
  it("content.js csvEscape", () => {
    const src = readFileSync(new URL("../src/content/content.js", import.meta.url), "utf8");
    const m = src.match(/function csvEscape\(value\) \{[\s\S]*?\n  \}\n/);
    assert.ok(m, "csvEscape not found");
    const csvEscape = new Function(`${m[0]}; return csvEscape;`)();
    assert.equal(csvEscape("abc\r=1+1"), '"abc\r=1+1"');
    assert.equal(csvEscape("=1+1"), "'=1+1");
    assert.equal(csvEscape(-5), "-5");
  });
  it("library.js delegates to csvCell", () => {
    const src = readFileSync(new URL("../src/library/library.js", import.meta.url), "utf8");
    assert.match(src, /function escapeCsvField\(val\) \{\s*return csvCell\(val\);/);
  });
  it("search-log fallback escaper", () => {
    const csv = searchLogToCsv([{ query: "abc\r=1+1" }]);
    assert.ok(csv.includes('"abc\r=1+1"'), csv);
  });
});
