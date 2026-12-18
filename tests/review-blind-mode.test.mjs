import { describe, it } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const { reviewerStatLine, applyConflictFilters, BLIND_CONFLICTS_NOTE } = await import("../src/content/review-workspace.js");

const reviewer = { total: 10, include: 6, exclude: 3 };
const rows = [
  { id: "a", status: "include", consensus: "conflict" },
  { id: "b", status: "include", consensus: "include" },
  { id: "c", status: "exclude", consensus: "exclude" },
];

describe("blind screening hides disagreements", () => {
  it("reviewer rows show only the screen total while blind", () => {
    assert.equal(reviewerStatLine(reviewer, true), "10 screens");
    assert.match(reviewerStatLine(reviewer, false), /6 include · 3 exclude/);
  });

  it("conflict filters are ignored while blind", () => {
    const ids = (o) => applyConflictFilters(rows, o).map((r) => r.id);
    assert.deepEqual(ids({ blind: true, decisionFilter: "conflict", conflictOnly: false }), ["a", "b", "c"]);
    assert.deepEqual(ids({ blind: true, decisionFilter: "all", conflictOnly: true }), ["a", "b", "c"]);
    assert.deepEqual(ids({ blind: true, decisionFilter: "include", conflictOnly: true }), ["a", "b"]);
  });

  it("conflict filters still work when not blind", () => {
    const ids = (o) => applyConflictFilters(rows, o).map((r) => r.id);
    assert.deepEqual(ids({ blind: false, decisionFilter: "conflict", conflictOnly: false }), ["a"]);
    assert.deepEqual(ids({ blind: false, decisionFilter: "all", conflictOnly: true }), ["a"]);
    assert.deepEqual(ids({ blind: false, decisionFilter: "exclude", conflictOnly: false }), ["c"]);
  });

  it("uses the same blind message as the agreement tab", () => {
    assert.match(BLIND_CONFLICTS_NOTE, /Blind screening is on, so individual votes are hidden/);
    const src = fs.readFileSync(new URL("../src/content/review-workspace.js", import.meta.url), "utf8");
    assert.equal(src.split("Blind screening is on, so individual votes").length - 1, 1, "message defined once");
    assert.match(src, /blindTeam \? `<div class="su-review-muted">\$\{BLIND_CONFLICTS_NOTE\}/);
  });
});
