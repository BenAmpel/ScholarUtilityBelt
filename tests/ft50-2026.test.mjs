// The FT50 as changed on 29 April 2026.
import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { compileQualityIndex, editionText, qualityBadgesForVenue } from "../src/common/quality.js";

const list = fs.readFileSync(new URL("../src/data/ft50.txt", import.meta.url), "utf8");
const names = list.split(/\r?\n/).filter(Boolean);
const index = compileQualityIndex({ qualityFt50List: list }, {});
const hasFt50 = (venue) => qualityBadgesForVenue(venue, index).some((b) => b.kind === "ft50");

test("the bundled file is the April 2026 list", () => {
  assert.equal(names.length, 50);
  assert.equal(new Set(names).size, 50);
  for (const gone of ["Human Relations", "Journal of Business Ethics", "Organization Studies"]) assert.ok(!names.includes(gone), gone);
  for (const added of ["Academy of Management Annals", "American Sociological Review", "Psychological Science", "Sloan Management Review"]) {
    assert.ok(names.includes(added), added);
  }
  assert.equal(editionText("ft50"), "April 2026");
});

test("the added journals get the badge, longer titles that contain them do not", () => {
  for (const v of ["Psychological Science", "Psychological science 30 (2), 1-9", "American Sociological Review", "Academy of Management Annals"]) {
    assert.equal(hasFt50(v), true, v);
  }
  for (const v of ["Psychological Science in the Public Interest", "Current Directions in Psychological Science",
    "Perspectives on Psychological Science", "Latin American Sociological Review", "Organization Studies", "Human Relations",
    "Journal of Business Ethics"]) {
    assert.equal(hasFt50(v), false, v);
  }
});
