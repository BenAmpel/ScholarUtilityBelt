import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";

const root = new URL("..", import.meta.url);
const bundled = JSON.parse(gunzipSync(readFileSync(new URL("src/data/scimago_2024_quartiles.json.gz", root))).toString("utf8"));
const buildScript = readFileSync(new URL("scripts/build_scimago_quartiles.py", root), "utf8");

// Issue 142: a user expected Q2 for Services Marketing Quarterly. The bundled value is SCImago's "SJR Best Quartile"
// column from the 2024 export (scimagojr 2024.csv). A different quartile elsewhere is another edition or a single
// subject category, not a different rule here.
describe("bundled SJR 2024 quartiles", () => {
  it("pins Services Marketing Quarterly to the 2024 source value", () => {
    assert.equal(bundled.meta.year, 2024);
    assert.equal(bundled.index["services marketing quarterly"], "Q3");
  });

  it("is built from SCImago's best-quartile column, keeping the best when titles collide", () => {
    assert.match(buildScript, /"SJR Best Quartile"/);
    assert.match(buildScript, /idx\[k\] = best_quartile\(idx\.get\(k, ""\), q\)/);
    assert.match(buildScript, /int\(qa\[1\]\) <= int\(qb\[1\]\)/);
  });

  it("holds only Q1 to Q4 values", () => {
    for (const q of Object.values(bundled.index)) assert.match(q, /^Q[1-4]$/);
  });
});
