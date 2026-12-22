// The impact factor and quartile badges name the year of their list, and the store text names the same year.
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { LIST_EDITIONS, listWithEdition } from "../src/common/quality.js";

describe("data year of the impact factor and quartile lists", () => {
  it("is part of the list name the badges show", () => {
    assert.equal(listWithEdition("if"), `Journal Impact Factor ${LIST_EDITIONS.if.edition}`);
    assert.equal(listWithEdition("quartile"), `SCImago Journal Rank ${LIST_EDITIONS.quartile.edition}`);
  });
  it("matches the bundled files and the store description", () => {
    const { if: impact, quartile } = LIST_EDITIONS;
    assert.ok(fs.existsSync(new URL(`../src/data/journal_impact_${impact.edition}.csv.gz`, import.meta.url)));
    assert.ok(fs.existsSync(new URL(`../src/data/scimago_${quartile.edition}_quartiles.json.gz`, import.meta.url)));
    const listing = fs.readFileSync(new URL("../store-assets/STORE_LISTING.md", import.meta.url), "utf8");
    assert.equal(impact.edition, quartile.edition, "the store sentence gives one year for both lists");
    assert.ok(listing.includes(`This version carries the ${impact.edition} editions`));
  });
});
