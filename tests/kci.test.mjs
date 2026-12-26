import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import { buildKciIndex, kciBadgeForVenue, kciEnabled } from "../src/common/kci.js";
import { normalizeVenueName } from "../src/common/quality.js";
import { badgeTooltip, badgeStrength } from "../src/common/badge-prefs.js";

const data = (name) => readFileSync(new URL(`../src/data/${name}`, import.meta.url));
const shipped = gunzipSync(data("kci2025.txt.gz")).toString("utf8");
const shippedIndex = buildKciIndex(shipped);
const text = (venue, index = shippedIndex) => kciBadgeForVenue(venue, index)?.text ?? null;

describe("KCI index", () => {
  const index = buildKciIndex([
    "E\t경영학연구\tKorean Management Review",
    "L\t사회와역사(구 한국사회사학회논문집)\t",
    "C\t새싹연구\t",
    "L\t교육연구\t",
    "C\t교육연구\t",
    "E\t교육연구\t",
    "L\t\tJournal of Testing (Some Society)",
    "X\t무효\t",
  ].join("\n"));

  it("matches the Korean and the foreign name, with the status in the text", () => {
    assert.equal(text("경영학연구", index), "KCI Excellent");
    assert.equal(text("Korean Management Review", index), "KCI Excellent");
    assert.equal(text("경영학연구 48 (3), 635-660", index), "KCI Excellent");
    assert.equal(text("새싹연구", index), "KCI Candidate");
  });
  it("accepts a Korean name without its closing parenthesis, but not an English one", () => {
    assert.equal(text("사회와역사", index), "KCI");
    assert.equal(text("Journal of Testing", index), null);
  });
  it("leaves out a name shared with two statuses, and unknown status codes", () => {
    assert.equal(text("교육연구", index), null);
    assert.equal(text("무효", index), null);
  });
  it("gives a cut-short or partial name no badge", () => {
    assert.equal(text("경영학연구…", index), null);
    assert.equal(text("Korean Management...", index), null);
    assert.equal(text("경영학", index), null);
    assert.equal(text("Korean Management Review and Practice", index), null);
    assert.equal(kciBadgeForVenue("경영학연구", null), null);
  });
  it("says it is an index status and counts as a modest badge", () => {
    const badge = kciBadgeForVenue("경영학연구", index);
    assert.match(badgeTooltip(badge), /Excellent\. An index status, not a rank/);
    assert.equal(badgeStrength(badge), 0.3);
  });
});

describe("KCI default", () => {
  const unset = { qualityBadgeKinds: { abs: true } };
  it("is off unless the reader is Korean", () => {
    assert.equal(kciEnabled(unset, { uiLang: "en-US", host: "scholar.google.com", hl: "en" }), false);
    assert.equal(kciEnabled(unset, {}), false);
    assert.equal(kciEnabled(unset, { uiLang: "kok" }), false); // Konkani
  });
  it("is on for a Korean browser, Scholar domain or hl", () => {
    assert.equal(kciEnabled(unset, { uiLang: "ko" }), true);
    assert.equal(kciEnabled(unset, { uiLang: "ko-KR" }), true);
    assert.equal(kciEnabled(unset, { uiLang: "en", host: "scholar.google.co.kr" }), true);
    assert.equal(kciEnabled(unset, { uiLang: "en", hl: "ko" }), true);
  });
  it("follows the reader's own choice either way", () => {
    assert.equal(kciEnabled({ qualityBadgeKinds: { kci: false } }, { uiLang: "ko" }), false);
    assert.equal(kciEnabled({ qualityBadgeKinds: { kci: true } }, { uiLang: "en-US" }), true);
  });
});

describe("the shipped KCI file", () => {
  it("holds the expected rows and keys", () => {
    assert.equal(shipped.trim().split("\n").length, 2804);
    assert.equal(shippedIndex.size, 4729);
  });
  it("badges well-known Korean journals", () => {
    assert.equal(text("경영학연구"), "KCI Excellent");
    assert.equal(text("Korean Management Review"), "KCI Excellent");
    assert.equal(text("마케팅연구"), "KCI");
    assert.equal(text("Management Science"), null);
    assert.equal(text("Nature"), null);
    assert.equal(text("Public Law"), null);
  });
  it("has no English name that is on a bundled international list unless it says Korea or its ISSN was confirmed", () => {
    const listed = Object.keys(JSON.parse(gunzipSync(data("scimago_2024_quartiles.json.gz"))).index);
    for (const file of ["abdc2025.csv", "abs2024.csv"]) {
      for (const line of data(file).toString("utf8").split(/\r?\n/).slice(1)) {
        const name = line.slice(0, line.lastIndexOf(",")).replace(/^"|"$/g, "");
        listed.push(...name.split("|").map(normalizeVenueName));
      }
    }
    const shared = listed.filter((k) => /^[a-z0-9 ]+$/.test(k) && !/korea|hanguk/.test(k) && shippedIndex.has(k));
    const confirmed = new Set(readFileSync(new URL("../scripts/kci-issn-confirmed.txt", import.meta.url), "utf8").split("\n").filter((l) => l && !l.startsWith("#")).map(normalizeVenueName));
    assert.deepEqual(shared.filter((k) => !confirmed.has(k)), []);
    for (const name of ["Asia Pacific Journal of Information Systems", "Gut and Liver", "ETRI Journal"]) assert.ok(shippedIndex.has(normalizeVenueName(name)), name);
    assert.ok(![...shippedIndex.keys()].some((k) => /\p{Script=Han}/u.test(k) && !/\p{Script=Hangul}|韓國/u.test(k)), "a name in Han characters only");
    // Names that journals outside Korea use too: KCI's "Journal of Moral Education" is not Taylor & Francis's.
    for (const name of ["Journal of Moral Education", "Journal of Information Systems", "Journal of Curriculum Studies", "Journal of Contemporary European Studies", "Journal of Business Research"]) assert.ok(!shippedIndex.has(normalizeVenueName(name)), name);
  });
});
