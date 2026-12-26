import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import { buildTssciIndex, tssciBadgeForVenue, tssciEnabled } from "../src/common/tssci.js";
import { normalizeVenueName } from "../src/common/quality.js";
import { badgeTooltip, badgeStrength } from "../src/common/badge-prefs.js";

const data = (name) => readFileSync(new URL(`../src/data/${name}`, import.meta.url));
const shipped = gunzipSync(data("tssci2025.txt.gz")).toString("utf8");
const shippedIndex = buildTssciIndex(shipped);
const text = (venue, index = shippedIndex) => tssciBadgeForVenue(venue, index)?.text ?? null;

describe("TSSCI index", () => {
  const index = buildTssciIndex(["S1\t臺灣測試學刊\tTaiwan Journal of Testing", "H2\t共用名稱", "S1\t共用名稱", "B2\t兩者學刊", "S3\t無效學刊", "X1\t無效"].join("\n"));

  it("matches the Chinese and the English name, with index and tier", () => {
    assert.equal(text("臺灣測試學刊", index), "TSSCI Tier 1");
    assert.equal(text("Taiwan Journal of Testing", index), "TSSCI Tier 1");
    assert.equal(text("臺灣測試學刊 12 (3), 1-40", index), "TSSCI Tier 1");
    assert.equal(text("兩者學刊", index), "THCI/TSSCI Tier 2");
  });
  it("reads 台 and 臺 as one character", () => {
    assert.equal(text("台灣測試學刊", index), "TSSCI Tier 1");
  });
  it("leaves out a name with two codes, and unknown codes", () => {
    for (const name of ["共用名稱", "無效學刊", "無效"]) assert.equal(text(name, index), null, name);
  });
  it("gives a cut-short or partial name no badge", () => {
    for (const name of ["臺灣測試學刊…", "Taiwan Journal of...", "測試學刊", "Taiwan Journal of Testing and Practice", ""]) assert.equal(text(name, index), null, name);
    assert.equal(tssciBadgeForVenue("臺灣測試學刊", null), null);
  });
  it("names the index and the tier in the tooltip", () => {
    const badge = tssciBadgeForVenue("臺灣測試學刊", index);
    assert.match(badgeTooltip(badge), /TSSCI, Tier 1/);
    assert.ok(badgeStrength(badge) > badgeStrength(tssciBadgeForVenue("兩者學刊", index)));
  });
});

describe("TSSCI default", () => {
  const unset = { qualityBadgeKinds: { abs: true } };
  it("is off outside Taiwan, Hong Kong and mainland China included", () => {
    for (const uiLang of ["en-US", "zh", "zh-CN", "zh-HK", "zh-Hant-HK", "ko"]) assert.equal(tssciEnabled(unset, { uiLang, host: "scholar.google.com" }), false, uiLang);
    assert.equal(tssciEnabled(unset, {}), false);
    assert.equal(tssciEnabled(unset, { host: "scholar.google.com.hk", hl: "zh-CN" }), false);
  });
  it("is on for a Taiwanese browser, Scholar domain or hl", () => {
    for (const env of [{ uiLang: "zh-TW" }, { uiLang: "zh_TW" }, { uiLang: "zh-Hant-TW" }, { uiLang: "en", host: "scholar.google.com.tw" }, { uiLang: "en", hl: "zh-TW" }]) assert.equal(tssciEnabled(unset, env), true, JSON.stringify(env));
  });
  it("follows the reader's own choice either way", () => {
    assert.equal(tssciEnabled({ qualityBadgeKinds: { tssci: false } }, { uiLang: "zh-TW" }), false);
    assert.equal(tssciEnabled({ qualityBadgeKinds: { tssci: true } }, { uiLang: "en-US" }), true);
  });
});

// On SCImago, ABDC or ABS as well, and the same journal there: checked by ISSN in Wikidata on 26 December 2026.
const REVIEWED = [
  "asia pacific management review", "bulletin of educational psychology", "bulletin of educational research",
  "compilation and translation review", "contemporary educational research quarterly", "english teaching and learning",
  "ex position", "journal of educational media and library sciences", "journal of industrial and production engineering",
  "journal of nursing research", "journal of research in education sciences", "maritime business review",
  "mass communication research",
];

describe("the shipped TSSCI file", () => {
  it("badges well-known Taiwanese journals", () => {
    assert.equal(text("臺大管理論叢"), "TSSCI Tier 1");
    assert.equal(text("NTU Management Review"), "TSSCI Tier 1");
    assert.equal(text("Concentric: Studies in Linguistics"), "THCI Tier 1");
    assert.equal(text("歐美研究"), "THCI/TSSCI Tier 1");
    assert.equal(text("人力資源管理學報"), "TSSCI Tier 1"); // its title until it became 永續人力資源管理學報
  });
  it("gives no badge to names that journals elsewhere use", () => {
    for (const name of ["經濟研究", "经济研究", "地理學報", "管理學報", "管理評論", "法制史研究", "Management Review", "Educational Review", "Journal of Special Education", "Chinese Political Science Review", "Language and Linguistics", "Nature", "Management Science"]) assert.equal(text(name), null, name);
  });
  it("shares no English name with an international list except the reviewed ones", () => {
    const listed = new Set(Object.keys(JSON.parse(gunzipSync(data("scimago_2024_quartiles.json.gz"))).index));
    for (const file of ["abdc2025.csv", "abs2024.csv"]) {
      for (const line of data(file).toString("utf8").split(/\r?\n/).slice(1)) {
        for (const name of line.slice(0, line.lastIndexOf(",")).replace(/^"|"$/g, "").split("|")) listed.add(normalizeVenueName(name));
      }
    }
    const own = /taiwan|taipei|taida|ntu|academia|concentric|tamkang|wenshan|sun yat sen/;
    const shared = [...shippedIndex.keys()].filter((k) => /^[a-z0-9 ]+$/.test(k) && listed.has(k) && !own.test(k)).sort();
    assert.deepEqual(shared, REVIEWED);
  });
});
