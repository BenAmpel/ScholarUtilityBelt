// normalizeVenueName skips its trailing-number regexes unless the name ends in a digit, and checks the trailing
// abbreviation with a Set (optimization pass 1, 2026-12-19). This compares it with the original regex chain on
// every venue name shipped in src/data plus Scholar-style decorations of them.
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import zlib from "node:zlib";

const { normalizeVenueName, legacyVenueKey } = await import("../src/common/quality.js");
const { foldLatin } = await import("../src/common/conference-match.js");

const LEADING_WORD_ORDINAL_ANNUAL = /^(?:first|second|third|fourth|fifth|sixth|seventh|eighth|ninth|tenth|eleventh|twelfth|thirteenth|fourteenth|fifteenth|sixteenth|seventeenth|eighteenth|nineteenth|twentieth|thirtieth|fortieth|fiftieth|sixtieth|seventieth|eightieth|ninetieth|(?:twenty|thirty|forty|fifty|sixty|seventy|eighty|ninety) (?:first|second|third|fourth|fifth|sixth|seventh|eighth|ninth))\s+annual\s+/;
// The original implementation, kept verbatim as the reference.
function reference(s) {
  let t = String(s || "").toLowerCase().replace(/&/g, " and ").replace(/[^a-z0-9]+/g, " ").replace(/\s+/g, " ").trim();
  t = t.replace(/^proceedings of the\s+/, "").replace(/^proceedings of\s+/, "").trim();
  t = t.replace(/^the\s+/, "").trim();
  t = t.replace(/^\d+(st|nd|rd|th)\s+/, "").trim();
  t = t.replace(LEADING_WORD_ORDINAL_ANNUAL, "").trim();
  t = t.replace(/^(19|20)\d{2}\s+/, "").trim();
  t = t.replace(/\s+e\d{4,}(?=(?:\s+\d+)*$)/, "").trim();
  t = t.replace(/\s+\d+\s*-\s*\d+$/, "").trim();
  while (/^\S.*\s+\d+\s+\d+$/.test(t)) t = t.replace(/\s+\d+\s+\d+$/, "").trim();
  t = t.replace(/\s+\d+$/, "").trim();
  t = t.replace(/\s+(?:tois|isr|isj|jmis|misq|ejis|jais|jsis|dss|kais|tkdd|tocs|tods|tis)$/i, "").trim();
  return t;
}

function corpus() {
  const dir = new URL("../src/data/", import.meta.url);
  const read = (n) => { const b = fs.readFileSync(new URL(n, dir)); return (n.endsWith(".gz") ? zlib.gunzipSync(b) : b).toString("utf8"); };
  const names = [];
  for (const n of ["abdc2025.csv", "abs2024.csv", "ccf_ranks.csv", "core_icore2026.csv", "fnege2025.csv", "vhb2024.csv", "ft50.txt", "utd24.txt", "era2023.txt.gz", "predatory_venues.txt"]) {
    for (const line of read(n).split(/\r?\n/)) if (line.trim()) names.push(line.split(",")[0]);
  }
  names.push(...Object.keys(JSON.parse(read("scimago_2024_quartiles.json.gz"))).slice(0, 20000));
  const pre = ["", "Proceedings of the ", "The ", "30th ", "2019 ", "Fortieth Annual ", "proceedings of "];
  const post = ["", " 41 (1), 236-265", " 7 (9), 9128 - 9143", ", e12345", ", 1-10", " (TOIS)", " misq", " 59 516 525", " 12", " 2024", " e123", " &  co"];
  const out = names.slice();
  names.forEach((n, i) => out.push(pre[i % pre.length] + n + post[(i * 7) % post.length]));
  out.push("", " ", "&", "123", "the", "1st", "x 1 2 3 4", "a tois", "tois", "ÉCOLE Économie 3", "x e12345 7 8", "x\u00a0tois");
  // Full-width letters, ligatures and decomposed accents.
  out.push("ＡＢＣ journal", "\uFB01nance research", "Revue d'e\u0301conomie", "Ⅳ Conference ① 2", "Ｊｏｕｒｎａｌ 4８");
  return out;
}

describe("normalizeVenueName fast path", () => {
  it("matches the original regex chain on every shipped venue name and its decorated forms", () => {
    const all = corpus();
    assert.ok(all.length > 50000, `corpus ${all.length}`);
    // Names with Hangul, Han or Kana have their own rule (tests/venue-normalize-cjk.test.mjs); all others are unchanged.
    const other = all.filter((s) => !/[\p{Script=Hangul}\p{Script=Han}\p{Script=Hiragana}\p{Script=Katakana}]/u.test(s));
    assert.ok(all.length - other.length < 100, `CJK names in the corpus: ${all.length - other.length}`);
    // So do names with a letter of another alphabet ("Science Huβ").
    const foreign = (s) => /[^\P{L}\p{Script=Latin}\p{Script=Common}]/u.test(s);
    assert.ok(other.filter(foreign).length < 100, `other alphabets: ${other.filter(foreign).length}`);
    let diff = 0;
    // Accented letters are folded first ("Économie" was " conomie"); legacyVenueKey still gives the key without that.
    for (const s of other) {
      if (foreign(s)) continue;
      const want = reference(foldLatin(s));
      if (normalizeVenueName(s) !== want) { if (diff++ < 3) assert.equal(normalizeVenueName(s), want, JSON.stringify(s)); }
      const old = reference(s);
      assert.equal(legacyVenueKey(s), old === want ? "" : old, JSON.stringify(s));
    }
    assert.equal(diff, 0);
  });
});
