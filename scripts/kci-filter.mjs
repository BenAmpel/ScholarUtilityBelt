// Second step of scripts/build_kci.py, which runs it. Reads [[code, korean, foreign], ...] as JSON on stdin and
// writes {rows, counts} to stdout. It blanks English names that would put a KCI badge on another country's journal,
// using the extension's own name normaliser:
//  - the name is on the bundled SCImago, ABDC, ABS or impact factor list and does not say Korea, or
//  - it does not say Korea and has fewer than two words that name a subject ("Journal of Education").
// Names in Han characters without any Hangul are blanked for the same reason.
// None of the bundled lists carries an ISSN, so a shared name is kept only when scripts/kci-issn-confirmed.txt has it.
import fs from "node:fs";
import { gunzipSync } from "node:zlib";
import { hasCjk, normalizeVenueName } from "../src/common/quality.js";

const read = (name) => {
  const body = fs.readFileSync(new URL(`../src/data/${name}`, import.meta.url));
  return (name.endsWith(".gz") ? gunzipSync(body) : body).toString("utf8");
};
const international = new Set();
const addName = (name) => {
  for (const syn of String(name).replace(/^"|"$/g, "").split("|")) {
    for (const part of [syn, syn.split(":")[0]]) {
      const key = normalizeVenueName(part);
      if (key) international.add(key);
    }
  }
};
for (const key of Object.keys(JSON.parse(read("scimago_2024_quartiles.json.gz")).index)) international.add(key);
for (const file of ["abdc2025.csv", "abs2024.csv", "journal_impact_2024.csv.gz"]) {
  for (const line of read(file).split(/\r?\n/).slice(1)) {
    const comma = line.lastIndexOf(",");
    if (comma > 0) addName(line.slice(0, comma).trim());
  }
}

const confirmed = new Set(fs.readFileSync(new URL("kci-issn-confirmed.txt", import.meta.url), "utf8").split("\n")
  .filter((l) => l && !l.startsWith("#")).map((l) => normalizeVenueName(l)));

const FILLER = new Set(("journal journals review reviews studies study research of the and for on in a an to " +
  "international quarterly annual annals bulletin proceedings society association theory practice new science " +
  "sciences academic papers").split(" "));
const counts = { rows: 0, englishNames: 0, onInternationalList: 0, keptAsKorean: 0, droppedShared: 0, droppedGeneric: 0, issnConfirmed: 0 };
const seen = new Set();
const hanOnly = new Set();

/** True when the name may be used: Hangul names are Korean, Latin and Han ones can be another country's. */
function usable(name) {
  const key = normalizeVenueName(name);
  if (!key) return false;
  if (hasCjk(key)) {
    // "韓國" is Korea. Other names in Han characters alone can be a Taiwanese, Chinese or Japanese journal too: 歷史學報 is one in Seoul and one in Taipei.
    const hangul = /\p{Script=Hangul}|韓國/u.test(key);
    if (!hangul) hanOnly.add(key);
    return hangul;
  }
  const korean = /korea|hanguk/.test(key);
  const byIssn = confirmed.has(key);
  const shared = international.has(key);
  const generic = !korean && key.split(" ").filter((w) => !FILLER.has(w)).length < 2;
  // Counted once per distinct English name.
  if (!seen.has(key)) {
    seen.add(key);
    counts.englishNames += 1;
    if (shared) counts.onInternationalList += 1;
    if (shared && korean) counts.keptAsKorean += 1;
    if (byIssn && !korean) counts.issnConfirmed += 1;
    else if (shared && !korean) counts.droppedShared += 1;
    else if (generic) counts.droppedGeneric += 1;
  }
  return korean || byIssn || (!shared && !generic);
}

const rows = [];
for (const [code, korean, foreign] of JSON.parse(fs.readFileSync(0, "utf8"))) {
  // "禪學(선학)": the reading in Hangul is the Korean journal's; the characters in front can be another country's.
  const reading = String(korean || "").match(/^([^(（]+?)\s*[(（]([^()（）]*\p{Script=Hangul}[^()（）]*)[)）]\s*$/u);
  let ko = reading && !usable(reading[1]) ? reading[2] : korean;
  if (ko && !usable(ko)) {
    // "마케팅논집(Journal of Marketing Studies)" reads as the English name: keep the Korean part.
    const outer = ko.replace(/\s*[(（][^()（）]*[)）]\s*$/, "");
    ko = hasCjk(outer) && hasCjk(normalizeVenueName(outer)) && usable(outer) ? outer : "";
  }
  const en = foreign && usable(foreign) ? foreign : "";
  if (ko || en) rows.push([code, ko, en]);
}
counts.rows = rows.length;
counts.droppedHanOnly = hanOnly.size;
process.stdout.write(JSON.stringify({ rows, counts }));
