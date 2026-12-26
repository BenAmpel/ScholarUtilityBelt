#!/usr/bin/env node
// Build-time script: the Norwegian register's CSV export (15 MB, not in the tree) to src/data/norwegian_compact.json.gz.
//   node scripts/build_norwegian_compact.mjs norwegian_register.csv
//   (the export the bundled file was made from: git show 36bbc09^:src/data/norwegian_register.csv)
//
// Output: { "<venue key>": "1" | "2", ..., "#names": { "<full key>": "<key without its subtitle>" } }
//  - both the original and the international title of a Level 1 or 2 row are keys, under today's normalizeVenueName. A key
//    that two rows with different levels share is left out.
//  - "#names" says where a subtitle or a bracket begins, for names in any bundled list. Those lists have mostly lost the
//    punctuation: only the register, with its ISSNs, can tell "Critical Times: Interventions in Global Critical Theory"
//    (the journal Critical Times) from "Applied Physics Research" (not Applied Physics).
import fs from "node:fs";
import path from "node:path";
import zlib from "node:zlib";
import { fileURLToPath } from "node:url";
import "../tests/register-loader.mjs";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const { parseCsv, normalizeVenueName: key } = await import(path.join(ROOT, "src/common/quality.js"));
const input = process.argv[2];
if (!input || !fs.existsSync(input)) {
  console.error("usage: node scripts/build_norwegian_compact.mjs <norwegian_register.csv>");
  process.exit(1);
}
const D = (f) => {
  const p = path.join(ROOT, "src/data", f);
  return fs.existsSync(`${p}.gz`) ? zlib.gunzipSync(fs.readFileSync(`${p}.gz`)).toString("utf8") : fs.readFileSync(p, "utf8");
};

const { headers, rows } = parseCsv(fs.readFileSync(input, "utf8"));
const col = (name) => headers.indexOf(name);
const [cId, cOrig, cIntl, cPrint, cOnline] = ["journal_id", "Original Title", "International Title", "Print ISSN", "Online ISSN"].map(col);
// The newest year that has any level.
const cLevel = headers.findIndex((h, i) => /^Level \d{4}$/.test(h) && rows.some((r) => r[i] === "1" || r[i] === "2"));
if ([cId, cOrig, cIntl, cPrint, cOnline, cLevel].some((c) => c < 0)) throw new Error("Unexpected columns in the register export.");

// key -> ids of the rows that have it as a title. One journal can have two rows; a shared ISSN makes them one.
const owner = new Map();
const rowId = (r) => r[cPrint] || r[cOnline] || r[cId];
const titlesOf = (r) => [...new Set([r[cOrig], r[cIntl]].filter(Boolean))];
const levels = new Map();
for (const r of rows) {
  for (const t of titlesOf(r)) {
    const k = key(t);
    if (!k) continue;
    if (!owner.has(k)) owner.set(k, new Set());
    owner.get(k).add(rowId(r));
    const lv = r[cLevel];
    if (lv !== "1" && lv !== "2") continue;
    if (!levels.has(k)) levels.set(k, new Set());
    levels.get(k).add(lv);
  }
}
const out = {};
let conflicts = 0;
for (const k of [...levels.keys()].sort()) {
  if (levels.get(k).size === 1) [out[k]] = levels.get(k);
  else conflicts++;
}

// Names the bundled lists hold; a subtitle elsewhere is of no use.
const listed = new Set(Object.keys(out));
for (const k of Object.keys(JSON.parse(D("scimago_2024_quartiles.json")).index)) listed.add(k);
for (const k of Object.keys(JSON.parse(D("venue_h5_index.json")))) listed.add(k);
const era = D("era2023.txt").split(/\r?\n/).map((l) => l.trim()).filter((l) => l && !l.startsWith("#"));
for (const n of era) listed.add(key(n));
for (const l of D("journal_impact_2024.csv").split(/\r?\n/)) listed.add(key(l.slice(0, l.lastIndexOf(",")).replace(/^"|"$/g, "")));

// What follows is a part, series or offshoot with ratings of its own, not a subtitle.
const SEPARATE = /^\W*(?:(?:part|section|sect|series|ser|volume|vol|letters?|supplements?|insights|workshops?|companion|reports?|reviews?|communications|conference|proceedings|[ivx]+)\b|[a-z0-9]\b(?!\s+[a-z]))/i;
const cut = (title) => {
  const m = title.match(/^(.{4,}?)\s*(?::|\(|\[|=|;|\/|\s[-–—]\s)\s*(\S.*)$/);
  return m && !SEPARATE.test(m[2]) ? m[1] : "";
};
const heads = new Map(); // head -> Map(full -> owner id)
const note = (title, id) => {
  const head = key(cut(title));
  const full = key(title);
  if (!head || head === full || !full.startsWith(`${head} `)) return;
  if (!head.includes(" ") && head.length < 5) return;
  if (!heads.has(head)) heads.set(head, new Map());
  heads.get(head).set(full, id);
};
for (const r of rows) for (const t of titlesOf(r)) note(t, rowId(r));
// The ERA list has no ISSNs; only its colons are trusted.
for (const t of era) if (/^[^([=;]{4,}?:\s*\S/.test(t)) note(t, null);
const names = {};
for (const [head, fulls] of heads) {
  const ids = new Set([...fulls.values()].filter(Boolean));
  // Two journals with this head, or a journal that is called just this.
  if (ids.size > 1) continue;
  const own = owner.get(head);
  if (ids.size) {
    if (own && [...own].some((id) => !ids.has(id))) continue;
  } else {
    // ERA alone ("MIS Quarterly: Management Information Systems"): one such name, one journal called by its head, and no
    // journal of the register called by the whole name.
    const [full] = fulls.keys();
    if (fulls.size > 1 || (own && own.size > 1) || (own && owner.has(full))) continue;
  }
  for (const full of fulls.keys()) if (listed.has(full)) names[full] = head;
}
for (const line of fs.readFileSync(path.join(ROOT, "scripts/venue-name-pairs.txt"), "utf8").split("\n")) {
  const [head, tail] = line.startsWith("#") ? [] : line.split(" | ");
  if (tail) names[`${head} ${tail}`] ??= head;
}
out["#names"] = names;
const file = path.join(ROOT, "src/data/norwegian_compact.json.gz");
fs.writeFileSync(file, zlib.gzipSync(JSON.stringify(out), { level: 9 }));
console.log(`${headers[cLevel]}: ${Object.keys(out).length - 1} names, ${conflicts} left out (two levels), ${Object.keys(names).length} subtitles; ${fs.statSync(file).size} bytes`);
