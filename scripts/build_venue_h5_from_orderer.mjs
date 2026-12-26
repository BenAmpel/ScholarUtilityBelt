#!/usr/bin/env node
/**
 * Build src/data/venue_h5_index.json.gz from Google-Scholar-Orderer data/core-rankings.json.
 * Run after extracting the Orderer zip, e.g.:
 *   node scripts/build_venue_h5_from_orderer.mjs /path/to/Google-Scholar-Orderer-main/data/core-rankings.json
 * Or from repo root with extracted zip in project:
 *   node scripts/build_venue_h5_from_orderer.mjs "Google-Scholar-Orderer-main/data/core-rankings.json"
 *
 * Keys come from the extension's own normalizeVenueName(), so they match at runtime.
 */

import fs from "node:fs";
import path from "node:path";
import zlib from "node:zlib";
import "../tests/register-loader.mjs";

const { normalizeVenueName } = await import("../src/common/quality.js");

const inputPath = process.argv[2];
if (!inputPath) {
  console.error("Usage: node build_venue_h5_from_orderer.mjs <path-to-core-rankings.json>");
  process.exit(1);
}

const absPath = path.isAbsolute(inputPath) ? inputPath : path.join(process.cwd(), inputPath);
if (!fs.existsSync(absPath)) {
  console.error("File not found:", absPath);
  process.exit(1);
}

const data = JSON.parse(fs.readFileSync(absPath, "utf8"));
const out = {};

function add(entry) {
  const fullName = entry && entry.fullName;
  const h5 = entry && typeof entry.h5 === "number" && entry.h5 > 0 ? entry.h5 : 0;
  if (!fullName || h5 === 0) return;
  const n = normalizeVenueName(fullName);
  if (!n) return;
  if (out[n] == null || entry.h5 > out[n]) out[n] = entry.h5;
}

if (data.conferences) {
  for (const entry of Object.values(data.conferences)) add(entry);
}
if (data.journals) {
  for (const entry of Object.values(data.journals)) add(entry);
}

const root = path.resolve(import.meta.dirname, "..");
const outPath = path.join(root, "src", "data", "venue_h5_index.json.gz");
// Shipped gzipped (src/common/gzip-fetch.js reads it); level 9 and no timestamp, like `gzip -n -9`.
fs.writeFileSync(outPath, zlib.gzipSync(JSON.stringify(out, null, 0), { level: 9 }));
console.log("Wrote", outPath, "with", Object.keys(out).length, "venue h5 entries.");
process.exit(0);
