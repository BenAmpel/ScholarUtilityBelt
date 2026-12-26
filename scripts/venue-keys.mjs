#!/usr/bin/env node
// The extension's own venue key for each line on stdin (one JSON string per line), one JSON string per line on stdout.
// scripts/venue_keys.py keeps this open, so that the lists built in Python hold exactly the keys the page looks up.
import path from "node:path";
import readline from "node:readline";
import { fileURLToPath, pathToFileURL } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
await import(pathToFileURL(path.join(here, "../tests/register-loader.mjs")).href);
const { normalizeVenueName } = await import(pathToFileURL(path.join(here, "../src/common/quality.js")).href);
for await (const line of readline.createInterface({ input: process.stdin })) {
  process.stdout.write(`${JSON.stringify(normalizeVenueName(JSON.parse(line)))}\n`);
}
