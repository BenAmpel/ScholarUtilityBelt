import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { QUERY_MEMORY_KEY } from "../src/common/query-memory.js";

test("Clear opened history also clears the query memory behind New markers", () => {
  const src = readFileSync(new URL("../src/options/options.js", import.meta.url), "utf8");
  const m = src.match(/removeStorageKeys\(([^)]*)\)/g) || [];
  const call = m.find((c) => c.includes('"seenPapers"'));
  assert.ok(call, "clear handler removes seenPapers");
  assert.ok(call.includes(`"${QUERY_MEMORY_KEY}"`), `same call removes ${QUERY_MEMORY_KEY}`);
});
