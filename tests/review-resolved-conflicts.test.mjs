import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

// getConflictPapers lives inside the workspace closure, so this reads the source the way other static tests do.
const src = readFileSync(new URL("../src/content/review-workspace.js", import.meta.url), "utf8");

describe("Team tab conflicts", () => {
  it("skips a paper whose conflict was already resolved (overrideStatus)", () => {
    const body = src.match(/function getConflictPapers\(project\) \{[\s\S]*?\n  \}\n/);
    assert.ok(body, "getConflictPapers not found");
    assert.match(body[0], /if \(decision\.overrideStatus\) continue;/);
  });
});
