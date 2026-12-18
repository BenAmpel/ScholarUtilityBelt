import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

// The related-works list builds HTML from OpenAlex fields; the year must go in as a number, never as raw text.
const src = readFileSync(new URL("../src/content/content.js", import.meta.url), "utf8");

describe("related works list", () => {
  it("does not interpolate publication_year into HTML unconverted", () => {
    assert.doesNotMatch(src, /su-related-meta">\$\{w\.publication_year \|\| ""\}/);
    assert.match(src, /su-related-meta">\$\{Number\.isFinite\(Number\(w\.publication_year\)\)/);
  });
});
