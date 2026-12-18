import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { splitTextByRegexes } from "../src/content/dom-cache.js";

// Same construction as content.js: escaped keyword in a capture group, global and case-insensitive.
const kw = (k) => new RegExp(`(${k.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")})`, "gi");

describe("keyword highlight segments (text only)", () => {
  it("marks matches case-insensitively and keeps the text around them", () => {
    const segs = splitTextByRegexes("Deep learning and AI for ai", [kw("AI")]);
    assert.deepEqual(segs.filter((s) => s.hit).map((s) => s.text), ["AI", "ai"]);
    assert.equal(segs.map((s) => s.text).join(""), "Deep learning and AI for ai");
  });
  it("never sees markup: an href is not text, so a keyword in it cannot be matched or broken", () => {
    // The old code ran the regex over serialized HTML, where "AI" also matched inside href="/AI-survey".
    const html = '<a href="/AI-survey">Survey</a>';
    const textOnly = "Survey";
    assert.deepEqual(splitTextByRegexes(textOnly, [kw("AI")]), [{ text: "Survey", hit: false }]);
    assert.ok(html.replace(kw("AI"), "<span>$1</span>").includes('href="/<span>'), "old behaviour corrupted the attribute");
  });
  it("merges overlapping keywords into one segment", () => {
    const segs = splitTextByRegexes("machine learning", [kw("machine lea"), kw("learning")]);
    assert.deepEqual(segs, [{ text: "machine learning", hit: true }]);
  });
  it("handles empty text, no regexes and zero-length patterns", () => {
    assert.deepEqual(splitTextByRegexes("", [kw("a")]), []);
    assert.deepEqual(splitTextByRegexes("abc", []), [{ text: "abc", hit: false }]);
    assert.deepEqual(splitTextByRegexes("abc", [/(x*)/g]), [{ text: "abc", hit: false }]);
  });
  it("does not carry lastIndex between calls", () => {
    const re = kw("ai");
    splitTextByRegexes("ai", [re]);
    assert.equal(splitTextByRegexes("ai", [re])[0].hit, true);
  });
});
