import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("..", import.meta.url));
const read = (p) => readFileSync(root + p, "utf8");
const { COPY } = await import("../src/content/coverage-check.js");
const { DEFAULT_SETTINGS } = await import("../src/common/storage.js");
const { PRO_FEATURES } = await import("../src/common/entitlement.js");

const strings = (o) => Object.values(o).flatMap((v) => (typeof v === "string" ? [v] : typeof v === "function" ? [v({ query: "q", page: 1, rank: 1 }), v("x"), v(2)].filter((x) => typeof x === "string") : []));

describe("coverage check wiring", () => {
  it("is on by default, free, and listed in the build and the manifest", () => {
    assert.equal(DEFAULT_SETTINGS.coverageCheck, true);
    assert.ok(!Object.keys(PRO_FEATURES).some((k) => /coverage/i.test(k)));
    assert.match(read("build.js"), /src\/content\/coverage-check\.js/);
    assert.match(read("manifest.template.json"), /dist\/content\/coverage-check\.js/);
    assert.match(read("manifest.json"), /dist\/content\/coverage-check\.js/);
  });
  it("is switched by the coverageCheck setting in content.js and Options", () => {
    assert.match(read("src/content/content.js"), /settings\?\.coverageCheck !== false/);
    assert.match(read("src/options/options.html"), /id="coverageCheck"/);
    assert.match(read("src/options/options.js"), /el\("coverageCheck"\)\.checked = s\.coverageCheck !== false/);
    assert.match(read("src/options/options.js"), /coverageCheck: el\("coverageCheck"\)\.checked/);
  });
  it("makes no network request and has no inline styles", () => {
    for (const f of ["src/content/coverage-check.js", "src/common/coverage-check.js"]) {
      const src = read(f);
      assert.doesNotMatch(src, /\bfetch\s*\(|XMLHttpRequest|sendMessage|fetchExternal|sendBeacon/, f);
      assert.doesNotMatch(src, /\.style\b|setAttribute\(\s*["']style|innerHTML|insertAdjacentHTML/, f);
    }
  });
  it("copy has no em dashes or emojis and says what it covers", () => {
    for (const s of strings(COPY)) {
      assert.doesNotMatch(s, /[\u2014\u2013]/, s);
      assert.doesNotMatch(s, /\p{Extended_Pictographic}/u, s);
    }
    assert.match(COPY.intro, /only knows about pages you open/);
    assert.match(COPY.intro, /fetches nothing/);
  });
});
