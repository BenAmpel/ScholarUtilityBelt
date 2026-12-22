import { describe, it } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL(`../${p}`, import.meta.url), "utf8");

function rule(css, selector) {
  const out = [];
  const re = /([^{}]+)\{([^}]*)\}/g;
  let m;
  while ((m = re.exec(css))) {
    if (m[1].split(",").map((x) => x.trim()).includes(selector)) out.push(m[2]);
  }
  return out.join("\n");
}

describe("keyboard-reachable inputs", () => {
  const cases = [
    ["src/popup/popup.css", ".toggle-input"],
    ["src/popup/popup.css", ".fileLabel input"],
    ["src/options/options.css", ".fileLabel input"],
  ];
  for (const [file, sel] of cases) {
    it(`${file} ${sel} stays focusable (not display:none)`, () => {
      const body = rule(read(file), sel);
      assert.ok(body, "rule exists");
      assert.doesNotMatch(body, /display\s*:\s*none/);
      assert.doesNotMatch(body, /visibility\s*:\s*hidden/);
      assert.match(body, /position\s*:\s*absolute/);
      assert.match(body, /opacity\s*:\s*0/);
    });
  }

  it("popup toggle and file controls show a visible focus ring", () => {
    const css = read("src/popup/popup.css");
    assert.match(css, /\.toggle-input:focus-visible \+ \.toggle-switch\s*\{[^}]*outline/);
    assert.match(css, /\.fileLabel:focus-within/);
  });

  it("options file label shows a visible focus ring", () => {
    assert.match(read("src/options/options.css"), /\.fileLabel:focus-within/);
  });
});
