// The 1.6 results row: rules the e2e run cannot see at a glance (motion timings, reduced motion, focus rings, wording).
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const css = fs.readFileSync(new URL("../src/content/content.css", import.meta.url), "utf8");
const js = fs.readFileSync(new URL("../src/content/content.js", import.meta.url), "utf8");
const block = css.slice(css.indexOf("Results row and toolbar (1.6)"));

describe("results row (1.6)", () => {
  it("has its own CSS block", () => {
    assert.ok(block.length > 1000);
  });

  it("keeps every transition and animation between 120 and 160 ms", () => {
    const times = [...block.matchAll(/(?:transition|animation)[^;]*?(\d+)ms/g)].map((m) => Number(m[1]));
    assert.ok(times.length > 0);
    for (const t of times) assert.ok(t >= 120 && t <= 160, `${t} ms`);
  });

  it("turns motion off under prefers-reduced-motion for the popovers, menus and buttons", () => {
    const reduced = block.slice(block.lastIndexOf("@media (prefers-reduced-motion: reduce)"));
    for (const sel of [".su-rankings-popover", ".su-tools-menu", ".su-badge-more", ".su-search-action-grid .su-btn"]) {
      assert.ok(reduced.includes(sel), sel);
    }
    assert.match(reduced, /animation: none/);
    assert.match(reduced, /transition: none/);
  });

  it("gives every new control a visible focus ring", () => {
    for (const sel of ["button.su-badge-more:focus-visible", "button.su-venue-lookup-btn:focus-visible", ".su-row-links a:focus-visible", ".su-tools-toggle:focus-visible", "button.su-tools-item:focus-visible"]) {
      assert.ok(block.includes(sel), sel);
    }
  });

  it("no longer writes the Emerging score as a signed percent", () => {
    assert.doesNotMatch(js, /`Emerging \$\{/);
    assert.doesNotMatch(js, /"Emerging ~"/);
    assert.match(js, /badgePrefsMod\.emergingText\(input\)/);
  });

  it("says Copied in place and through a polite live region", () => {
    assert.match(js, /btn\.textContent = "Copied";\n\s*announce\("BibTeX copied/);
    assert.match(js, /region\.setAttribute\("aria-live", "polite"\)/);
  });

  it("caps a row at two ranking badges through badge-prefs.js, and keeps the profile page as it was", () => {
    assert.match(js, /if \(!isAuthorProfile\) \(\{ primary: primaryBadges, rest: restBadges \} = splitRowBadges\(valid, state\)\)/);
    assert.match(js, /out\.primary\.concat\(out\.status \|\| \[\]\)/);
  });
});
