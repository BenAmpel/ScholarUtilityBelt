import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { isPaperRetracted, crossrefSaysRetracted } from "../src/library/retraction-label.js";

const read = (p) => readFileSync(new URL(`../${p}`, import.meta.url), "utf8");
const paper = { key: "k", doi: "10.1000/abc" };

describe("retraction label", () => {
  it("is shown when a cached Crossref answer lists a retraction or withdrawal", () => {
    const cache = { "10.1000/abc": { status: "ok", at: 1, notices: [{ kind: "retracted" }] } };
    assert.equal(isPaperRetracted(paper, cache, null), true);
    assert.equal(crossrefSaysRetracted({ status: "ok", notices: [{ kind: "withdrawn" }] }), true);
  });
  it("is not shown for a correction or for an error entry", () => {
    assert.equal(isPaperRetracted(paper, { "10.1000/abc": { status: "ok", notices: [{ kind: "corrected" }] } }, null), false);
    assert.equal(isPaperRetracted(paper, { "10.1000/abc": { status: "error", notices: [{ kind: "retracted" }] } }, null), false);
  });
  it("uses the bundled list when Crossref was not asked, and defers to Crossref when it was", () => {
    const hit = () => true;
    assert.equal(isPaperRetracted(paper, {}, hit), true);
    assert.equal(isPaperRetracted(paper, { "10.1000/abc": { status: "ok", notices: [] } }, hit), false);
  });
  it("needs a DOI", () => {
    assert.equal(isPaperRetracted({ key: "x" }, {}, () => true), false);
  });
});

describe("page layout", () => {
  it("library cards keep three actions visible and the rest in a More menu", () => {
    const html = read("src/library/library.html");
    const tpl = html.slice(html.indexOf('<template id="itemTpl">'));
    const actions = tpl.slice(tpl.indexOf('<div class="actions">'), tpl.indexOf('<div class="cite-menu">'));
    const menuAt = actions.indexOf('class="more-menu"');
    const visible = [...actions.slice(0, menuAt).matchAll(/data-act="(\w+)"/g)].map((m) => m[1]);
    assert.deepEqual(visible, ["openPdf", "notes", "cite"]);
    const inMenu = [...actions.slice(menuAt).matchAll(/data-act="(\w+)"/g)].map((m) => m[1]);
    assert.deepEqual(inMenu.sort(), ["collections", "openScholar", "pdfReader", "remove", "similar", "tags"]);
    assert.match(actions, /aria-haspopup="true" aria-expanded="false"/);
  });
  it("the ModernTex banner comes after the main content on Library and Options", () => {
    const lib = read("src/library/library.html");
    assert.ok(lib.indexOf('id="promoCard"') > lib.indexOf("</main>"));
    const opt = read("src/options/options.html");
    assert.ok(opt.indexOf('id="promoCard"') > opt.indexOf('id="askAiCard"'));
  });
  it("Options lists settings before the FAQ, Pro and Support cards", () => {
    const opt = read("src/options/options.html");
    const firstSetting = opt.indexOf('id="su-custom-list-card"');
    for (const id of ['id="faq-card"', 'id="su-pro-card"', 'class="card support-card"']) {
      assert.ok(opt.indexOf(id) > opt.indexOf('data-section="quality"'), id);
      assert.ok(opt.indexOf(id) > firstSetting, id);
    }
  });
});
