import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const { rankDiffersText, renderRankDiffers, renderWrongMatchLink, BADGE_SOURCES } = await import("../src/common/quality.js");

class El {
  constructor(tag) { this.tag = tag; this.children = []; this.className = ""; this.textContent = ""; this.attrs = {}; this.listeners = {}; this.hidden = false; this.focused = false; }
  setAttribute(k, v) { this.attrs[k] = v; }
  appendChild(c) { this.children.push(c); return c; }
  addEventListener(t, f) { (this.listeners[t] ||= []).push(f); }
  focus() { this.focused = true; }
  click() {
    const e = { defaultPrevented: false, stopped: false, preventDefault() { this.defaultPrevented = true; }, stopPropagation() { this.stopped = true; } };
    (this.listeners.click || []).forEach((f) => f(e));
    return e;
  }
  all() { return [this, ...this.children.flatMap((c) => c.all())]; }
}
const doc = { createElement: (t) => new El(t) };
const badge = (kind, text = "X") => ({ kind, text, metadata: {} });
const note = (kind) => rankDiffersText(badge(kind)).join(" ");

describe("Rank looks different elsewhere: the text per list", () => {
  it("SJR: a yearly edition, best quartile across categories, and the SJR import", () => {
    const t = note("quartile");
    assert.match(t, /one edition of a yearly list/);
    assert.match(t, /newer or older edition can differ/);
    assert.match(t, /each subject category.*best of those quartiles/);
    assert.match(t, /Import SJR Export in Options/);
    assert.doesNotMatch(t, /JCR|own journal list/);
  });

  it("impact factor: no import of its own, and JCR badges do not change it", () => {
    const t = note("if");
    assert.match(t, /Options cannot load a newer copy of this list/);
    assert.match(t, /follows the bundled edition/);
    assert.match(t, /Your own journal list in Options can add your label beside it/);
    assert.match(t, /JCR CSVs adds separate JCR badges\. It does not change this one/);
    assert.doesNotMatch(t, /SJR|replace the text/);
  });

  it("JCR: the reader's imported file and the JCR import, nothing about a bundled edition", () => {
    const t = note("jcr");
    assert.match(t, /JCR file you imported/);
    assert.match(t, /Import JCR CSVs in Options/);
    assert.doesNotMatch(t, /bundled|ships with|SJR/);
  });

  it("lists with no import follow the bundled edition and point at the reader's own list", () => {
    for (const kind of ["abs", "era", "norwegian", "h5"]) {
      const t = note(kind);
      assert.match(t, /follows the bundled edition/, kind);
      assert.match(t, /Your own journal list in Options/, kind);
      assert.doesNotMatch(t, /Import|replace the text|JCR|SJR/, kind);
    }
  });

  it("a custom list is the reader's own label", () => {
    const t = note("custom");
    assert.match(t, /label from your own list/);
    assert.match(t, /under Your own journal list/);
    assert.doesNotMatch(t, /edition|bundled|JCR|SJR/);
  });

  it("a list with no recorded edition does not point at one", () => {
    for (const kind of ["ft50", "utd24", "ccf", "norwegian"]) {
      assert.match(note(kind), /edition of the list behind this badge is not recorded/, kind);
      assert.doesNotMatch(note(kind), /named under Edition|yearly/, kind);
    }
  });

  it("every ranking list has a note with no link, no GitHub and no claim that a newer edition exists", () => {
    for (const { kind } of BADGE_SOURCES) {
      const t = note(kind);
      assert.ok(t, kind);
      assert.doesNotMatch(t, /github|http|there is a newer|is out of date|\u2014/i, kind);
    }
    assert.deepEqual(rankDiffersText(badge("preprint")), []);
    assert.equal(renderRankDiffers(doc, badge("preprint")), null);
  });

  it("names only Options controls that exist", () => {
    const html = readFileSync(new URL("../src/options/options.html", import.meta.url), "utf8");
    for (const { kind } of BADGE_SOURCES) {
      for (const [, box] of note(kind).matchAll(/replace the text in the (.+?) box/g)) assert.ok(html.includes(`<div class="label">${box}`), box);
    }
    for (const name of ["Quality Badges</h2>", "Import SJR Export", "Import JCR CSVs", "Your own journal list</h2>"]) assert.ok(html.includes(name), name);
  });
});

describe("Rank looks different elsewhere: the control", () => {
  const build = (opts) => {
    const wrap = renderRankDiffers(doc, badge("quartile", "Q3"), opts);
    const [toggle, panel] = wrap.children;
    return { wrap, toggle, panel };
  };

  it("is a button that shows and hides the note, with aria-expanded true to it", () => {
    let toggles = 0;
    const { toggle, panel } = build({ onToggle: () => toggles++ });
    assert.equal(toggle.tag, "button");
    assert.equal(toggle.attrs.type, "button");
    assert.equal(toggle.textContent, "Rank looks different elsewhere");
    assert.equal(toggle.attrs["aria-controls"], panel.id);
    assert.equal(toggle.attrs["aria-expanded"], "false");
    assert.equal(panel.hidden, true);
    const e = toggle.click();
    assert.equal(panel.hidden, false);
    assert.equal(toggle.attrs["aria-expanded"], "true");
    assert.ok(e.defaultPrevented && e.stopped && toggle.focused);
    toggle.click();
    assert.equal(panel.hidden, true);
    assert.equal(toggle.attrs["aria-expanded"], "false");
    assert.equal(toggles, 2);
  });

  it("holds no link; Open Options appears only with a way to open it", () => {
    let opened = 0;
    const { wrap } = build({ onOpenOptions: () => opened++ });
    assert.equal(wrap.all().filter((e) => e.tag === "a" || e.attrs.href).length, 0);
    const open = wrap.all().find((e) => e.textContent === "Open Options");
    assert.equal(opened, 0);
    open.click();
    assert.equal(opened, 1);
    assert.equal(build().wrap.all().filter((e) => e.tag === "button").length, 1);
  });

  it("sits beside the wrong-journal link, which stays the only way to GitHub", () => {
    const report = renderWrongMatchLink(doc, badge("quartile", "Q3"));
    assert.equal(report.children[0].tag, "a");
    assert.match(report.children[0].attrs.href, /^https:\/\/github\.com\//);
    const js = readFileSync(new URL("../src/content/content.js", import.meta.url), "utf8");
    assert.match(js, /renderRankDiffers\?\.\(document, badge,/);
    assert.match(js, /action: "openOptionsPage"/);
  });
});
