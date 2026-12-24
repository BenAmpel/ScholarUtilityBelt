import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const { renderRowChoices, rankDiffersText, BADGE_SOURCES } = await import("../src/common/quality.js");

class El {
  constructor(tag) { this.tag = tag; this.children = []; this.className = ""; this.textContent = ""; this.attrs = {}; this.listeners = {}; this.hidden = false; }
  setAttribute(k, v) { this.attrs[k] = v; }
  appendChild(c) { this.children.push(c); return c; }
  addEventListener(t, f) { (this.listeners[t] ||= []).push(f); }
  focus() {}
  click() { (this.listeners.click || []).forEach((f) => f({ preventDefault() {}, stopPropagation() {} })); }
  all() { return [this, ...this.children.flatMap((c) => c.all())]; }
}
const doc = { createElement: (t) => new El(t) };
const impact = { kind: "if", text: "IF 5.0", metadata: { impact: 5, venueShown: "Journal of Examples", venueMatched: "journal of examples" } };
const meta = { extensionVersion: "9.9.9" };
const find = (root, text) => root.all().find((e) => e.textContent === text);
const link = (root) => root.all().find((e) => e.tag === "a");

describe("+N panel rows: the two choices", () => {
  it("a list badge has both, behind one toggle that starts shut", () => {
    let calls = 0;
    const wrap = renderRowChoices(doc, impact, { meta, onOpenOptions() {}, onToggle: () => calls++ });
    const [toggle, body] = wrap.children;
    assert.equal(toggle.textContent, "Wrong or different?");
    assert.equal(toggle.attrs["aria-controls"], body.id);
    assert.equal(toggle.attrs["aria-expanded"], "false");
    assert.equal(body.hidden, true);
    assert.equal(link(body).textContent, "Wrong journal matched? Report it on GitHub");
    assert.ok(find(body, "Rank looks different elsewhere"));
    toggle.click();
    assert.equal(body.hidden, false);
    assert.equal(toggle.attrs["aria-expanded"], "true");
    find(body, "Rank looks different elsewhere").click();
    assert.equal(calls, 2);
    const note = body.all().find((e) => e.className === "su-badge-differs-note");
    assert.equal(note.hidden, false);
    assert.equal(note.all().filter((e) => /github/i.test(e.attrs.href || "") || /github/i.test(e.textContent)).length, 0);
  });

  it("a row has the source link before Open Options, and none where the list has no page", () => {
    const abs = renderRowChoices(doc, { kind: "abs", text: "ABS 3", metadata: {} }, { meta, onOpenOptions() {} });
    const note = (w) => w.all().find((e) => e.className === "su-badge-differs-note");
    const [a, options] = note(abs).children.slice(-2);
    assert.equal(a.attrs.href, "https://journalranking.org/");
    assert.equal(a.attrs["aria-label"], "Check at the source: open the journalranking.org list page: ABS 3, Chartered ABS Academic Journal Guide");
    assert.equal(options.textContent, "Open Options");
    assert.ok(options.attrs["aria-label"].startsWith("Open Options: ABS 3"));
    const ccf = renderRowChoices(doc, { kind: "ccf", text: "CCF A", metadata: {} }, { meta, onOpenOptions() {} });
    assert.deepEqual(note(ccf).children.filter((e) => e.tag !== "p").map((e) => e.textContent), ["Open Options"]);
  });

  it("badges that are not from a ranking list get neither", () => {
    for (const kind of ["preprint", "findings", "nonsense"]) assert.equal(renderRowChoices(doc, { kind, text: "x", metadata: {} }, { meta }), null, kind);
  });

  it("each control's accessible name holds its visible text, the badge and the list; ids differ between rows", () => {
    const a = renderRowChoices(doc, impact, { meta, onOpenOptions() {} });
    const b = renderRowChoices(doc, { kind: "abs", text: "ABS 3", metadata: {} }, { meta, onOpenOptions() {} });
    const controls = (w) => w.all().filter((e) => e.tag === "button" || e.tag === "a");
    assert.equal(controls(a).length, 4);
    for (const el of controls(a)) assert.equal(el.attrs["aria-label"], `${el.textContent}: IF 5.0, Journal Impact Factor`);
    for (const el of controls(b)) assert.ok(el.attrs["aria-label"].startsWith(el.textContent) && el.attrs["aria-label"].includes("ABS 3"));
    const ids = [a, b].flatMap((w) => w.all().map((e) => e.id).filter(Boolean));
    assert.equal(new Set(ids).size, ids.length);
  });

  it("the report holds the venue, list, edition, rank and version, and nothing else about the page", () => {
    const url = new URL(link(renderRowChoices(doc, impact, { meta })).attrs.href);
    assert.deepEqual([...url.searchParams.keys()], ["title", "body"]);
    const body = url.searchParams.get("body");
    for (const line of ["Scholar shows: Journal of Examples", "Matched in the list: journal of examples", "List: Journal Impact Factor", "Edition: 2024", "Rank shown: IF 5.0", "Extension version: 9.9.9"]) assert.ok(body.includes(line), line);
    assert.doesNotMatch(body, /https?:|scholar\.google|Not available/);
  });

  it("every list kind builds both, with nothing known about the badge; a custom list's name stays out of the report", () => {
    for (const { kind } of BADGE_SOURCES) {
      const wrap = renderRowChoices(doc, { kind, text: "My secret list: A" }, { onOpenOptions() {} });
      assert.ok(link(wrap) && find(wrap, "Rank looks different elsewhere") && find(wrap, "Open Options"), kind);
    }
    const custom = renderRowChoices(doc, { kind: "custom", text: "A", metadata: { system: "My secret list" } });
    assert.match(new URL(link(custom).attrs.href).searchParams.get("body"), /Your own list \(name not sent\)/);
    assert.doesNotMatch(decodeURIComponent(link(custom).attrs.href), /secret/);
  });

  it("an imported SJR file reports its own year", () => {
    const q = { kind: "quartile", text: "Q1", metadata: { venueShown: "A", venueMatched: "a" } };
    const url = new URL(link(renderRowChoices(doc, q, { meta: { ...meta, quartilesMeta: { year: 2031 } } })).attrs.href);
    assert.match(url.searchParams.get("body"), /Edition: 2031/);
  });

  it("the note's wording holds where there is no Edition row and the source line has no year", () => {
    for (const { kind } of BADGE_SOURCES) {
      // An Options box is named as it is labelled there, year and all.
      const t = rankDiffersText({ kind, text: "x", metadata: {} }).join(" ").replace(/the [^.]+? box/, "the box");
      assert.doesNotMatch(t, /above|below|under Edition|\b(19|20)\d\d\b/i, kind);
    }
  });

  it("content.js builds both the popover and the rows from one source meta", () => {
    const js = readFileSync(new URL("../src/content/content.js", import.meta.url), "utf8");
    assert.match(js, /createBadgeTooltip\(b, badgeSourceMeta\(state\), quartileFixFor\(b, state, container\)\)/);
    assert.match(js, /const meta = badgeSourceMeta\(state\);/);
    assert.match(js, /renderRowChoices\?\.\(document, b, \{/);
  });
});
