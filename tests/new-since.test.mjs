import { describe, it, beforeEach } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const { applyNewSinceMarkers, resetNewSince, NEW_ARIA, HIDE_ARIA } = await import("../src/content/new-since.js");

class El {
  constructor(tag) { this.tag = tag; this.children = []; this.parentNode = null; this.listeners = {}; this.className = ""; this.textContent = ""; this.attrs = {}; }
  setAttribute(k, v) { this.attrs[k] = v; }
  appendChild(c) { c.parentNode = this; this.children.push(c); return c; }
  insertAdjacentElement(_pos, c) { c.parentNode = this; this.children.unshift(c); return c; }
  addEventListener(t, f) { (this.listeners[t] ||= []).push(f); }
  remove() { if (this.parentNode) this.parentNode.children = this.parentNode.children.filter((c) => c !== this); this.parentNode = null; }
  querySelector() { return null; }
  click() { (this.listeners.click || []).forEach((f) => f({ preventDefault() {} })); }
}
const doc = { createElement: (t) => new El(t) };
const DAY = 86400000;
const D = (n) => 1e12 + n * DAY;
const memStore = () => {
  const data = {};
  return { data, get: async (d) => ({ ...d, ...data }), set: async (o) => Object.assign(data, JSON.parse(JSON.stringify(o))) };
};
const rowsFor = (ids) => ids.map((id) => ({ el: new El("div"), clusterId: id, title: `Paper ${id}` }));
const markers = (rows) => rows.filter((r) => r.el.children.some((c) => c.className === "su-new-since-wrap"));

describe("applyNewSinceMarkers", () => {
  beforeEach(() => resetNewSince());

  it("shows nothing on a first visit, then marks only new rows on the next", async () => {
    const storage = memStore();
    const first = rowsFor(["1", "2"]);
    assert.equal(await applyNewSinceMarkers(first, "phishing", { storage, doc, params: "?q=phishing", now: D(1) }), 0);
    assert.equal(markers(first).length, 0);
    resetNewSince(); // next page load
    const second = rowsFor(["1", "3"]);
    assert.equal(await applyNewSinceMarkers(second, "phishing", { storage, doc, params: "?q=phishing", now: D(2) }), 1);
    const [row] = markers(second);
    assert.equal(row.clusterId, "3");
    const wrap = row.el.children[0];
    assert.equal(wrap.children[0].textContent, "New");
    assert.equal(wrap.children[0].attrs["aria-label"], NEW_ARIA);
    assert.equal(wrap.children[1].attrs["aria-label"], HIDE_ARIA, "one Hide button, on the first marker");
  });

  it("calling again on the same page keeps the markers and does not duplicate them", async () => {
    const storage = memStore();
    await applyNewSinceMarkers(rowsFor(["1"]), "q", { storage, doc, params: "", now: D(1) });
    resetNewSince();
    const rows = rowsFor(["1", "2", "4"]);
    await applyNewSinceMarkers(rows, "q", { storage, doc, params: "", now: D(2) });
    assert.equal(await applyNewSinceMarkers(rows, "q", { storage, doc, params: "", now: D(3) }), 2);
    for (const r of markers(rows)) assert.equal(r.el.children.length, 1);
    const hides = rows.flatMap((r) => r.el.children.flatMap((w) => w.children)).filter((c) => c.className === "su-new-since-hide");
    assert.equal(hides.length, 1);
  });

  it("Hide removes every marker for the rest of the page", async () => {
    const storage = memStore();
    await applyNewSinceMarkers(rowsFor(["1"]), "q", { storage, doc, params: "", now: D(1) });
    resetNewSince();
    const rows = rowsFor(["2", "3"]);
    await applyNewSinceMarkers(rows, "q", { storage, doc, params: "", now: D(2) });
    markers(rows)[0].el.children[0].children[1].click();
    assert.equal(markers(rows).length, 0);
    assert.equal(await applyNewSinceMarkers(rows, "q", { storage, doc, params: "", now: D(3) }), 0);
  });

  it("stores the memory under one key, on the device", async () => {
    const storage = memStore();
    await applyNewSinceMarkers(rowsFor(["1"]), "q", { storage, doc, params: "", now: D(1) });
    assert.deepEqual(Object.keys(storage.data), ["queryMemory"]);
    assert.deepEqual(storage.data.queryMemory.q.pending[0].sort(), ["cid:1", "t:paper 1"]);
  });

  it("a reload during the same visit still shows New", async () => {
    const storage = memStore();
    await applyNewSinceMarkers(rowsFor(["1"]), "q", { storage, doc, params: "", now: D(1) });
    resetNewSince();
    assert.equal(await applyNewSinceMarkers(rowsFor(["1", "2"]), "q", { storage, doc, params: "", now: D(2) }), 1);
    resetNewSince(); // reload five minutes later
    assert.equal(await applyNewSinceMarkers(rowsFor(["1", "2"]), "q", { storage, doc, params: "", now: D(2) + 300000 }), 1);
    resetNewSince(); // next day
    assert.equal(await applyNewSinceMarkers(rowsFor(["1", "2"]), "q", { storage, doc, params: "", now: D(3) }), 0);
  });

  it("puts the Hide button back when the row holding it is replaced", async () => {
    const storage = memStore();
    await applyNewSinceMarkers(rowsFor(["1"]), "q", { storage, doc, params: "", now: D(1) });
    resetNewSince();
    const rows = rowsFor(["2", "3"]);
    await applyNewSinceMarkers(rows, "q", { storage, doc, params: "", now: D(2) });
    const withHide = rows.find((r) => r.el.children[0]?.children.length === 2);
    withHide.el.children[0].remove(); // the page redrew that row
    await applyNewSinceMarkers(rows, "q", { storage, doc, params: "", now: D(2) + 1000 });
    const hides = rows.flatMap((r) => r.el.children.flatMap((w) => w.children)).filter((c) => c.className === "su-new-since-hide");
    assert.equal(hides.length, 1);
  });

  it("does nothing without a search", async () => {
    assert.equal(await applyNewSinceMarkers(rowsFor(["1"]), "", { storage: memStore(), doc, params: "" }), 0);
  });

  it("the stylesheet has no red, no animation and a dark theme", () => {
    const css = readFileSync(new URL("../src/content/new-since.css", import.meta.url), "utf8").replace(/\/\*[\s\S]*?\*\//g, "");
    assert.doesNotMatch(css, /animation|transition|@keyframes/);
    assert.doesNotMatch(css, /#(?:d93025|c5221f|ea4335|f00|ff0000)\b|\bred\b/i);
    assert.match(css, /data-su-theme="dark"/);
  });
});
