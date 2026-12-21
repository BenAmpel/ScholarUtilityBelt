import { describe, it } from "node:test";
import assert from "node:assert/strict";

const {
  QUERY_MEMORY_KEY, VISIT_GAP_MS, normalizeQuery, queryId, pageStart, newSinceLastVisit, recordVisit, capQueryMemory
} = await import("../src/common/query-memory.js");

const T0 = Date.UTC(2026, 11, 1);
const DAY = 86400000;

describe("query identity", () => {
  it("normalises case and spacing, keeps quotes and operators", () => {
    assert.equal(normalizeQuery('  Phishing   "Deep Learning"  OR LLM '), 'phishing "deep learning" or llm');
    assert.equal(normalizeQuery(null), "");
  });
  it("folds in the settings that change the result set and ignores the rest", () => {
    assert.equal(queryId("Phishing", "?q=Phishing&hl=en&num=20"), "phishing");
    assert.equal(queryId("Phishing", "?q=phishing&as_ylo=2020&scisbd=1"), "phishing|as_ylo=2020&scisbd=1");
    assert.notEqual(queryId("x", "?as_ylo=2020"), queryId("x", "?as_ylo=2021"));
    assert.equal(queryId("x", new URLSearchParams("as_yhi=2024")), "x|as_yhi=2024");
    assert.equal(queryId("x", { as_rr: 1 }), "x|as_rr=1");
    assert.equal(queryId("x", "?as_sdt=0,5&as_vis=0&scisbd=0"), "x", "default values are the same search");
    assert.equal(queryId("x", "?as_sdt=0"), "x");
  });
  it("remembers 'cited by' pages without search text, and nothing for an empty search", () => {
    assert.equal(queryId("", "?cites=123&hl=en"), "|cites=123");
    assert.equal(queryId("", "?hl=en"), "");
    assert.equal(queryId("", "?as_ylo=2020"), "");
  });
  it("reads the page offset", () => {
    assert.equal(pageStart("?q=a&start=20"), 20);
    assert.equal(pageStart("?q=a"), 0);
    assert.equal(pageStart({ start: "-5" }), 0);
  });
  it("uses one storage key", () => assert.equal(QUERY_MEMORY_KEY, "queryMemory"));
});

// Two separate visits are more than VISIT_GAP_MS apart; a reload is a few seconds later.
const visits = (q, list, start = 0, memory = {}) =>
  list.reduce((mem, keys, i) => recordVisit(q, keys, mem, T0 + i * DAY, start), memory);

describe("newSinceLastVisit", () => {
  const rows1 = [["cid:1", "t:paper one"], ["cid:2"], ["t:paper three"]];
  it("shows nothing on a first visit, including its reloads", () => {
    assert.equal(newSinceLastVisit("phishing", rows1, {}).size, 0);
    assert.equal(newSinceLastVisit("phishing", rows1, null).size, 0);
    const mem = recordVisit("phishing", rows1, {}, T0);
    assert.equal(newSinceLastVisit("phishing", [["cid:7"]], mem).size, 0, "reload during the first visit");
  });
  it("marks only rows whose keys were seen on no earlier visit", () => {
    let mem = recordVisit("phishing", rows1, {}, T0);
    const rows2 = [["cid:1"], ["cid:9", "t:paper nine"], ["t:paper three"], "cid:2", "t:brand new"];
    mem = recordVisit("phishing", rows2, mem, T0 + DAY); // what the page records after working out the markers
    assert.deepEqual([...newSinceLastVisit("phishing", rows2, mem)], ["cid:9", "t:brand new"]);
  });
  it("keeps the same rows new through reloads within one visit, and not on the next visit", () => {
    let mem = recordVisit("q", [["cid:1"]], {}, T0);
    const rows = [["cid:1"], ["cid:2"], ["cid:3"]];
    mem = recordVisit("q", rows, mem, T0 + DAY);
    assert.deepEqual([...newSinceLastVisit("q", rows, mem)], ["cid:2", "cid:3"], "second load");
    mem = recordVisit("q", rows, mem, T0 + DAY + 60_000);
    assert.deepEqual([...newSinceLastVisit("q", rows, mem)], ["cid:2", "cid:3"], "reload a minute later");
    mem = recordVisit("q", rows, mem, T0 + DAY + 20 * 60_000);
    assert.deepEqual([...newSinceLastVisit("q", rows, mem)], ["cid:2", "cid:3"], "back from a paper 19 minutes later");
    mem = recordVisit("q", rows, mem, T0 + 2 * DAY);
    assert.equal(newSinceLastVisit("q", rows, mem).size, 0, "next day");
  });
  it("starts a new visit after a gap longer than VISIT_GAP_MS", () => {
    let mem = recordVisit("q", [["cid:1"]], {}, T0);
    mem = recordVisit("q", [["cid:1"], ["cid:2"]], mem, T0 + VISIT_GAP_MS + 1);
    assert.deepEqual([...newSinceLastVisit("q", [["cid:1"], ["cid:2"]], mem)], ["cid:2"]);
  });
  it("with now, treats a visit that ended long ago as an earlier visit, without recording anything", () => {
    const mem = recordVisit("q", [["cid:1"]], {}, T0);
    assert.equal(newSinceLastVisit("q", [["cid:1"], ["cid:2"]], mem, 0, T0 + 60_000).size, 0, "same visit");
    assert.deepEqual([...newSinceLastVisit("q", [["cid:1"], ["cid:2"]], mem, 0, T0 + DAY)], ["cid:2"]);
    assert.deepEqual(mem.q.pages, {}, "input unchanged");
  });
  it("counts a row as known when any one of its keys is stored", () => {
    const mem = visits("q", [[["cid:1", "t:paper one"]], []]);
    assert.equal(newSinceLastVisit("q", [["cid:other", "t:paper one"]], mem).size, 0);
  });
  it("keeps searches apart, including the same text with different filters", () => {
    const id = queryId("phishing", "?as_ylo=2024");
    const mem = visits("phishing", [[["cid:1"]], []]);
    assert.equal(newSinceLastVisit(id, [["cid:2"]], mem).size, 0, "first visit of the filtered search");
    assert.equal(newSinceLastVisit("other", [["cid:2"]], mem).size, 0);
  });
  it("matches plain text and its queryId the same way", () => {
    const mem = visits("  Phishing ", [[["cid:1"]], []]);
    assert.deepEqual([...newSinceLastVisit(queryId("phishing", ""), [["cid:1"], ["cid:2"]], mem)], ["cid:2"]);
  });
  it("shows nothing on a page that no earlier visit opened", () => {
    let mem = visits("q", [[["cid:1"]], []]);
    assert.equal(newSinceLastVisit("q", [["cid:11"], ["cid:12"]], mem, 10).size, 0);
    mem = recordVisit("q", [["cid:11"]], mem, T0 + 5 * DAY, 10);
    mem = recordVisit("q", [["cid:11"], ["cid:12"]], mem, T0 + 6 * DAY, 10);
    assert.deepEqual([...newSinceLastVisit("q", [["cid:11"], ["cid:12"]], mem, 10)], ["cid:12"]);
  });
  it("keys seen on any page of a search count as known", () => {
    let mem = recordVisit("q", [["cid:1"]], {}, T0, 0);
    mem = recordVisit("q", [["cid:11"]], mem, T0 + 1000, 10);
    mem = recordVisit("q", [["cid:11"]], mem, T0 + DAY, 0);
    assert.equal(newSinceLastVisit("q", [["cid:11"]], mem, 0).size, 0);
  });
  it("ignores malformed entries", () => {
    assert.equal(newSinceLastVisit("q", [["cid:1"]], { q: { pages: "nope" } }).size, 0);
    assert.equal(newSinceLastVisit("q", [["cid:1"]], { q: 5 }).size, 0);
  });
});

describe("recordVisit", () => {
  it("returns a new memory and leaves the input alone", () => {
    const before = {};
    const after = recordVisit("q", [["cid:1"]], before, T0);
    assert.deepEqual(before, {});
    assert.deepEqual(after.q.pending, { 0: ["cid:1"] });
    assert.deepEqual(after.q.pages, {});
    assert.equal(after.q.visits, 1);
    assert.equal(after.q.firstVisit, T0);
  });
  it("folds a visit into the baseline when the next one starts, and counts visits", () => {
    let mem = recordVisit("q", [["cid:1", "t:a"]], {}, T0);
    mem = recordVisit("q", [["cid:2"]], mem, T0 + 1000);
    assert.equal(mem.q.visits, 1);
    mem = recordVisit("q", [["cid:3"]], mem, T0 + DAY);
    assert.deepEqual(mem.q.pages[0].keys.sort(), ["cid:1", "cid:2", "t:a"]);
    assert.deepEqual(mem.q.pending, { 0: ["cid:3"] });
    assert.equal(mem.q.visits, 2);
    assert.equal(mem.q.firstVisit, T0);
    assert.equal(mem.q.lastVisit, T0 + DAY);
  });
  it("ignores an empty search or a bad time", () => {
    assert.deepEqual(recordVisit("", [["cid:1"]], {}, T0), {});
    assert.deepEqual(recordVisit("q", [["cid:1"]], {}, NaN), {});
  });
  it("past the key cap drops whole pages, least recently seen first", () => {
    const caps = { maxKeys: 4 };
    let mem = recordVisit("q", [["cid:1"], ["cid:2"]], {}, T0, 0, caps);
    mem = recordVisit("q", [["cid:11"], ["cid:12"]], mem, T0 + 1000, 10, caps);
    mem = recordVisit("q", [["cid:3"]], mem, T0 + DAY, 0, caps); // baseline: page 0 and page 10, 4 keys, +1 pending
    assert.deepEqual(Object.keys(mem.q.pages), ["10"], "page 0 and page 10 were seen at the same time; one goes");
    assert.ok(!Object.values(mem.q.pages).some((pg) => pg.keys.length && pg.keys.length < 2), "no partial page");
    assert.equal(newSinceLastVisit("q", [["cid:1"]], mem, 0).size, 0, "a dropped page shows nothing, not everything");
  });
  it("caps the number of searches, dropping the least recently visited", () => {
    let mem = {};
    for (let i = 0; i < 5; i++) mem = recordVisit(`q${i}`, [["cid:1"]], mem, T0 + i, 0, { maxQueries: 3 });
    assert.deepEqual(Object.keys(mem).sort(), ["q2", "q3", "q4"]);
    assert.equal(Object.keys(capQueryMemory(mem, 1))[0], "q4");
  });
});
