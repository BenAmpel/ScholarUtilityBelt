import { describe, it } from "node:test";
import assert from "node:assert/strict";

const {
  QUERY_MEMORY_KEY, normalizeQuery, queryId, pageStart, newSinceLastVisit, recordVisit, capQueryMemory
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

describe("newSinceLastVisit", () => {
  const rows1 = [["cid:1", "t:paper one"], ["cid:2"], ["t:paper three"]];
  it("shows nothing on a first visit", () => {
    assert.equal(newSinceLastVisit("phishing", rows1, {}).size, 0);
    assert.equal(newSinceLastVisit("phishing", rows1, null).size, 0);
  });
  it("marks only rows whose keys were not stored for that search", () => {
    const mem = recordVisit("phishing", rows1, {}, T0);
    const rows2 = [["cid:1"], ["cid:9", "t:paper nine"], ["t:paper three"], "cid:2", "t:brand new"];
    assert.deepEqual([...newSinceLastVisit("phishing", rows2, mem)], ["cid:9", "t:brand new"]);
  });
  it("counts a row as known when any one of its keys is stored", () => {
    const mem = recordVisit("q", [["cid:1", "t:paper one"]], {}, T0);
    assert.equal(newSinceLastVisit("q", [["cid:other", "t:paper one"]], mem).size, 0);
  });
  it("keeps searches apart, including the same text with different filters", () => {
    const id = queryId("phishing", "?as_ylo=2024");
    const mem = recordVisit("phishing", [["cid:1"]], {}, T0);
    assert.equal(newSinceLastVisit(id, [["cid:2"]], mem).size, 0, "first visit of the filtered search");
    assert.equal(newSinceLastVisit("other", [["cid:2"]], mem).size, 0);
  });
  it("matches plain text and its queryId the same way", () => {
    const mem = recordVisit("  Phishing ", [["cid:1"]], {}, T0);
    assert.deepEqual([...newSinceLastVisit(queryId("phishing", ""), [["cid:1"], ["cid:2"]], mem)], ["cid:2"]);
  });
  it("shows nothing the first time a page of a known search is opened", () => {
    const mem = recordVisit("q", [["cid:1"]], {}, T0, 0);
    assert.equal(newSinceLastVisit("q", [["cid:11"], ["cid:12"]], mem, 10).size, 0);
    const mem2 = recordVisit("q", [["cid:11"]], mem, T0 + DAY, 10);
    assert.deepEqual([...newSinceLastVisit("q", [["cid:11"], ["cid:12"]], mem2, 10)], ["cid:12"]);
  });
  it("keys seen on any page of a search count as known", () => {
    let mem = recordVisit("q", [["cid:1"]], {}, T0, 0);
    mem = recordVisit("q", [["cid:11"]], mem, T0, 10);
    assert.equal(newSinceLastVisit("q", [["cid:11"]], mem, 0).size, 0);
  });
  it("ignores malformed entries", () => {
    assert.equal(newSinceLastVisit("q", [["cid:1"]], { q: { keys: "nope" } }).size, 0);
    assert.equal(newSinceLastVisit("q", [["cid:1"]], { q: 5 }).size, 0);
  });
});

describe("recordVisit", () => {
  it("returns a new memory and leaves the input alone", () => {
    const before = {};
    const after = recordVisit("q", [["cid:1"]], before, T0);
    assert.deepEqual(before, {});
    assert.deepEqual(after.q.keys, ["cid:1"]);
    assert.deepEqual(after.q.pages, [0]);
    assert.equal(after.q.visits, 1);
    assert.equal(after.q.firstVisit, T0);
  });
  it("adds keys, counts visits and keeps the first visit time", () => {
    let mem = recordVisit("q", [["cid:1", "t:a"]], {}, T0);
    mem = recordVisit("q", [["cid:2"]], mem, T0 + DAY);
    assert.deepEqual(mem.q.keys.sort(), ["cid:1", "cid:2", "t:a"]);
    assert.equal(mem.q.visits, 2);
    assert.equal(mem.q.firstVisit, T0);
    assert.equal(mem.q.lastVisit, T0 + DAY);
  });
  it("ignores an empty search or a bad time", () => {
    assert.deepEqual(recordVisit("", [["cid:1"]], {}, T0), {});
    assert.deepEqual(recordVisit("q", [["cid:1"]], {}, NaN), {});
  });
  it("caps keys per search, dropping the ones not seen for longest", () => {
    let mem = recordVisit("q", [["cid:1"], ["cid:2"], ["cid:3"]], {}, T0, 0, { maxKeys: 3 });
    mem = recordVisit("q", [["cid:1"], ["cid:4"]], mem, T0 + 1, 0, { maxKeys: 3 });
    assert.deepEqual(mem.q.keys, ["cid:3", "cid:1", "cid:4"]);
  });
  it("caps the number of searches, dropping the least recently visited", () => {
    let mem = {};
    for (let i = 0; i < 5; i++) mem = recordVisit(`q${i}`, [["cid:1"]], mem, T0 + i, 0, { maxQueries: 3 });
    assert.deepEqual(Object.keys(mem).sort(), ["q2", "q3", "q4"]);
    assert.equal(Object.keys(capQueryMemory(mem, 1))[0], "q4");
  });
});
