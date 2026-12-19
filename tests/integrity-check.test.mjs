import { describe, it } from "node:test";
import assert from "node:assert/strict";

const M = await import("../src/common/integrity-check.js");

const DAY = 24 * 60 * 60 * 1000;
const NOW = Date.UTC(2026, 11, 18, 12, 0, 0);

// Shapes follow the public Crossref REST API (message.updated-by / message.update-to). Values are invented.
const WORK_RETRACTED = {
  status: "ok",
  "message-type": "work",
  message: {
    DOI: "10.1000/retracted.1",
    title: ["A paper with a retraction notice"],
    "updated-by": [
      { DOI: "10.1000/Notice.R1", type: "retraction", label: "Retraction", source: "retraction-watch", updated: { "date-parts": [[2024, 3, 9]], timestamp: 1709942400000 } }
    ]
  }
};
const WORK_CORRECTED = {
  status: "ok",
  message: {
    DOI: "10.1000/corrected.1",
    "updated-by": [
      { DOI: "10.1000/erratum.1", type: "correction", label: "Correction", source: "publisher", updated: { "date-parts": [[2023, 11]] } },
      { DOI: "10.1000/addendum.1", type: "addendum", updated: { "date-parts": [[2023, 12, 1]] } }
    ]
  }
};
const WORK_EOC_WITHDRAWN = {
  status: "ok",
  message: {
    "updated-by": [
      { DOI: "10.1000/eoc.1", type: "expression_of_concern", updated: { timestamp: Date.UTC(2025, 0, 15) } },
      { DOI: "10.1000/withdrawn.1", type: "withdrawal", updated: { "date-parts": [[2025]] } },
      { DOI: "not a doi", type: "retraction" }
    ]
  }
};
const WORK_IS_NOTICE = {
  status: "ok",
  message: {
    DOI: "10.1000/notice.of.other",
    "update-to": [{ DOI: "10.1000/other.paper", type: "retraction", label: "Retraction", updated: { "date-parts": [[2022, 5, 5]] } }]
  }
};
const WORK_CLEAN = { status: "ok", message: { DOI: "10.1000/clean.1", title: ["Nothing to see"] } };

describe("normalizeDoi / paperDoi / links", () => {
  it("reads a DOI from the doi field or the url, lower-cased", () => {
    assert.equal(M.normalizeDoi("https://doi.org/10.1000/ABC.1."), "10.1000/abc.1");
    assert.equal(M.paperDoi({ doi: "doi:10.1000/X1" }), "10.1000/x1");
    assert.equal(M.paperDoi({ doi: "", url: "https://dx.doi.org/10.5555/zz9" }), "10.5555/zz9");
    assert.equal(M.paperDoi({ title: "no doi" }), "");
  });
  it("builds a doi.org link and escapes parentheses for Markdown", () => {
    assert.equal(M.doiLink("10.1000/abc(1)"), "https://doi.org/10.1000/abc%281%29");
    assert.equal(M.doiLink("nonsense"), "");
  });
  it("builds a Crossref URL with the shared placeholder mailto and an encoded DOI", () => {
    const u = new URL(M.crossrefWorkUrl("10.1000/a b"));
    assert.equal(u.hostname, "api.crossref.org");
    assert.equal(u.searchParams.get("mailto"), "scholar-extension@local");
    assert.ok(u.pathname.startsWith("/works/10.1000%2Fa%20b"));
  });
});

describe("classifyUpdateType", () => {
  it("separates retraction, withdrawal, concern and correction", () => {
    assert.equal(M.classifyUpdateType("retraction"), "retracted");
    assert.equal(M.classifyUpdateType("partial_retraction"), "retracted");
    assert.equal(M.classifyUpdateType("Expression-of-Concern"), "concern");
    assert.equal(M.classifyUpdateType("withdrawal"), "withdrawn");
    assert.equal(M.classifyUpdateType("removal"), "withdrawn");
    for (const t of ["correction", "corrigendum", "erratum"]) assert.equal(M.classifyUpdateType(t), "corrected");
  });
  it("ignores update types that are not integrity notices", () => {
    for (const t of ["addendum", "clarification", "new_version", "", null, undefined]) assert.equal(M.classifyUpdateType(t), null);
  });
});

describe("parseCrossrefWork", () => {
  it("reads updated-by notices with DOI, date, type and source", () => {
    const e = M.parseCrossrefWork(WORK_RETRACTED, NOW);
    assert.equal(e.status, "ok");
    assert.equal(e.at, NOW);
    assert.deepEqual(e.notices, [{ kind: "retracted", type: "retraction", doi: "10.1000/notice.r1", date: "2024-03-09", label: "Retraction", source: "retraction-watch" }]);
  });
  it("a correction is a correction, and an addendum is dropped", () => {
    const e = M.parseCrossrefWork(WORK_CORRECTED, NOW);
    assert.deepEqual(e.notices.map((n) => [n.kind, n.date]), [["corrected", "2023-11"]]);
  });
  it("reads timestamps and year-only dates, and drops a notice with no valid DOI", () => {
    const e = M.parseCrossrefWork(WORK_EOC_WITHDRAWN, NOW);
    assert.deepEqual(e.notices.map((n) => [n.kind, n.date]), [["concern", "2025-01-15"], ["withdrawn", "2025"]]);
  });
  it("reads update-to as noticeFor", () => {
    const e = M.parseCrossrefWork(WORK_IS_NOTICE, NOW);
    assert.equal(e.notices.length, 0);
    assert.deepEqual(e.noticeFor.map((n) => [n.kind, n.doi, n.date]), [["retracted", "10.1000/other.paper", "2022-05-05"]]);
  });
  it("a record with no updates is ok with no notices; a body with no message is not usable", () => {
    assert.deepEqual(M.parseCrossrefWork(WORK_CLEAN, NOW).notices, []);
    assert.equal(M.parseCrossrefWork({}, NOW).status, "error-shape");
    assert.equal(M.parseCrossrefWork(null, NOW).status, "error-shape");
  });
});

describe("interpretFetchFailure", () => {
  it("maps the worker's error text to a status", () => {
    assert.equal(M.interpretFetchFailure("HTTP 404").status, "not-found");
    assert.equal(M.interpretFetchFailure("HTTP 429").status, "rate-limited");
    assert.equal(M.interpretFetchFailure("HTTP 503").status, "rate-limited");
    assert.equal(M.interpretFetchFailure("HTTP 500").status, "error");
    assert.equal(M.interpretFetchFailure("The operation was aborted").status, "error");
    assert.equal(M.interpretFetchFailure(undefined).status, "error");
  });
});

describe("isFresh", () => {
  it("is fresh for 30 days, then not", () => {
    assert.equal(M.isFresh({ at: NOW - 29 * DAY, status: "ok" }, NOW), true);
    assert.equal(M.isFresh({ at: NOW - 30 * DAY, status: "ok" }, NOW), false);
    assert.equal(M.isFresh({ at: NOW - 31 * DAY, status: "not-found" }, NOW), false);
  });
  it("is not fresh for a missing entry, an error entry or a time in the future", () => {
    assert.equal(M.isFresh(undefined, NOW), false);
    assert.equal(M.isFresh({ at: NOW - DAY, status: "error-shape" }, NOW), false);
    assert.equal(M.isFresh({ at: NOW + DAY, status: "ok" }, NOW), false);
  });
});

describe("selectPapersToCheck", () => {
  const papers = {
    a: { key: "a", doi: "10.1000/a", title: "A" },
    b: { key: "b", doi: "10.1000/b", title: "B" },
    c: { key: "c", doi: "https://doi.org/10.1000/C", title: "C" },
    dup: { key: "dup", doi: "10.1000/a", title: "A again" },
    nodoi: { key: "nodoi", title: "No DOI" }
  };
  it("asks once per DOI, skips fresh answers, counts papers without a DOI", () => {
    const cache = { "10.1000/a": { at: NOW - DAY, status: "ok" } };
    const s = M.selectPapersToCheck(papers, cache, NOW);
    assert.deepEqual(s.toFetch, ["10.1000/b", "10.1000/c"]);
    assert.deepEqual(s.fresh, ["10.1000/a"]);
    assert.equal(s.withoutDoi, 1);
    assert.equal(s.withDoi, 4);
    assert.equal(s.uniqueDois, 3);
    assert.equal(s.papers, 5);
  });
  it("puts never-asked DOIs before stale ones, stalest first", () => {
    const cache = {
      "10.1000/a": { at: NOW - 40 * DAY, status: "ok" },
      "10.1000/b": { at: NOW - 60 * DAY, status: "ok" }
    };
    assert.deepEqual(M.selectPapersToCheck(papers, cache, NOW).toFetch, ["10.1000/c", "10.1000/b", "10.1000/a"]);
  });
  it("honours the per-run cap and reports what is deferred", () => {
    const s = M.selectPapersToCheck(papers, {}, NOW, { cap: 2 });
    assert.equal(s.toFetch.length, 2);
    assert.equal(s.deferred.length, 1);
  });
  it("the default cap is 300 and an empty library is fine", () => {
    assert.equal(M.RUN_CAP, 300);
    const many = Array.from({ length: 350 }, (_, i) => ({ key: `k${i}`, doi: `10.1000/p${String(i).padStart(3, "0")}` }));
    const s = M.selectPapersToCheck(many, {}, NOW);
    assert.equal(s.toFetch.length, 300);
    assert.equal(s.deferred.length, 50);
    assert.deepEqual(M.selectPapersToCheck({}, {}, NOW).toFetch, []);
  });
});

describe("mergeCache", () => {
  it("adds new answers, drops answers older than 90 days and caps the size", () => {
    const old = { at: NOW - 100 * DAY, status: "ok", notices: [] };
    const keep = { at: NOW - 10 * DAY, status: "ok", notices: [] };
    const merged = M.mergeCache({ "10.1/old": old, "10.1/keep": keep }, new Map([["10.1/new", { at: NOW, status: "ok", notices: [] }]]), NOW);
    assert.deepEqual(Object.keys(merged).sort(), ["10.1/keep", "10.1/new"]);
    const capped = M.mergeCache({ "10.1/a": { at: NOW - 3 * DAY }, "10.1/b": { at: NOW - 2 * DAY }, "10.1/c": { at: NOW - DAY } }, new Map(), NOW, 2);
    assert.deepEqual(Object.keys(capped).sort(), ["10.1/b", "10.1/c"]);
  });
});

describe("runCrossrefBatch", () => {
  function harness(script) {
    const calls = [];
    const sleeps = [];
    let clock = NOW;
    const fetchOne = async (doi) => {
      calls.push({ doi, at: clock });
      const next = script[doi];
      const r = Array.isArray(next) ? next.shift() : next;
      return r || { status: "ok", body: WORK_CLEAN };
    };
    const sleep = async (ms) => { sleeps.push(ms); clock += ms; };
    return { calls, sleeps, fetchOne, sleep, now: () => clock };
  }

  it("asks one DOI at a time with at least a second between requests", async () => {
    const h = harness({});
    const out = await M.runCrossrefBatch(["10.1/a", "10.1/b", "10.1/c"], h);
    assert.equal(out.results.size, 3);
    assert.equal(out.stopped, "");
    assert.deepEqual(h.sleeps, [M.MIN_GAP_MS, M.MIN_GAP_MS]);
    assert.ok(M.MIN_GAP_MS >= 1000);
    for (let i = 1; i < h.calls.length; i++) assert.ok(h.calls[i].at - h.calls[i - 1].at >= 1000);
  });

  it("reports progress after each DOI", async () => {
    const h = harness({});
    const seen = [];
    await M.runCrossrefBatch(["10.1/a", "10.1/b"], { ...h, onProgress: (i, n, doi) => seen.push([i, n, doi]) });
    assert.deepEqual(seen, [[1, 2, "10.1/a"], [2, 2, "10.1/b"]]);
  });

  it("hands each kept answer to onResult as it arrives, and waits for onProgress", async () => {
    const h = harness({ "10.1/nf": { status: "not-found" }, "10.1/err": { status: "error", message: "x" } });
    const kept = [];
    const order = [];
    await M.runCrossrefBatch(["10.1/a", "10.1/nf", "10.1/err"], {
      ...h,
      onResult: (doi) => kept.push(doi),
      onProgress: async (i) => { order.push(`p${i}`); await Promise.resolve(); order.push(`q${i}`); }
    });
    assert.deepEqual(kept, ["10.1/a", "10.1/nf"]);
    assert.deepEqual(order, ["p1", "q1", "p2", "q2", "p3", "q3"]);
  });

  it("stores notices, a not-found answer, and does not store an error", async () => {
    const h = harness({
      "10.1/r": { status: "ok", body: WORK_RETRACTED },
      "10.1/nf": { status: "not-found" },
      "10.1/err": { status: "error", message: "HTTP 500" }
    });
    const out = await M.runCrossrefBatch(["10.1/r", "10.1/nf", "10.1/err"], h);
    assert.equal(out.results.get("10.1/r").notices[0].kind, "retracted");
    assert.equal(out.results.get("10.1/nf").status, "not-found");
    assert.equal(out.results.has("10.1/err"), false);
    assert.equal(out.errors, 1);
  });

  it("backs off on 429 (20 s, 40 s), retries the same DOI and carries on", async () => {
    const h = harness({ "10.1/a": [{ status: "rate-limited" }, { status: "rate-limited" }, { status: "ok", body: WORK_CLEAN }] });
    const waits = [];
    const out = await M.runCrossrefBatch(["10.1/a", "10.1/b"], { ...h, onWait: (ms) => waits.push(ms) });
    assert.deepEqual(waits, [20000, 40000]);
    assert.equal(out.results.size, 2);
    assert.equal(out.stopped, "");
    assert.equal(h.calls.filter((c) => c.doi === "10.1/a").length, 3);
  });

  it("stops after three backoffs and keeps what it already has", async () => {
    const h = harness({ "10.1/b": { status: "rate-limited" } });
    const out = await M.runCrossrefBatch(["10.1/a", "10.1/b", "10.1/c"], h);
    assert.equal(out.stopped, "rate-limited");
    assert.deepEqual([...out.results.keys()], ["10.1/a"]);
    assert.equal(h.calls.some((c) => c.doi === "10.1/c"), false);
  });

  it("stops when the user cancels, including during a wait", async () => {
    const h = harness({});
    let cancel = false;
    const out = await M.runCrossrefBatch(["10.1/a", "10.1/b", "10.1/c"], { ...h, shouldCancel: () => cancel, onProgress: (i) => { if (i === 1) cancel = true; } });
    assert.equal(out.stopped, "cancelled");
    assert.equal(out.results.size, 1);

    const h2 = harness({ "10.1/a": { status: "rate-limited" } });
    let c2 = false;
    const out2 = await M.runCrossrefBatch(["10.1/a", "10.1/b"], { ...h2, shouldCancel: () => c2, onWait: () => { c2 = true; } });
    assert.equal(out2.stopped, "cancelled");
    assert.equal(h2.calls.length, 1);
  });

  it("stops after five errors in a row", async () => {
    const dois = Array.from({ length: 8 }, (_, i) => `10.1/e${i}`);
    const script = Object.fromEntries(dois.map((d) => [d, { status: "error", message: "network" }]));
    const h = harness(script);
    const out = await M.runCrossrefBatch(dois, h);
    assert.equal(out.stopped, "errors");
    assert.equal(h.calls.length, 5);
  });
});

describe("findTorturedPhrase", () => {
  const phrases = ["counterfeit consciousness", "profound learning"];
  it("matches case-insensitively in the title or abstract", () => {
    assert.equal(M.findTorturedPhrase({ title: "Counterfeit Consciousness for traffic signs", snippet: "" }, phrases), "counterfeit consciousness");
    assert.equal(M.findTorturedPhrase({ title: "Networks", abstract: "We apply profound learning to the task at hand." }, phrases), "profound learning");
  });
  it("returns nothing for clean text, a short text or no list", () => {
    assert.equal(M.findTorturedPhrase({ title: "Deep learning for traffic signs" }, phrases), "");
    assert.equal(M.findTorturedPhrase({ title: "Short" }, phrases), "");
    assert.equal(M.findTorturedPhrase({ title: "Counterfeit consciousness in text" }, null), "");
  });
});

describe("classifyPaper", () => {
  const bundled = { built: "2026-02-06", source: "Retraction Watch export", count: 1000 };
  const is = (doi) => doi === "10.1000/retracted.1" || doi === "10.1000/falsealarm.1";
  const ctx = { isRetractedDoi: is, bundled, phrases: ["counterfeit consciousness"] };

  it("merges a bundled match and a Crossref retraction into one row with two sources", () => {
    const entry = M.parseCrossrefWork(WORK_RETRACTED, NOW);
    const rows = M.classifyPaper({ key: "k1", title: "T", doi: "10.1000/retracted.1" }, entry, ctx);
    assert.equal(rows.length, 1);
    assert.equal(rows[0].kind, "retracted");
    assert.deepEqual(rows[0].sources.map((s) => s.type), ["crossref", "bundled"]);
    assert.equal(rows[0].sources[1].unconfirmed, false);
    assert.equal(rows[0].sources[0].noticeDoi, "10.1000/notice.r1");
  });

  it("flags a bundled match that Crossref does not confirm as possibly false", () => {
    const entry = M.parseCrossrefWork(WORK_CLEAN, NOW);
    const rows = M.classifyPaper({ key: "k2", title: "T", doi: "10.1000/falsealarm.1" }, entry, ctx);
    assert.equal(rows[0].sources[0].unconfirmed, true);
    assert.match(M.describeSource(rows[0].sources[0]), /may be a false alarm/);
  });

  it("a bundled match with no Crossref answer is not marked unconfirmed", () => {
    const rows = M.classifyPaper({ key: "k3", title: "T", doi: "10.1000/retracted.1" }, undefined, ctx);
    assert.equal(rows[0].sources[0].unconfirmed, false);
  });

  it("keeps a correction separate from a retraction", () => {
    const entry = M.parseCrossrefWork(WORK_CORRECTED, NOW);
    const rows = M.classifyPaper({ key: "k4", title: "T", doi: "10.1000/corrected.1" }, entry, ctx);
    assert.deepEqual(rows.map((r) => r.kind), ["corrected"]);
  });

  it("returns concern and withdrawn in severity order", () => {
    const entry = M.parseCrossrefWork(WORK_EOC_WITHDRAWN, NOW);
    const rows = M.classifyPaper({ key: "k5", title: "T", doi: "10.1000/x" }, entry, { bundled, isRetractedDoi: () => false });
    assert.deepEqual(rows.map((r) => r.kind), ["withdrawn", "concern"]);
  });

  it("labels a record that is itself a notice, not as retracted", () => {
    const entry = M.parseCrossrefWork(WORK_IS_NOTICE, NOW);
    const rows = M.classifyPaper({ key: "k6", title: "T", doi: "10.1000/notice.of.other" }, entry, ctx);
    assert.deepEqual(rows.map((r) => r.kind), ["notice"]);
    assert.equal(rows[0].sources[0].noticeFor, "10.1000/other.paper");
  });

  it("checks a paper without a DOI against the phrase list only", () => {
    const rows = M.classifyPaper({ key: "k7", title: "Counterfeit consciousness for sensors" }, null, ctx);
    assert.deepEqual(rows.map((r) => r.kind), ["phrase"]);
    assert.equal(rows[0].doi, "");
  });

  it("returns nothing for a clean paper", () => {
    assert.deepEqual(M.classifyPaper({ key: "k8", title: "A clean paper about nothing in particular", doi: "10.1000/clean.1" }, M.parseCrossrefWork(WORK_CLEAN, NOW), ctx), []);
  });
});

function sample() {
  const papers = {
    p1: { key: "p1", title: "Retracted study", doi: "10.1000/retracted.1" },
    p2: { key: "p2", title: "Corrected study", doi: "10.1000/corrected.1" },
    p3: { key: "p3", title: "Clean study with a long enough title", doi: "10.1000/clean.1" },
    p4: { key: "p4", title: "Counterfeit consciousness for sensors" },
    p5: { key: "p5", title: "Never asked", doi: "10.1000/never.1" }
  };
  const cache = {
    "10.1000/retracted.1": M.parseCrossrefWork(WORK_RETRACTED, NOW),
    "10.1000/corrected.1": M.parseCrossrefWork(WORK_CORRECTED, NOW),
    "10.1000/clean.1": M.parseCrossrefWork(WORK_CLEAN, NOW)
  };
  return { papers, cache };
}
const BUNDLE = { built: "2026-02-06", source: "Retraction Watch export", count: 5 };
const build = (extra = {}, now = NOW) => {
  const { papers, cache } = sample();
  return M.buildReport({ papers, cache, isRetractedDoi: (d) => d === "10.1000/retracted.1", bundled: BUNDLE, phrases: ["counterfeit consciousness"], now, ...extra });
};

describe("buildReport", () => {
  it("lists findings by severity and counts what was and was not checked", () => {
    const r = build();
    assert.deepEqual(r.rows.map((x) => [x.key, x.kind]), [["p1", "retracted"], ["p2", "corrected"], ["p4", "phrase"]]);
    assert.equal(r.papers, 5);
    assert.equal(r.withDoi, 4);
    assert.equal(r.withoutDoi, 1);
    assert.equal(r.crossrefNotAsked, 1);
    assert.equal(r.flaggedPapers, 3);
    assert.equal(r.counts.retracted, 1);
    assert.equal(r.counts.corrected, 1);
    assert.equal(r.bundled.built, "2026-02-06");
    assert.equal(r.at, "2026-12-18T12:00:00.000Z");
  });
  it("counts stale answers and not-found DOIs", () => {
    const { papers, cache } = sample();
    cache["10.1000/clean.1"] = { at: NOW - 45 * DAY, status: "ok", notices: [], noticeFor: [] };
    cache["10.1000/never.1"] = { at: NOW, status: "not-found", notices: [], noticeFor: [] };
    const r = M.buildReport({ papers, cache, isRetractedDoi: () => false, bundled: BUNDLE, phrases: null, now: NOW });
    assert.equal(r.crossrefStale, 1);
    assert.equal(r.crossrefNotFound, 1);
    assert.equal(r.crossrefNotAsked, 0);
    assert.equal(r.phrasesChecked, false);
    assert.equal(r.rows.some((x) => x.kind === "phrase"), false);
  });
  it("works when the bundled list could not be loaded", () => {
    const r = build({ isRetractedDoi: null, bundled: null });
    assert.equal(r.bundled, null);
    assert.deepEqual(r.rows.map((x) => x.kind), ["retracted", "corrected", "phrase"]);
    assert.match(M.summaryLines(r).join(" "), /could not be loaded/);
  });
  it("truncates a very long list of findings and says so", () => {
    const papers = Object.fromEntries(Array.from({ length: M.MAX_ROWS_PER_REPORT + 5 }, (_, i) => [`k${i}`, { key: `k${i}`, title: `Counterfeit consciousness ${i}` }]));
    const r = M.buildReport({ papers, cache: {}, phrases: ["counterfeit consciousness"], now: NOW });
    assert.equal(r.rows.length, M.MAX_ROWS_PER_REPORT);
    assert.equal(r.truncated, true);
  });
});

describe("addReport", () => {
  it("keeps the newest ten, newest first", () => {
    let list = [];
    for (let i = 0; i < 12; i++) list = M.addReport(list, { id: String(i), at: new Date(NOW + i * DAY).toISOString(), rows: [] });
    assert.equal(list.length, 10);
    assert.equal(list[0].id, "11");
    assert.equal(list[9].id, "2");
  });
  it("replaces a report with the same id", () => {
    const a = { id: "x", at: new Date(NOW).toISOString(), rows: [1] };
    const b = { id: "x", at: new Date(NOW).toISOString(), rows: [2] };
    assert.deepEqual(M.addReport([a], b), [b]);
  });
});

describe("diffReports", () => {
  const prev = build({}, NOW - 6 * DAY);
  it("shows new, resolved and unchanged findings", () => {
    const { papers, cache } = sample();
    papers.p6 = { key: "p6", title: "Newly flagged", doi: "10.1000/ec.1" };
    cache["10.1000/ec.1"] = M.parseCrossrefWork(WORK_EOC_WITHDRAWN, NOW);
    delete papers.p4; // the phrase finding disappears because the paper left the library
    papers.p2.title = "Corrected study";
    cache["10.1000/corrected.1"] = M.parseCrossrefWork(WORK_CLEAN, NOW); // no longer listed
    const cur = M.buildReport({ papers, cache, isRetractedDoi: (d) => d === "10.1000/retracted.1", bundled: BUNDLE, phrases: [], now: NOW });
    const d = M.diffReports(prev, cur, new Set(Object.keys(papers)));
    assert.deepEqual(d.added.map((r) => r.kind).sort(), ["concern", "withdrawn"]);
    assert.deepEqual(d.resolved.map((r) => r.key), ["p2"]);
    assert.equal(d.removedFromLibrary, 1);
    assert.equal(d.unchanged, 1);
  });
  it("describes the change in words, with the date of the earlier report", () => {
    const { papers, cache } = sample();
    papers.p6 = { key: "p6", title: "Newly flagged", doi: "10.1000/ec.1" };
    cache["10.1000/ec.1"] = M.parseCrossrefWork({ message: { "updated-by": [{ DOI: "10.1000/n.1", type: "retraction" }] } }, NOW);
    const cur = M.buildReport({ papers, cache, isRetractedDoi: (d) => d === "10.1000/retracted.1", bundled: BUNDLE, phrases: ["counterfeit consciousness"], now: NOW });
    const text = M.describeDiff(M.diffReports(prev, cur), NOW);
    assert.match(text, /^New since 12 Dec: 1\./);
  });
  it("warns when the earlier report did not cover every DOI", () => {
    const text = M.describeDiff(M.diffReports(prev, build()), NOW);
    assert.match(text, /did not cover every DOI/);
  });
  it("no earlier report: says so", () => {
    assert.equal(M.diffReports(null, build()), null);
    assert.match(M.describeDiff(null), /first saved report/);
  });
  it("shows the year for a report from another year", () => {
    assert.equal(M.shortDate("2025-12-12T12:00:00Z", NOW), "12 Dec 2025");
    assert.equal(M.shortDate("garbage", NOW), "");
  });
});

describe("export", () => {
  const report = build();
  it("CSV has a header, one line per source, quotes commas and guards formulas", () => {
    const csv = M.reportToCsv(report, NOW);
    assert.ok(csv.startsWith("\uFEFFPaper,DOI,Found,Source"));
    const lines = csv.trim().split("\r\n");
    assert.equal(lines.length, 1 + 3 + 1); // header + p1 (crossref + bundled) + p2 + p4 = header + 4 lines
    assert.match(csv, /https:\/\/doi\.org\/10\.1000\/notice\.r1/);
    const formula = M.reportToCsv({ ...report, rows: [{ key: "x", title: "=SUM(A1)", doi: "", kind: "phrase", sources: [{ type: "phrase", phrase: "a, b" }] }] }, NOW);
    assert.match(formula, /'=SUM\(A1\)/);
    assert.match(formula, /"Phrase ""a, b"" /);
  });
  it("Markdown has a table with linked notice DOIs and does not call anything fraudulent", () => {
    const md = M.reportToMarkdown(report, null, NOW);
    assert.match(md, /^# Library integrity check, 2026-12-18/);
    assert.match(md, /\| Paper \| Found \| Source \| Notice \|/);
    assert.match(md, /\[10\.1000\/notice\.r1\]\(https:\/\/doi\.org\/10\.1000\/notice\.r1\)/);
    assert.doesNotMatch(md, /fraud/i);
    assert.match(md, /a correction is not a retraction/);
  });
  it("Markdown escapes pipes in a title and includes the diff sentence", () => {
    const r = { ...report, rows: [{ key: "x", title: "A | B", doi: "10.1000/x", kind: "corrected", sources: [{ type: "crossref", noticeDoi: "10.1000/e.1", noticeDate: "2024-01-02", noticeType: "correction" }] }] };
    const md = M.reportToMarkdown(r, M.diffReports(build({}, NOW - 6 * DAY), r), NOW);
    assert.match(md, /A \\\| B/);
    assert.match(md, /New since 12 Dec/);
  });
  it("says what it did not check", () => {
    const text = M.summaryLines(report).join("\n");
    assert.match(text, /without a DOI were checked against the bundled data only/);
    assert.match(text, /not been asked yet/);
    assert.match(text, /at most 300 DOIs/);
  });
  it("describes sources in plain words", () => {
    assert.match(M.describeSource({ type: "bundled", built: "2026-02-06" }), /Found in the bundled retraction list \(built 2026-02-06\)/);
    assert.match(M.describeSource({ type: "crossref", noticeDoi: "10.1/n", noticeDate: "2024-03-09", noticeType: "retraction", via: "retraction-watch" }, NOW), /Found in Crossref; notice 10\.1\/n, 9 Mar 2024; type retraction; via retraction-watch/);
  });
});

describe("noticeDateText", () => {
  it("reads a date as written, without a time zone shift", () => {
    assert.equal(M.noticeDateText("2024-03-09"), "9 Mar 2024");
    assert.equal(M.noticeDateText("2023-11"), "Nov 2023");
    assert.equal(M.noticeDateText("2025"), "2025");
    assert.equal(M.noticeDateText(""), "");
  });
});

describe("describeDiff same day", () => {
  it("does not repeat today's date as the earlier date", () => {
    const earlier = build({}, NOW - 3600 * 1000);
    assert.match(M.describeDiff(M.diffReports(earlier, build()), NOW), /^New since the earlier report today: 0\./);
  });
});
