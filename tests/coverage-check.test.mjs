import { describe, it } from "node:test";
import assert from "node:assert/strict";

const C = await import("../src/common/coverage-check.js");
const {
  normalizeTitle, normalizeDoi, queryKey, parseKnownPapers, buildMatcher, matchRow, createCheck, deleteCheck,
  setActive, renameCheck, resetResults, recordPage, coverageRows, summarize, compareQueries, formatPages,
  toCsv, toMarkdown, normalizeState, emptyState, checkLabel,
  MAX_PAPERS, MAX_CHECKS, MAX_QUERIES, MAX_PAGES_PER_QUERY,
} = C;

const T1 = "Deep learning for phishing email detection: a systematic review";
const T2 = "Müller's Étude on Cognitive Load & Memory";
const T3 = "Attention is all you need";

function check(text, now = new Date("2026-12-18T10:00:00Z")) {
  const { papers } = parseKnownPapers(text);
  const r = createCheck(emptyState(), { papers, now });
  assert.ok(r.check, r.error);
  return r.check;
}
const rowsFrom = (titles, start = 1) => titles.map((t, i) => (typeof t === "string" ? { title: t, rank: start + i } : { ...t, rank: start + i }));

describe("normalizing", () => {
  it("folds case, accents, punctuation and ampersands", () => {
    assert.equal(normalizeTitle(T2), "muller s etude on cognitive load and memory");
    assert.equal(normalizeTitle("Straße & Ørsted: ŁÓDŹ!"), normalizeTitle("Strasse and Orsted lodz"));
  });
  it("reads DOIs from URLs and prefixes, lower-cased", () => {
    assert.equal(normalizeDoi("https://doi.org/10.1145/3292500.3330701"), "10.1145/3292500.3330701");
    assert.equal(normalizeDoi("DOI: 10.1000/ABC.def."), "10.1000/abc.def");
    assert.equal(normalizeDoi("no doi here"), "");
  });
  it("keys a query without caring about spacing, but keeps case (Scholar reads OR, not or, as an operator)", () => {
    assert.equal(queryKey("  phishing   detection "), queryKey("phishing detection"));
    assert.notEqual(queryKey("a OR b"), queryKey("a or b"));
    assert.equal(queryKey(""), "");
  });
});

describe("parsing the pasted list", () => {
  it("reads one DOI, DOI URL or title per line, skipping blanks and numbering", () => {
    const r = parseKnownPapers([
      "10.1145/3292500.3330701",
      "",
      "https://doi.org/10.1000/xyz123",
      "1. Attention is all you need",
      "[2] A study of things (2019)",
    ].join("\n"));
    assert.equal(r.format, "lines");
    assert.deepEqual(r.papers.map((p) => [p.doi, p.title, p.year]), [
      ["10.1145/3292500.3330701", "", ""],
      ["10.1000/xyz123", "", ""],
      ["", "Attention is all you need", ""],
      ["", "A study of things", "2019"],
    ]);
    assert.deepEqual(r.papers.map((p) => p.id), ["p1", "p2", "p3", "p4"]);
  });
  it("keeps the title when a line has a quoted title and a DOI", () => {
    const r = parseKnownPapers('Smith, J. (2020). "Phishing at scale," J. Sec. 3(2). doi:10.5555/AbC.1');
    assert.equal(r.papers[0].title, "Phishing at scale");
    assert.equal(r.papers[0].doi, "10.5555/abc.1");
  });
  it("reads BibTeX", () => {
    const r = parseKnownPapers("@article{a, title={{Graph {N}eural Networks}}, doi={10.1001/ABC}, year={2021}}\n@book{b, title={Plain Book}}");
    assert.equal(r.format, "bibtex");
    assert.deepEqual(r.papers.map((p) => [p.title, p.doi, p.year]), [["Graph Neural Networks", "10.1001/abc", "2021"], ["Plain Book", "", ""]]);
  });
  it("keeps DOI and title lines pasted next to BibTeX or RIS entries", () => {
    const bib = parseKnownPapers(["10.1000/first.one", "@article{a,", "  title={Entry in a file},", "  author={Doe, J.}", "}", "A loose title line about caching", "% a comment"].join("\n"));
    assert.equal(bib.format, "bibtex");
    assert.deepEqual(bib.papers.map((p) => [p.title, p.doi]).sort(), [["", "10.1000/first.one"], ["A loose title line about caching", ""], ["Entry in a file", ""]].sort());
    const ris = parseKnownPapers("10.1000/before.ris\nTY  - JOUR\nTI  - A RIS paper\nER  - \nPlain title after the entry");
    assert.deepEqual(ris.papers.map((p) => p.title || p.doi).sort(), ["10.1000/before.ris", "A RIS paper", "Plain title after the entry"].sort());
  });
  it("reads RIS", () => {
    const r = parseKnownPapers("TY  - JOUR\nTI  - A RIS paper\nDO  - 10.1009/ris.1\nPY  - 2018\nER  - \n");
    assert.equal(r.format, "ris");
    assert.equal(r.papers[0].doi, "10.1009/ris.1");
    assert.equal(r.papers[0].year, "2018");
  });
  it("drops repeats by DOI or by title, and keeps a DOI that only one copy had", () => {
    const r = parseKnownPapers([T3, "10.1001/aaa", "ATTENTION is all you need!", "https://doi.org/10.1001/AAA", "Title X 10.1007/x"].join("\n"));
    assert.equal(r.papers.length, 3);
    assert.equal(r.duplicates, 2);
    const r2 = parseKnownPapers(`${T3}\n${T3} 10.1002/new`);
    assert.equal(r2.papers.length, 1);
    assert.equal(r2.papers[0].doi, "10.1002/new");
  });
  it("caps the list at 50 papers and says so", () => {
    const text = Array.from({ length: 60 }, (_, i) => `Distinct paper number ${i} about topic ${i * 7}`).join("\n");
    const r = parseKnownPapers(text);
    assert.equal(r.papers.length, MAX_PAPERS);
    assert.equal(r.total, 60);
    assert.equal(r.truncated, true);
  });
  it("returns an empty list for empty input", () => {
    assert.equal(parseKnownPapers("   \n \n").papers.length, 0);
    assert.equal(parseKnownPapers(undefined).papers.length, 0);
  });
});

describe("matching a result row", () => {
  const papers = parseKnownPapers([T1, T2, T3, "10.5555/only.doi", "Part I of a long series on caching"].join("\n")).papers;
  const m = buildMatcher(papers);
  const id = (title) => papers.find((p) => p.title === title).id;

  it("matches by DOI first, even when the title differs", () => {
    const r = matchRow(m, { title: "Something unrelated", doi: "https://doi.org/10.5555/ONLY.DOI" });
    assert.deepEqual(r, { paperId: "p4", kind: "exact", via: "doi" });
  });
  it("matches an identical title ignoring case, punctuation and diacritics", () => {
    assert.deepEqual(matchRow(m, { title: "MULLER'S ETUDE ON COGNITIVE LOAD AND MEMORY" }), { paperId: id(T2), kind: "exact", via: "title" });
    assert.equal(matchRow(m, { title: "attention is all you need." }).kind, "exact");
  });
  it("calls a title that differs by one word a possible match", () => {
    const r = matchRow(m, { title: "Deep learning for phishing email detection: a systematic literature review" });
    assert.equal(r.kind, "possible");
    assert.equal(r.paperId, id(T1));
  });
  it("does not match near-miss titles", () => {
    assert.equal(matchRow(m, { title: "Deep learning for phishing email detection" }), null);
    assert.equal(matchRow(m, { title: "Attention is all you want" }), null);
    assert.equal(matchRow(m, { title: "Deep learning for spam email detection: a narrative review" }), null);
    assert.equal(matchRow(m, { title: "Phishing" }), null);
  });
  it("does not match a different part of a numbered series", () => {
    assert.equal(matchRow(m, { title: "Part II of a long series on caching" }), null);
    assert.equal(matchRow(m, { title: "Part I of a long series on caching" }).kind, "exact");
  });
  it("never loosely matches short titles", () => {
    const short = buildMatcher(parseKnownPapers("Neural nets").papers);
    assert.equal(matchRow(short, { title: "Neural net" }), null);
    assert.equal(matchRow(short, { title: "Neural nets" }).kind, "exact");
  });
  it("does not use a fuzzy match when both sides have a DOI and they differ", () => {
    const mm = buildMatcher([{ id: "p1", title: T1, doi: "10.1001/aaa", year: "" }]);
    assert.equal(matchRow(mm, { title: "Deep learning for phishing email detection: a systematic literature review", doi: "10.1002/bbb" }), null);
    assert.equal(matchRow(mm, { title: "Deep learning for phishing email detection: a systematic literature review" }).kind, "possible");
  });
  it("downgrades an identical title to possible when the years are far apart", () => {
    const mm = buildMatcher([{ id: "p1", title: T3, doi: "", year: "2017" }]);
    assert.equal(matchRow(mm, { title: T3, year: "2018" }).kind, "exact");
    assert.equal(matchRow(mm, { title: T3, year: "2009" }).kind, "possible");
  });
  it("matches a title Scholar cut off with an ellipsis as a possible match", () => {
    const r = matchRow(m, { title: "Deep learning for phishing email detection: a …" });
    assert.equal(r.kind, "possible");
    assert.equal(r.via, "cut-off title");
    assert.equal(matchRow(m, { title: "Deep learning for …" }), null);
  });
  it("ignores rows with no title and no DOI", () => {
    assert.equal(matchRow(m, {}), null);
    assert.equal(matchRow(m, { title: "" }), null);
  });
});

describe("accumulating results", () => {
  it("records a found paper with its query, page and rank", () => {
    const c = check([T1, T3, "Missing paper about nothing in particular"].join("\n"));
    const { check: c2, added } = recordPage(c, { query: "phishing detection", rows: rowsFrom(["x", "y", T3, T1]) });
    assert.equal(added, 2);
    const rows = coverageRows(c2);
    assert.deepEqual(rows.map((r) => r.status), ["found", "found", "missing"]);
    assert.deepEqual([rows[1].best.query, rows[1].best.page, rows[1].best.rank], ["phishing detection", 1, 3]);
    assert.equal(rows[0].best.rank, 4);
  });
  it("works out the page from the rank and the page size", () => {
    const c = check(T3);
    const a = recordPage(c, { query: "q one", rows: rowsFrom([T3], 23) }).check;
    assert.equal(coverageRows(a)[0].best.page, 3);
    const b = recordPage(c, { query: "q one", perPage: 20, rows: rowsFrom([T3], 23) }).check;
    assert.equal(coverageRows(b)[0].best.page, 2);
  });
  it("keeps the best hit and does not change when the same page is read again", () => {
    const c = check(T3);
    let r = recordPage(c, { query: "q", rows: rowsFrom([T3], 14) });
    r = recordPage(r.check, { query: "q  ", rows: rowsFrom([T3], 3) });
    assert.equal(coverageRows(r.check)[0].best.rank, 3);
    const again = recordPage(r.check, { query: "q", rows: rowsFrom([T3], 3) });
    assert.equal(again.added, 0);
    assert.deepEqual(again.check.hits, r.check.hits);
    assert.equal(r.check.queries.length, 1);
  });
  it("prefers an exact match over a possible one, whatever the rank", () => {
    const c = check(T1);
    const near = "Deep learning for phishing email detection: a systematic literature review";
    let r = recordPage(c, { query: "q", rows: rowsFrom([near], 1) });
    assert.equal(coverageRows(r.check)[0].status, "possible");
    r = recordPage(r.check, { query: "q", rows: rowsFrom([T1], 15) });
    const row = coverageRows(r.check)[0];
    assert.equal(row.status, "found");
    assert.equal(row.best.rank, 15);
  });
  it("tracks the pages opened per query", () => {
    let c = check(T3);
    c = recordPage(c, { query: "q", rows: rowsFrom(["a", "b"], 1) }).check;
    c = recordPage(c, { query: "q", rows: rowsFrom(["a", "b"], 21) }).check;
    c = recordPage(c, { query: "q", rows: rowsFrom(["a", "b"], 11) }).check;
    assert.deepEqual(c.queries[0].pages, [1, 2, 3]);
  });
  it("does not change the input check", () => {
    const c = check(T3);
    const snapshot = JSON.stringify(c);
    recordPage(c, { query: "q", rows: rowsFrom([T3]) });
    assert.equal(JSON.stringify(c), snapshot);
  });
  it("ignores a page with no query or no rows", () => {
    const c = check(T3);
    assert.equal(recordPage(c, { query: "", rows: rowsFrom([T3]) }).check, c);
    assert.equal(recordPage(c, { query: "q", rows: [] }).check, c);
  });
  it("stops taking new queries at the cap and says so", () => {
    let c = check(T3);
    for (let i = 0; i < MAX_QUERIES; i++) c = recordPage(c, { query: `query ${i}`, rows: rowsFrom(["a"]) }).check;
    const r = recordPage(c, { query: "one too many", rows: rowsFrom([T3]) });
    assert.equal(r.ignored, true);
    assert.equal(r.check.queries.length, MAX_QUERIES);
    assert.equal(coverageRows(r.check)[0].status, "missing");
  });
  it("caps the pages kept per query", () => {
    let c = check(T3);
    const rows = Array.from({ length: (MAX_PAGES_PER_QUERY + 20) * 10 }, (_, i) => ({ title: "x", rank: i + 1 }));
    c = recordPage(c, { query: "q", rows }).check;
    assert.equal(c.queries[0].pages.length, MAX_PAGES_PER_QUERY);
  });
});

describe("summary and wording", () => {
  it("formats page lists", () => {
    assert.equal(formatPages([2]), "page 2");
    assert.equal(formatPages([3, 1, 2]), "pages 1-3");
    assert.equal(formatPages([1, 2, 3, 5, 7, 8]), "pages 1-3, 5, 7-8");
    assert.equal(formatPages([]), "no pages");
  });
  it("says how much it saw, and only that", () => {
    const text = Array.from({ length: 4 }, (_, i) => `Known paper number ${i} on a distinct subject ${i}`).join("\n");
    let c = check(text);
    assert.match(summarize(c).headline, /^No result pages opened yet/);
    c = recordPage(c, { query: "q", rows: rowsFrom(["Known paper number 0 on a distinct subject 0", "Known paper number 1 on a distinct subject 1"], 1) }).check;
    c = recordPage(c, { query: "q", rows: rowsFrom(["zzz"], 21) }).check;
    const s = summarize(c);
    assert.equal(s.headline, "Found 2 of 4 on the pages you opened (pages 1, 3).");
    assert.deepEqual([s.found, s.possible, s.missing, s.total], [2, 0, 2, 4]);
  });
  it("counts possible matches separately from found ones", () => {
    const c = recordPage(check(T1), { query: "q", rows: rowsFrom(["Deep learning for phishing email detection: a systematic literature review"]) }).check;
    const s = summarize(c);
    assert.deepEqual([s.found, s.possible], [0, 1]);
    assert.equal(s.headline, "Found 0 of 1 on the pages you opened (page 1). 1 more is a possible match to check.");
  });
  it("summarizes several queries by count", () => {
    let c = check(T3);
    c = recordPage(c, { query: "a b", rows: rowsFrom([T3]) }).check;
    c = recordPage(c, { query: "c d", rows: rowsFrom(["x"]) }).check;
    assert.match(summarize(c).headline, /Found 1 of 1 on the pages you opened \(2 queries, 2 pages\)\./);
  });
});

describe("comparing queries", () => {
  it("lists what each query found and the other did not", () => {
    const text = ["Alpha paper on first things in the field", "Beta paper on second things in the field", "Gamma paper on third things in the field", "Delta paper on fourth things in the field"].join("\n");
    let c = check(text);
    c = recordPage(c, { query: "query one", rows: rowsFrom(["Alpha paper on first things in the field", "Beta paper on second things in the field"]) }).check;
    c = recordPage(c, { query: "query two", rows: rowsFrom(["Beta paper on second things in the field", "Gamma paper on third things in the field"]) }).check;
    const cmp = compareQueries(c, queryKey(" query one"), queryKey("query   two"));
    assert.deepEqual(cmp.onlyA.map((x) => x.paper.id), ["p1"]);
    assert.deepEqual(cmp.onlyB.map((x) => x.paper.id), ["p3"]);
    assert.deepEqual(cmp.both.map((x) => x.paper.id), ["p2"]);
    assert.deepEqual(cmp.neither.map((x) => x.paper.id), ["p4"]);
    assert.equal(cmp.a.q, "query one");
  });
  it("marks a possible match in the comparison", () => {
    let c = check(T1);
    c = recordPage(c, { query: "one", rows: rowsFrom(["Deep learning for phishing email detection: a systematic literature review"]) }).check;
    c = recordPage(c, { query: "two", rows: rowsFrom([T1]) }).check;
    const cmp = compareQueries(c, "one", "two");
    assert.deepEqual([cmp.both[0].kindA, cmp.both[0].kindB], ["possible", "exact"]);
  });
});

describe("storage state", () => {
  it("adds checks up to the cap and makes the new one active", () => {
    let s = emptyState();
    for (let i = 0; i < MAX_CHECKS; i++) {
      const r = createCheck(s, { papers: [{ title: `Paper ${i} with a title` }], now: new Date(1_800_000_000_000) });
      assert.ok(r.check);
      s = r.state;
    }
    assert.equal(new Set(s.checks.map((c) => c.id)).size, MAX_CHECKS);
    const over = createCheck(s, { papers: [{ title: "One more" }] });
    assert.match(over.error, /20 checks/);
    assert.equal(over.state.checks.length, MAX_CHECKS);
    assert.equal(s.activeId, s.checks[MAX_CHECKS - 1].id);
  });
  it("refuses an empty list and caps papers at 50", () => {
    assert.ok(createCheck(emptyState(), { papers: [] }).error);
    const many = Array.from({ length: 70 }, (_, i) => ({ title: `Paper ${i}` }));
    assert.equal(createCheck(emptyState(), { papers: many }).check.papers.length, MAX_PAPERS);
  });
  it("deletes, activates, renames and resets", () => {
    let s = createCheck(emptyState(), { papers: [{ title: "A first paper" }] }).state;
    s = createCheck(s, { papers: [{ title: "A second paper" }], now: new Date("2027-01-01") }).state;
    const [a, b] = s.checks.map((c) => c.id);
    assert.equal(s.activeId, b);
    s = setActive(s, a);
    assert.equal(s.activeId, a);
    assert.equal(setActive(s, "nope").activeId, "");
    s = renameCheck(s, a, "  My   review ");
    assert.equal(s.checks[0].name, "My review");
    s = { ...s, checks: s.checks.map((c) => (c.id === a ? recordPage(c, { query: "q", rows: rowsFrom(["A first paper"]) }).check : c)) };
    assert.equal(s.checks[0].hits.length, 1);
    s = resetResults(s, a);
    assert.deepEqual([s.checks[0].hits.length, s.checks[0].queries.length, s.checks[0].papers.length], [0, 0, 1]);
    s = deleteCheck(s, a);
    assert.deepEqual(s.checks.map((c) => c.id), [b]);
    assert.equal(s.activeId, "");
  });
  it("repairs bad stored data instead of trusting it", () => {
    const good = createCheck(emptyState(), { papers: [{ title: "A good paper" }] }).check;
    const s = normalizeState({
      activeId: "gone",
      checks: [
        good,
        null,
        { id: "x", papers: [] },
        { ...good, id: "y", hits: [{ paperId: "zzz", queryKey: "q", kind: "exact", page: 1, rank: 1 }], queries: [{ key: "q", q: "q", pages: [1, -2, "a", 1] }] },
      ],
    });
    assert.deepEqual(s.checks.map((c) => c.id), [good.id, "y"]);
    assert.equal(s.activeId, "");
    assert.deepEqual(s.checks[1].hits, []);
    assert.deepEqual(s.checks[1].queries[0].pages, [1]);
    assert.deepEqual(normalizeState("junk"), emptyState());
  });
  it("labels a check by name or by its first paper", () => {
    const c = check(T1);
    assert.match(checkLabel(c), /^1 paper, starting "Deep learning for phishing email detecti\.\.\."$/);
    assert.equal(checkLabel({ ...c, name: "Review A" }), "Review A");
  });
});

describe("export", () => {
  const text = [T1, "10.5555/only.doi", 'A title, with "quotes" and a comma in it'].join("\n");
  let c = check(text);
  c = recordPage(c, { query: "phishing, detection", rows: rowsFrom(["x", T1]) }).check;
  c = recordPage(c, { query: "phishing email", rows: rowsFrom(["10.5555/only.doi"].map(() => ({ title: "Unrelated", doi: "10.5555/only.doi" }))) }).check;

  it("writes a CSV with a header, quoting and CRLF", () => {
    const csv = toCsv(c);
    const lines = csv.replace(/^\uFEFF/, "").split("\r\n");
    assert.equal(lines[0], "Known paper,DOI,Year,Status,Best query,Page,Rank,Matched by,Result title,Found by queries");
    assert.match(lines[1], /^Deep learning for phishing email detection: a systematic review,,,Found,"phishing, detection",1,2,title,,"phishing, detection"$/);
    assert.match(lines[2], /^\(DOI only\),10\.5555\/only\.doi,,Found,phishing email,1,1,doi,,phishing email$/);
    assert.match(lines[3], /^"A title, with ""quotes"" and a comma in it",,,Not found yet,,,,,,$/);
    assert.ok(csv.startsWith("\uFEFF"));
  });
  it("guards spreadsheet formulas in titles", () => {
    const f = check("=HYPERLINK(\"http://x\") and a long title here");
    assert.match(toCsv(f), /\r\n"?'=HYPERLINK/);
  });
  it("writes Markdown with the headline, the queries and an honest note", () => {
    const md = toMarkdown({ ...c, name: "Phishing review" }, { date: new Date("2026-12-18T00:00:00Z") });
    assert.match(md, /^# Search coverage check: Phishing review\n/);
    assert.match(md, /Date: 2026-12-18/);
    assert.match(md, /Found 2 of 3 on the pages you opened \(2 queries, 2 pages\)\./);
    assert.match(md, /- `phishing, detection`: page 1/);
    assert.match(md, /covers only the result pages that were opened/);
    assert.match(md, /\| Known paper \| DOI \|/);
    assert.match(md, /\| A title, with "quotes" and a comma in it \|/);
  });
  it("escapes pipes in Markdown cells", () => {
    const p = check("A title with | a pipe in the middle of it");
    assert.match(toMarkdown(p), /A title with \\\| a pipe/);
  });
});
