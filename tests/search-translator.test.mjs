import { describe, it } from "node:test";
import assert from "node:assert/strict";

const S = await import("../src/common/search-translator.js");

const spec = (blocks, not, extra = {}) => ({ blocks, not: not || null, ...extra });
const B = (terms, scope = "tiab") => ({ terms, scope });
const get = (out, id) => out.results.find((r) => r.id === id);
const has = (r, re) => r.warnings.some((w) => re.test(w));

describe("term parsing", () => {
  it("splits on lines and semicolons, not commas", () => {
    assert.deepEqual(S.splitTerms("a; b\nc, d"), ["a", " b", "c, d"]);
  });
  it("reads quotes as a phrase request and straightens curly quotes", () => {
    const t = S.parseTerm("\u201Cmachine learning\u201D");
    assert.equal(t.quoted, true);
    assert.equal(t.text, "machine learning");
    assert.equal(t.phrase, true);
  });
  it("returns null for blanks", () => {
    assert.equal(S.parseTerm("   "), null);
    assert.equal(S.parseTerm('""'), null);
  });
  it("classifies wildcards", () => {
    assert.equal(S.wildcardKind("model*"), "end");
    assert.equal(S.wildcardKind("*ology"), "lead");
    assert.equal(S.wildcardKind("wom?n"), "inner");
    assert.equal(S.wildcardKind("behavio*r"), "inner");
    assert.equal(S.wildcardKind("cell* phone"), "end");
    assert.equal(S.wildcardKind("plain"), "none");
  });
});

describe("empty and invalid input", () => {
  it("ignores empty blocks and reports an empty search", () => {
    const out = S.translateSearch(spec([B(""), B("  \n ;")]));
    assert.equal(out.empty, true);
    for (const r of out.results) {
      assert.equal(r.query, "");
      assert.ok(r.warnings.length);
    }
  });
  it("skips empty blocks among filled ones", () => {
    const out = S.translateSearch(spec([B("a"), B(""), B("b")]));
    assert.equal(get(out, "plain").query, "a AND b");
  });
  it("does not throw on garbage", () => {
    assert.doesNotThrow(() => S.translateSearch(null));
    assert.doesNotThrow(() => S.translateSearch({ blocks: [null, 5, { terms: 7 }] }));
  });
  it("a NOT block alone produces no query", () => {
    const out = S.translateSearch(spec([], B("x")));
    assert.equal(out.empty, true);
    assert.equal(get(out, "pubmed").query, "");
  });
  it("removes duplicates ignoring case and says so", () => {
    const out = S.translateSearch(spec([B("Privacy\nprivacy\nPRIVACY")]));
    assert.equal(get(out, "plain").query, "Privacy");
    assert.ok(has(get(out, "plain"), /duplicate/));
  });
  it("caps blocks and terms", () => {
    const many = Array.from({ length: 150 }, (_, i) => `t${i}`);
    const out = S.translateSearch(spec([B(many)]));
    assert.ok(has(get(out, "plain"), /first 100 terms/));
    const blocks = Array.from({ length: 25 }, (_, i) => B(`b${i}`));
    const out2 = S.translateSearch(spec(blocks));
    assert.ok(has(get(out2, "plain"), /first 20 blocks/));
  });
});

describe("plain Boolean", () => {
  it("groups OR terms, joins blocks with AND, NOT with AND NOT", () => {
    const out = S.translateSearch(spec([B("cats; dogs"), B('"deep learning"; ai')], B("fish; bird")));
    assert.equal(get(out, "plain").query, '(cats OR dogs) AND ("deep learning" OR ai) AND NOT (fish OR bird)');
  });
  it("does not wrap a single term", () => {
    assert.equal(get(S.translateSearch(spec([B("cats"), B("dogs")], B("fish"))), "plain").query, "cats AND dogs AND NOT fish");
  });
  it("keeps truncation as typed", () => {
    assert.equal(get(S.translateSearch(spec([B("model*")])), "plain").query, "model*");
  });
  it("warns that title scope is not expressed", () => {
    assert.ok(has(get(S.translateSearch(spec([B("a", "title")])), "plain"), /title-only/));
  });
});

describe("PubMed", () => {
  it("tags every term and nests OR groups", () => {
    const out = S.translateSearch(spec([B('"machine learning"; neural network*'), B("privacy; confidential*")]));
    // "neural network*" is a phrase with truncation, so it is quoted and warned about.
    assert.equal(get(out, "pubmed").query, '("machine learning"[tiab] OR "neural network*"[tiab]) AND (privacy[tiab] OR confidential*[tiab])');
    assert.ok(has(get(out, "pubmed"), /quoted phrase/));
  });
  it("uses [ti] for title scope and NOT without AND", () => {
    const out = S.translateSearch(spec([B("bias", "title"), B("fairness; equity")], B("sports; football", "title")));
    assert.equal(get(out, "pubmed").query, 'bias[ti] AND (fairness[tiab] OR equity[tiab]) NOT (sports[ti] OR football[ti])');
  });
  it("quotes phrases and punctuated words but not plain truncation", () => {
    const q = get(S.translateSearch(spec([B("covid-19; sars*")])), "pubmed").query;
    assert.equal(q, '("covid-19"[tiab] OR sars*[tiab])');
  });
  it("quotes operator words", () => {
    assert.equal(get(S.translateSearch(spec([B("AND")])), "pubmed").query, '"AND"[tiab]');
    assert.equal(get(S.translateSearch(spec([B("or")])), "pubmed").query, '"or"[tiab]');
  });
  it("replaces brackets and parentheses and warns", () => {
    const r = get(S.translateSearch(spec([B("risk [ti] (a)")])), "pubmed");
    assert.equal(r.query, '"risk ti a"[tiab]');
    assert.ok(has(r, /syntax/));
  });
  it("warns about inner wildcards and ?", () => {
    const r = get(S.translateSearch(spec([B("wom?n; behavio*r")])), "pubmed");
    assert.ok(has(r, /only accepts \* at the end/));
    assert.ok(has(r, /single-character/));
  });
  it("warns that [tiab] leaves out keywords", () => {
    assert.ok(has(get(S.translateSearch(spec([B("a")])), "pubmed"), /keywords/));
    assert.ok(!has(get(S.translateSearch(spec([B("a", "title")])), "pubmed"), /keywords/));
  });
  it("drops a term with no letters left and says so", () => {
    const r = get(S.translateSearch(spec([B("(); real")])), "pubmed");
    assert.equal(r.query, "real[tiab]");
    assert.ok(has(r, /dropped/));
  });
});

describe("Scopus", () => {
  it("writes TITLE-ABS-KEY and TITLE with AND NOT", () => {
    const out = S.translateSearch(spec([B('"machine learning"; deep learn*'), B("trust", "title")], B("review")));
    assert.equal(
      get(out, "scopus").query,
      'TITLE-ABS-KEY("machine learning" OR "deep learn*") AND TITLE(trust) AND NOT TITLE-ABS-KEY(review)'
    );
  });
  it("warns about loose phrases and wildcards in phrases", () => {
    const r = get(S.translateSearch(spec([B('"deep learn*"')])), "scopus");
    assert.ok(has(r, /loose phrase/));
    assert.ok(has(r, /wildcard in the quoted term/));
  });
  it("uses braces for exact phrases when asked, and quotes when a wildcard is present", () => {
    const out = S.translateSearch(spec([B('"machine learning"; privacy; model*; "deep learn*"')], null, { scopusPhrase: "exact" }));
    assert.equal(get(out, "scopus").query, 'TITLE-ABS-KEY({machine learning} OR {privacy} OR model* OR "deep learn*")');
  });
  it("replaces braces and parentheses in terms", () => {
    const r = get(S.translateSearch(spec([B("a {b} (c)")])), "scopus");
    assert.equal(r.query, 'TITLE-ABS-KEY("a b c")');
    assert.ok(has(r, /syntax/));
  });
  it("quotes reserved words", () => {
    assert.equal(get(S.translateSearch(spec([B("near; AND")])), "scopus").query, 'TITLE-ABS-KEY("near" OR "AND")');
  });
  it("warns about a leading wildcard", () => {
    assert.ok(has(get(S.translateSearch(spec([B("*ology")])), "scopus"), /start of a word/));
  });
});

describe("Web of Science", () => {
  it("writes TS= and TI= with NOT", () => {
    const out = S.translateSearch(spec([B('"machine learning"; neural*'), B("trust", "title")], B("review; survey")));
    assert.equal(
      get(out, "wos").query,
      'TS=("machine learning" OR neural*) AND TI=(trust) NOT TS=(review OR survey)'
    );
  });
  it("keeps wildcards inside quotes without a warning", () => {
    const r = get(S.translateSearch(spec([B('"energy conserv*"')])), "wos");
    assert.equal(r.query, 'TS=("energy conserv*")');
  });
  it("warns that TS includes more than title and abstract", () => {
    assert.ok(has(get(S.translateSearch(spec([B("a")])), "wos"), /Keywords Plus/));
    assert.ok(!has(get(S.translateSearch(spec([B("a", "title")])), "wos"), /Keywords Plus/));
  });
  it("quotes hyphenated and reserved words and removes parentheses", () => {
    assert.equal(get(S.translateSearch(spec([B("e-learning; same; x(y)")])), "wos").query, 'TS=("e-learning" OR "same" OR "x y")');
  });
  it("warns about a leading wildcard", () => {
    assert.ok(has(get(S.translateSearch(spec([B("*ology")])), "wos"), /start of a word/));
  });
});

describe("Google Scholar", () => {
  it("writes OR in caps, phrases in quotes, minus for NOT, no parentheses", () => {
    const out = S.translateSearch(spec([B('"machine learning"; ai'), B("privacy")], B("survey; review")));
    const r = get(out, "scholar");
    assert.equal(r.query, '"machine learning" OR ai privacy -survey -review');
    assert.ok(has(r, /nested parentheses/));
    assert.ok(has(r, /full text/));
    assert.ok(has(r, /minus sign/));
  });
  it("uses allintitle: when every block is title scope", () => {
    const r = get(S.translateSearch(spec([B("bias", "title"), B("fairness", "title")], B("sport", "title"))), "scholar");
    assert.equal(r.query, "allintitle: bias fairness -sport");
    assert.deepEqual(r.alternates, []);
  });
  it("offers an intitle: version when allintitle meets OR", () => {
    const r = get(S.translateSearch(spec([B("bias; prejudice", "title"), B('"machine learning"', "title")])), "scholar");
    assert.equal(r.query, 'allintitle: bias OR prejudice "machine learning"');
    assert.equal(r.alternates.length, 1);
    assert.equal(r.alternates[0].query, 'intitle:bias OR intitle:prejudice intitle:"machine learning"');
    assert.ok(has(r, /allintitle/));
  });
  it("uses intitle: per term for mixed scopes, and -intitle: for a title NOT", () => {
    const r = get(S.translateSearch(spec([B("bias", "title"), B("fairness")], B("sport", "title"))), "scholar");
    assert.equal(r.query, "intitle:bias fairness -intitle:sport");
  });
  it("has no truncation: strips the star and warns, never inventing forms", () => {
    const r = get(S.translateSearch(spec([B("model*; network")])), "scholar");
    assert.equal(r.query, "model OR network");
    assert.ok(has(r, /no truncation/));
    assert.ok(!/models|modelling/.test(r.query));
  });
  it("uses only the variants the user typed", () => {
    const r = get(S.translateSearch(spec([B("model*; network")], null, { variants: "Model* = model | models; modelling\nother* = x" })), "scholar");
    assert.equal(r.query, "model OR models OR modelling OR network");
    assert.ok(!has(r, /no truncation/));
  });
  it("counts length and warns above 256 characters", () => {
    const long = Array.from({ length: 30 }, (_, i) => `termnumber${i}`).join("; ");
    const r = get(S.translateSearch(spec([B(long)])), "scholar");
    assert.ok(r.length > 256);
    assert.equal(r.length, r.query.length);
    assert.ok(has(r, /256/));
  });
  it("warns only above 256 characters", () => {
    const a = "a".repeat(125);
    const at = get(S.translateSearch(spec([B(`${a}; ${"b".repeat(127)}`)])), "scholar");
    assert.equal(at.query.length, 256);
    assert.ok(!has(at, /Scholar accepts/));
    const over = get(S.translateSearch(spec([B(`${a}; ${"b".repeat(128)}`)])), "scholar");
    assert.equal(over.query.length, 257);
    assert.ok(has(over, /Scholar accepts/));
  });
  it("quotes operator words and removes parentheses", () => {
    const r = get(S.translateSearch(spec([B("OR; f(x)")])), "scholar");
    assert.equal(r.query, '"OR" OR "f x"');
  });
  it("builds a Scholar URL without fetching", () => {
    assert.equal(S.scholarSearchUrl('"a b" OR c'), "https://scholar.google.com/scholar?q=%22a%20b%22%20OR%20c");
  });
});

describe("special characters", () => {
  it("strips zero-width and control characters", () => {
    assert.equal(get(S.translateSearch(spec([B("pri\u200Bvacy\u0007")])), "plain").query, "privacy");
  });
  it("turns inner quotes into spaces", () => {
    assert.equal(get(S.translateSearch(spec([B('say "hello" world')])), "plain").query, '"say hello world"');
  });
  it("quotes terms with apostrophes and slashes", () => {
    assert.equal(get(S.translateSearch(spec([B("Alzheimer's; and/or")])), "wos").query, 'TS=("Alzheimer\'s" OR "and/or")');
  });
  it("keeps non-Latin letters bare", () => {
    assert.equal(get(S.translateSearch(spec([B("privacidad; \u9690\u79C1")])), "plain").query, "(privacidad OR \u9690\u79C1)");
  });
});

describe("saved searches", () => {
  const rec = (name, extra = {}) => ({ name, blocks: [B("a"), B("b; c")], not: B(""), ...extra });
  it("normalizes a record and assigns an id", () => {
    const r = S.normalizeSavedSearch(rec("My search"));
    assert.match(r.id, /^st:/);
    assert.equal(r.blocks.length, 2);
    assert.equal(r.scopusPhrase, "loose");
  });
  it("rejects records without a name", () => {
    assert.equal(S.normalizeSavedSearch(rec("  ")), null);
    assert.equal(S.normalizeSavedSearch(null), null);
  });
  it("replaces by name ignoring case and keeps newest first", () => {
    let list = S.upsertSaved([], rec("One")).list;
    list = S.upsertSaved(list, rec("Two")).list;
    list = S.upsertSaved(list, rec("one", { blocks: [B("z")] })).list;
    assert.deepEqual(list.map((x) => x.name), ["one", "Two"]);
    assert.equal(list[0].blocks.length, 1);
  });
  it("caps at 50", () => {
    let list = [];
    let capped = false;
    for (let i = 0; i < 60; i++) {
      const r = S.upsertSaved(list, rec(`s${i}`));
      list = r.list;
      capped = capped || r.capped;
    }
    assert.equal(list.length, S.MAX_SAVED_SEARCHES);
    assert.equal(list[0].name, "s59");
    assert.ok(capped);
  });
  it("removes by id", () => {
    const list = S.upsertSaved(S.upsertSaved([], rec("A")).list, rec("B")).list;
    assert.equal(S.removeSaved(list, list[0].id).length, 1);
  });
  it("round-trips through export and import", () => {
    const list = S.upsertSaved(S.upsertSaved([], rec("A")).list, rec("B", { variants: "x* = x | xs", scopusPhrase: "exact" })).list;
    const parsed = S.parseSavedImport(S.exportSaved(list));
    assert.equal(parsed.ok, true);
    assert.deepEqual(parsed.searches, list);
  });
  it("rejects bad import files and skips bad records", () => {
    assert.equal(S.parseSavedImport("not json").ok, false);
    assert.equal(S.parseSavedImport('{"a":1}').ok, false);
    const p = S.parseSavedImport(JSON.stringify({ searches: [rec("ok"), { name: "" }, 5] }));
    assert.equal(p.ok, true);
    assert.equal(p.searches.length, 1);
    assert.equal(p.skipped, 2);
  });
  it("import cannot exceed the cap and never smuggles odd ids", () => {
    const many = Array.from({ length: 80 }, (_, i) => rec(`n${i}`, { id: "bad id <script>" }));
    const p = S.parseSavedImport(JSON.stringify(many));
    const merged = S.mergeImported([], p.searches);
    assert.equal(merged.list.length, 50);
    assert.ok(p.searches.every((x) => /^st:/.test(x.id)));
  });
});

describe("Markdown for a methods section", () => {
  it("lists every database string and the date", () => {
    const md = S.searchesToMarkdown([{ name: "Trust review", blocks: [B('"trust"; confidence'), B("ai")], not: B("") }], "2026-12-18");
    assert.match(md, /2026-12-18/);
    assert.match(md, /## Trust review/);
    for (const label of ["Google Scholar", "PubMed", "Scopus", "Web of Science", "Plain Boolean"]) assert.match(md, new RegExp(`### ${label}`));
    assert.match(md, /TITLE-ABS-KEY\("trust" OR confidence\) AND TITLE-ABS-KEY\(ai\)/);
    assert.match(md, /Limits of this translation/);
  });
  it("handles an empty list", () => {
    assert.match(S.searchesToMarkdown([], "2026-12-18"), /No searches/);
  });
});
