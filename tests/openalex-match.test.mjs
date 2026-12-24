import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { cleanProfileName, pickOpenAlexAuthor, topDecileWorks, topDecileForPapers, titlesMatch, pickOpenAlexWork, summarizeFwci, topDecileStatus } from "../src/common/openalex-match.js";

const work = (title, year, authors = []) => ({
  display_name: title,
  publication_year: year,
  authorships: authors.map((n) => ({ author: { display_name: n } })),
});

describe("OpenAlex title match", () => {
  it("a work with the same year and author but a different title is not the paper", () => {
    const other = work("A systematic review of deep learning for medical image segmentation in radiology", 2021, ["Jane Doe"]);
    assert.equal(pickOpenAlexWork([other], "Deep learning for phishing detection in email: a systematic review", 2021, "Doe"), null);
  });
  it("the same title with different punctuation and case matches", () => {
    assert.equal(titlesMatch("Phishing Detection: A Survey", "phishing detection - a survey"), true);
  });
  it("a title Scholar cut short matches the full title", () => {
    assert.equal(titlesMatch("Deep learning for phishing detection in email messages", "Deep learning for phishing detection in email messages: a large-scale evaluation"), true);
  });
  it("a short title is not a prefix match for a longer one", () => {
    assert.equal(titlesMatch("Deep learning", "Deep learning for phishing detection"), false);
  });
  it("year and author choose between two works with matching titles", () => {
    const a = work("Phishing detection: a survey", 2015, ["Someone Else"]);
    const b = work("Phishing detection: a survey", 2020, ["Ben Ampel"]);
    assert.equal(pickOpenAlexWork([a, b], "Phishing detection: a survey", 2020, "Ampel"), b);
  });
});

const scored = (value, extra = {}) => ({ type: "article", year: 2015, citationPercentile: { value, top10: value >= 0.9 }, ...extra });

describe("top 10% of field and year", () => {
  const dec2026 = new Date(2026, 11, 23);
  it("reads OpenAlex's flag, and 0 is a real value", () => {
    assert.equal(topDecileStatus(scored(0.95), dec2026), true);
    assert.equal(topDecileStatus(scored(0), dec2026), false);
    assert.equal(topDecileStatus({ ...scored(0), citationPercentile: { value: 0.9 } }, dec2026), true);
  });
  it("does not judge a paper with no value, no year, or a type that is not compared", () => {
    assert.equal(topDecileStatus(scored(0.95, { citationPercentile: null }), dec2026), null);
    assert.equal(topDecileStatus(scored(0.95, { year: null }), dec2026), null);
    for (const type of ["preprint", "book", "book-chapter", ""]) assert.equal(topDecileStatus(scored(0.95, { type }), dec2026), null);
  });
  it("waits until the publication year and the next three are over", () => {
    assert.equal(topDecileStatus(scored(0.95, { year: 2022 }), dec2026), true);
    assert.equal(topDecileStatus(scored(0.95, { year: 2023 }), dec2026), null);
    assert.equal(topDecileStatus(scored(0.95, { year: 2023 }), new Date(2027, 0, 1)), true);
  });
  it("leaves unjudged papers out of the share and says how many were judged", () => {
    const s = summarizeFwci([scored(0.95), scored(0.2), scored(0), scored(0.99, { type: "preprint" }), scored(0.99, { year: 2025 })], 3, dec2026);
    assert.equal(s.top10Share, 33);
    assert.equal(s.top10Assessed, 3);
    assert.equal(summarizeFwci([scored(0.95), scored(0.2)], 3, dec2026).top10Share, null);
  });
});

describe("FWCI summary", () => {
  it("uses OpenAlex's fwci, not the citation percentile", () => {
    const s = summarizeFwci([scored(0.99, { fwci: 122.4 }), scored(0.95, { fwci: 3 }), scored(0.5, { fwci: 0.6 })]);
    assert.equal(s.fwci, 42);
    assert.equal(s.fwciMedian, 3);
    assert.equal(s.fwciArticles, 3);
    assert.equal(s.top10Share, 67);
  });
  it("needs three papers with an fwci", () => {
    const s = summarizeFwci([scored(0.9, { fwci: 2 }), scored(0.8, { fwci: null }), scored(0.7)]);
    assert.equal(s.fwci, null);
    assert.equal(s.top10Share, 33);
  });
});

describe("top-10% labels on a profile's papers", () => {
  const dec2026 = new Date(2026, 11, 23);
  const work = (title, over = {}) => ({
    display_name: title,
    publication_year: 2015,
    type: "article",
    citation_normalized_percentile: { value: 0.95, is_in_top_10_percent: true },
    authorships: [{ author: { display_name: "Zo\u00eb Garc\u00eda" } }],
    ...over
  });
  const titles = ["Alpha beta gamma delta", "One two three four", "Red green blue yellow", "North south east west"];
  const papers = titles.map((title, i) => ({ title, year: 2015, citations: 100 - i }));

  it("picks the author whose works hold the profile's titles", () => {
    const right = { works: titles.map((t) => work(t)) };
    const wrong = { works: [work(titles[0])] };
    assert.equal(pickOpenAlexAuthor([wrong, right], papers), right);
  });
  it("picks nobody when too few titles are found or two authors are close", () => {
    const works = titles.map((t) => work(t));
    assert.equal(pickOpenAlexAuthor([{ works: works.slice(0, 2) }], papers), null);
    assert.equal(pickOpenAlexAuthor([{ works }, { works: works.slice(0, 3) }], papers), null);
    assert.equal(pickOpenAlexAuthor([], papers), null);
  });
  it("judges a paper by exact title, ignoring case, accents and markup", () => {
    const works = topDecileWorks([work("<i>Alpha</i> B\u00e9ta: Gamma, Delta")], "Zoe Garcia, PhD (she/her)", dec2026);
    assert.deepEqual(works, { "alpha beta gamma delta": [2015, 1] });
    assert.deepEqual(topDecileForPapers([{ title: "ALPHA BETA GAMMA DELTA", year: "2016" }], works), [true]);
  });
  it("says false, not null, for a judged paper outside the top 10%", () => {
    const works = topDecileWorks([work(titles[0], { citation_normalized_percentile: { value: 0.4, is_in_top_10_percent: false } })], "Z Garcia", dec2026);
    assert.deepEqual(topDecileForPapers(papers.slice(0, 2), works), [false, null]);
  });
  it("leaves out works that could be another paper or cannot be judged", () => {
    const out = (list) => topDecileWorks(list, "Z Garcia", dec2026);
    assert.deepEqual(out([work(titles[0]), work(titles[0], { publication_year: 2001 })]), {});
    assert.deepEqual(out([work("Two words")]), {});
    assert.deepEqual(out([work(titles[0], { authorships: [{ author: { display_name: "Ann Smith" } }] })]), {});
    assert.deepEqual(out([work(titles[0], { publication_year: 2024 })]), {});
    assert.deepEqual(out([work(titles[0], { type: "book" })]), {});
    assert.deepEqual(out([work(titles[0], { citation_normalized_percentile: null })]), {});
    assert.deepEqual(topDecileWorks([work(titles[0])], "", dec2026), {});
  });
  it("leaves out rows with a repeated title, a missing year or a year more than one away", () => {
    const works = topDecileWorks([work(titles[0])], "Z Garcia", dec2026);
    const row = { title: titles[0], year: 2015 };
    assert.deepEqual(topDecileForPapers([row, row], works), [null, null]);
    assert.deepEqual(topDecileForPapers([{ ...row, year: "" }], works), [null]);
    assert.deepEqual(topDecileForPapers([{ ...row, year: 2017 }], works), [null]);
    assert.deepEqual(topDecileForPapers([row], null), [null]);
    assert.deepEqual(topDecileForPapers([{ title: "constructor", year: 2015 }], works), [null]);
  });
  it("cleans the profile name", () => {
    assert.equal(cleanProfileName("Ada Lovelace, PhD (she/her)"), "Ada Lovelace");
    assert.equal(cleanProfileName(null), "");
  });
});
