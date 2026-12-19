import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const R = await import("../src/common/research-summary.js");
const T = await import("../src/common/tenure-packet.js");

const NOW = new Date(2026, 11, 19);
const paper = (title, year, citations, authorsText, venue = "") => ({ title, year, citations, authorsText, venue });
const snap = (over = {}) => T.normalizeSnapshot({
  authorName: "Dana K. Rivera",
  sidebar: { headers: ["", "All", "Since 2021"], rows: [["Citations", "1,234", "800"], ["h-index", "14", "11"], ["i10-index", "16", "12"]] },
  histogram: { years: ["2024", "2025"], counts: ["300", "400"] },
  papers: [
    paper("Privacy calculus in wearables", 2015, 400, "D Rivera, M Chen", "MIS Quarterly"),
    paper("Nudges for password managers", 2019, 210, "M Chen, D Rivera, S Park", "Journal of Management Information Systems"),
    paper("Phishing training at scale", 2022, 90, "D Rivera, M Chen", "MIS Quarterly"),
    paper("Dark patterns in consent banners", 2023, 30, "S Park, M Chen, D Rivera"),
    paper("A sole-authored essay", 2024, 4, "DK Rivera"),
  ],
  stats: { firstAuthor: 2, soloAuthored: 1, lastAuthor: 2, middleAuthor: 0, qualityCounts: { ft50: 2, utd24: 2, a: 3, q1: 3 } },
  qualityBadgesEnabled: true,
  ...over,
});

describe("buildResearchSummary", () => {
  const third = R.buildResearchSummary(snap(), { now: NOW });
  const all = third.join("\n");

  it("writes three short paragraphs from checkable figures", () => {
    assert.equal(third.length, 3);
    assert.equal(third[0], "Dana K. Rivera's Google Scholar profile lists 5 publications, published between 2015 and 2024. As of 19 December 2026, Google Scholar reports 1,234 citations, 800 of them received since 2021, and an h-index of 14.");
    assert.match(third[1], /^The most cited work is “Privacy calculus in wearables” \(MIS Quarterly, 2015\), with 400 citations, followed by “Nudges for password managers” \(Journal of Management Information Systems, 2019\) with 210\./);
    assert.match(third[1], /The most frequent venue is MIS Quarterly \(2 publications\)\./);
    assert.match(third[1], /2 publications appeared in journals on the Financial Times 50 list and 2 appeared in journals on the UT Dallas 24 list \(a publication can be on more than one list\)\./);
    // Counted as the profile page counts: first author includes sole-authored work.
    assert.match(third[2], /^Dana K\. Rivera is first author on 2 \(1 of them sole-authored\) and last author on 2 of the 5 publications\./);
    assert.match(third[2], /Since 2022, 3 publications have appeared\./);
    assert.match(third[2], /The most frequent co-author is M Chen \(4 publications\)\./);
  });

  it("never uses the metrics the reviewers ruled out, or gendered pronouns", () => {
    assert.doesNotMatch(all, /Gini|half-life|per career year|accelerat|centers on|\bundefined\b|\bNaN\b|\bnull\b/);
    assert.doesNotMatch(all, /\b(he|she|his|her|him)\b/i);
  });

  it("has a first-person version", () => {
    const first = R.buildResearchSummary(snap(), { person: "first", now: NOW });
    assert.match(first[0], /^My Google Scholar profile lists 5 publications/);
    assert.match(first[0], /citations to my work/);
    assert.match(first[1], /^My most cited work/);
    assert.match(first[2], /^I am first author on 2/);
    assert.match(first[2], /My most frequent co-author is M Chen/);
  });

  it("leaves out sentences whose data is missing instead of writing around them", () => {
    const thin = R.buildResearchSummary(snap({ sidebar: null, qualityBadgesEnabled: false, stats: {}, papers: [paper("Only paper", 2020, 0, "D Rivera")] }), { now: NOW });
    assert.equal(thin.length, 1);
    assert.equal(thin[0], "Dana K. Rivera's Google Scholar profile lists 1 publication, published in 2020.");
    assert.deepEqual(R.buildResearchSummary(snap({ papers: [] }), { now: NOW }), []);
  });

  it("says when only part of the profile is included", () => {
    const p = R.buildResearchSummary(snap({ partial: true }), { now: NOW });
    assert.match(p[0], /^This summary covers 5 publications from Dana K\. Rivera's Google Scholar profile, published between 2015 and 2024; the profile lists more\./);
    assert.match(p[1], /^Among the publications covered, the most cited work/);
    assert.match(p[2], /of the 5 publications covered\./);
    assert.doesNotMatch(p.join(" "), /\bhere\b/);
  });

  it("punctuates the citation sentence with and without a recent figure", () => {
    const sb = { headers: ["", "All"], rows: [["Citations", "200"], ["h-index", "9"]] };
    assert.match(R.buildResearchSummary(snap({ sidebar: sb }), { now: NOW })[0], /reports 200 citations and an h-index of 9\.$/);
  });
  it("does not name venue lists when badges are off", () => {
    assert.doesNotMatch(R.buildResearchSummary(snap({ qualityBadgesEnabled: false }), { now: NOW }).join(" "), /Financial Times/);
  });

  it("copes with a missing name", () => {
    const p = R.buildResearchSummary(snap({ authorName: "" }), { now: NOW });
    assert.match(p[0], /^The Google Scholar profile lists 5 publications/);
    assert.match(p[2], /^The researcher is first author/);
  });
});

describe("co-author and venue helpers", () => {
  it("matches the owner by surname and first initial", () => {
    const isOwner = R.ownerMatcher("Dana K. Rivera");
    assert.equal(isOwner("D Rivera"), true);
    assert.equal(isOwner("DK Rivera"), true);
    assert.equal(isOwner("Dana Rivera"), true);
    assert.equal(isOwner("J Rivera"), false);
    assert.equal(isOwner("D Rivers"), false);
  });
  it("counts co-authors once per paper and skips Scholar's ellipsis", () => {
    const papers = [paper("a", 2020, 1, "D Rivera, M Chen, M Chen, ..."), paper("b", 2021, 1, "M Chen, D Rivera"), paper("c", 2022, 1, "M Chen, …")];
    assert.deepEqual(R.frequentCoauthors(papers, "Dana Rivera"), [{ name: "M Chen", count: 3 }]);
    assert.deepEqual(R.frequentCoauthors(papers.slice(0, 2), "Dana Rivera"), []);
  });
  it("groups venues case-insensitively and needs two papers", () => {
    const papers = [paper("a", 2020, 1, "", "MIS Quarterly"), paper("b", 2021, 1, "", "MIS quarterly"), paper("c", 2022, 1, "", "ISR")];
    assert.deepEqual(R.frequentVenues(papers), [{ name: "MIS Quarterly", count: 2 }]);
  });
});

describe("Narrative panel wiring", () => {
  const content = readFileSync(new URL("../src/content/content.js", import.meta.url), "utf8");
  it("uses the shared summary, escapes it, and offers voice and copy", () => {
    assert.match(content, /const snapshot = collectTenureSnapshot\(stats\);\s+paras = _authorModule\.researchSummary\(snapshot,/);
    assert.match(content, /_authorModule\.summaryChecks\(snapshot\)/);
    assert.match(content, /checks\.map\(escapeHtml\)/);
    assert.match(content, /paras\.map\(\(p\) => `<p class="su-narrative-para">\$\{escapeHtml\(p\)\}<\/p>`\)/);
    assert.match(content, /data-narrative-person/);
    assert.match(content, /data-narrative-copy/);
    assert.doesNotMatch(content, /function generateResearchNarrative/);
  });
  it("the snapshot carries each publication's venue", () => {
    assert.match(content, /authorsText: p\.authorsText, venue: p\.venue \|\| ""/);
  });
});
