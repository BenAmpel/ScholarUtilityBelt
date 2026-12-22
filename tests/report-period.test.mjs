// Research profile report (formerly the tenure packet): review period, excluded publications, computed indices
// that match the profile panel, per-publication venue lists, and the venue-key bug fix in content.js.
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const T = await import("../src/common/tenure-packet.js");
const S = await import("../src/common/tenure-sample.js");
const R = await import("../src/common/research-summary.js");

const NOW = new Date(2026, 11, 19, 12, 0, 0);
const content = fs.readFileSync(new URL("../src/content/content.js", import.meta.url), "utf8");
const textOf = (packet) => packet.blocks.map((b) => [
  b.text, b.meta, b.note, ...(b.header || []), ...((b.rows || []).flat()),
  ...((b.type === "kpis" ? b.items : []).flatMap((k) => [k.label, k.value, k.detail])),
  ...((b.type === "charts" ? b.items : []).flatMap((c) => [c.title, c.source]))
].filter((x) => x != null).join(" ")).join("\n");

describe("computeIndices", () => {
  it("matches the profile panel's h, g, m and h5 on the sample", () => {
    const snap = S.sampleSnapshot(NOW);
    const idx = T.computeIndices(snap.papers, NOW.getFullYear());
    assert.equal(idx.h, snap.stats.hIndex);
    assert.equal(idx.g, snap.stats.gIndex);
    assert.equal(idx.m, snap.stats.mIndex);
    assert.equal(idx.firstYear, snap.stats.firstYear);
  });
  it("uses the same rules as content.js (m over years since first, h5 from thisYear - 5)", () => {
    assert.match(content, /const yearsSinceFirst = stats\.firstYear != null \? Math\.max\(1, currentYear - stats\.firstYear\) : 1;/);
    assert.match(content, /const cutoff = currentYear - 5;/);
    const papers = [2020, 2020, 2021, 2015].map((year, i) => ({ year, citations: [9, 5, 3, 50][i] }));
    const idx = T.computeIndices(papers, 2026);
    assert.equal(idx.h, 3);
    assert.equal(idx.h5, 1); // only the 2021 paper is from 2026 - 5 on
    assert.equal(idx.m, Math.round((3 / 11) * 100) / 100);
  });
});

describe("review period", () => {
  const sample = () => S.sampleSnapshot(NOW);
  it("adds period figures, a period top-cited table and two-column tables", () => {
    const p = T.buildTenurePacket(sample(), NOW, { sample: true, reviewFrom: 2021 });
    const text = textOf(p);
    const kpis = p.blocks.find((b) => b.type === "kpis").items;
    assert.equal(kpis[0].label, "Publications since 2021");
    const periodCount = sample().papers.filter((x) => x.year >= 2021).length;
    assert.equal(kpis[0].value, String(periodCount));
    assert.match(kpis[1].label, /^Citations received since 2021$/);
    const hist = sample().histogram;
    const sum = hist.years.reduce((a, y, i) => a + (Number(y) >= 2021 ? Number(String(hist.counts[i]).replace(/,/g, "")) : 0), 0);
    assert.equal(kpis[1].value, sum.toLocaleString("en-US"));
    assert.ok(p.blocks.some((b) => b.type === "heading" && b.text === "Most cited publications since 2021"));
    assert.ok(p.blocks.some((b) => b.type === "heading" && b.text === "Most cited publications, all years"));
    const auth = p.blocks.find((b) => b.type === "table" && b.header[0] === "Position");
    assert.deepEqual(auth.header, ["Position", "Since 2021", "All years"]);
    assert.ok(auth.rows.every((r) => r[1] !== "not available"));
    assert.match(p.blocks[0].meta, /review period 2021 to 2026/);
    assert.match(text, /years before 2021 are shaded grey/);
    assert.match(text, /Years marked \* are in the review period/);
    // the summary uses the period instead of the generic "Since 2022" line
    assert.match(text, /Since 2021, the start of the review period, \d+ publications have appeared, and the profile has received [\d,]+ citations\./);
    assert.doesNotMatch(text, /Since 2022, \d+ publications have appeared/);
  });
  it("draws the pre-period years grey with a dashed divider", () => {
    const svg = T.chartSvg({ title: "x", data: [{ x: 2019, y: 1 }, { x: 2020, y: 2 }, { x: 2021, y: 3 }], highlightFrom: 2020 });
    assert.equal((svg.match(/fill="#c3cad3"/g) || []).length, 1);
    assert.match(svg, /stroke-dasharray="3 3"/);
    assert.match(svg, />Review period →</);
  });
  it("ignores a review year outside the profile's range", () => {
    const p = T.buildTenurePacket(sample(), NOW, { reviewFrom: 3000 });
    assert.equal(p.blocks.find((b) => b.type === "kpis").items[0].label, "Citations");
  });
  it("says citations are counted from the chart's first year when it starts later", () => {
    const s = sample();
    s.histogram = { years: ["2023", "2024", "2025", "2026"], counts: ["10", "20", "30", "5"] };
    const p = T.buildTenurePacket(s, NOW, { reviewFrom: 2020 });
    const kpis = p.blocks.find((b) => b.type === "kpis");
    assert.equal(kpis.items[1].label, "Citations received since 2023");
    assert.match(kpis.note, /per-year chart starts in 2023/);
  });
  it("shows 'not available' for older snapshots without per-publication positions", () => {
    const s = sample();
    for (const p of s.papers) delete p.role;
    const p = T.buildTenurePacket(s, NOW, { reviewFrom: 2021 });
    const auth = p.blocks.find((b) => b.type === "table" && b.header[0] === "Position");
    assert.ok(auth.rows.every((r) => r[1] === "not available"));
  });
});

describe("excluded publications", () => {
  it("recomputes every extension figure and lists what was left out", () => {
    const s = S.sampleSnapshot(NOW);
    const top = s.papers.slice().sort((a, b) => b.citations - a.citations)[0];
    const p = T.buildTenurePacket(s, NOW, { sample: true, excluded: [T.paperKey(top)] });
    assert.equal(p.excludedCount, 1);
    assert.match(p.blocks[0].meta, /14 publications \(1 excluded\)/);
    const kpis = p.blocks.find((b) => b.type === "kpis");
    assert.equal(kpis.items.find((k) => k.label === "Publications").value, "14");
    assert.match(kpis.note, /leaving out the 1 you excluded; Google Scholar's own figures still include them/);
    const mostCited = p.blocks[p.blocks.findIndex((b) => b.type === "heading" && b.text === "Most cited publications") + 1];
    assert.ok(!mostCited.rows.some((r) => r[1].startsWith(top.title)));
    const ex = p.blocks[p.blocks.findIndex((b) => b.type === "heading" && b.text === "Publications you excluded") + 1];
    assert.equal(ex.rows[0][0], top.title);
    const comp = p.blocks.find((b) => b.type === "table" && b.header[0] === "Computed by the extension");
    assert.equal(comp.rows[0][1], "14");
    // authorship comes from per-publication positions, so it drops too
    const first = p.blocks.find((b) => b.type === "table" && b.header[0] === "Position").rows.find((r) => r[0] === "First author");
    const expected = s.papers.filter((x) => x !== top && x.role.first).length;
    assert.equal(first[1], String(expected));
  });
  it("keys a publication by its normalized title and year", () => {
    assert.equal(T.paperKey({ title: "Trust, in Online  Markets!", year: 2020 }), "trust in online markets|2020");
    assert.equal(T.paperKey({ title: "x" }), "x|");
  });
});

describe("venue lists per publication", () => {
  it("every key content.js can emit is a report row", () => {
    const fn = content.slice(content.indexOf("function reportListKey(badge)"), content.indexOf("function collectTenureSnapshot("));
    const emitted = new Set([...fn.matchAll(/return "([a-z0-9]+)"/g)].map((m) => m[1]));
    for (const q of ["q1", "q2", "q3", "q4"]) emitted.add(q);
    for (const c of ["A*", "A", "B", "C"]) emitted.add(`core:${c}`);
    const snap = T.normalizeSnapshot({ papers: [{ title: "t", lists: [...emitted, "bogus"] }] });
    assert.deepEqual(new Set(snap.papers[0].lists), emitted, "no emitted key is dropped");
  });
  it("counts lists per period from per-publication keys", () => {
    const s = {
      authorName: "R", papers: [
        { title: "One paper here", year: 2018, citations: 5, lists: ["ft50", "q1"], role: { first: true, last: false, solo: false } },
        { title: "Two paper here", year: 2023, citations: 2, lists: ["q1", "core:A*"], role: { first: false, last: true, solo: false } }
      ],
      qualityBadgesEnabled: true, stats: {}
    };
    const p = T.buildTenurePacket(s, NOW, { reviewFrom: 2020 });
    const venue = p.blocks.find((b) => b.type === "table" && b.header[0] === "List or rank");
    const row = (label) => venue.rows.find((r) => r[0] === label);
    assert.deepEqual(row("SJR quartile Q1").slice(0, 3), ["SJR quartile Q1", "1", "2"]);
    assert.deepEqual(row("FT50").slice(0, 3), ["FT50", "0", "1"]);
    assert.deepEqual(row("CORE A*").slice(0, 3), ["CORE A*", "1", "1"]);
  });
});

describe("content.js authorship and venue bug fixes", () => {
  it("an unusable venue key no longer drops the publication", () => {
    const block = content.slice(content.indexOf("const venueKey = normalizeVenueKey(venueDisplay);"), content.indexOf("// Get badges for this venue"));
    assert.doesNotMatch(block, /\bcontinue;/);
  });
  it("collaboration shape uses exclusive buckets that add up", () => {
    assert.match(content, /if \(isSolo\) stats\.__shape\.solo\+\+;\s+else if \(isFirstAuthor\) stats\.__shape\.first\+\+;\s+else if \(isLastAuthor\) stats\.__shape\.last\+\+;\s+else stats\.__shape\.middle\+\+;/);
    assert.match(content, /stats\.middleAuthor = stats\.__shape \? stats\.__shape\.middle : 0;/);
  });
  it("the snapshot carries per-publication lists and positions", () => {
    assert.match(content, /lists: Array\.isArray\(p\.lists\) \? p\.lists : undefined, role: p\.role \|\| undefined/);
  });
});

describe("summary with a review period", () => {
  it("names the most cited publication of the period", () => {
    const papers = [{ title: "Older work", year: 2015, citations: 90, authorsText: "R" }, { title: "Newer work", year: 2022, citations: 40, venue: "J", authorsText: "R" }, { title: "Newest", year: 2024, citations: 3, authorsText: "R" }];
    const out = R.buildResearchSummary({ authorName: "R", papers, sidebar: {}, authorship: {} }, { now: NOW, period: { from: 2021, publications: 2, citationsReceived: 120, citationsFrom: 2021, top: papers[1] } });
    const last = out[out.length - 1];
    assert.match(last, /Since 2021, the start of the review period, 2 publications have appeared, and the profile has received 120 citations\./);
    assert.match(last, /The most cited of them is “Newer work” \(J, 2022\), with 40 citations\./);
  });
});

describe("summary with excluded publications", () => {
  it("says how many of the profile's publications it covers", () => {
    const s = S.sampleSnapshot(NOW);
    const p = T.buildTenurePacket(s, NOW, { sample: true, excluded: [T.paperKey(s.papers[0])] });
    const text = textOf(p);
    assert.match(text, /This summary covers 14 of the 15 publications on Avery Example's Google Scholar profile, published between/);
    assert.match(text, /Among the publications covered, the most cited work/);
    assert.match(text, /of the 14 publications covered\./);
  });
});

describe("publication checklist", () => {
  it("lists every included publication newest first with an empty Checked box", () => {
    const s = S.sampleSnapshot(NOW);
    const p = T.buildTenurePacket(s, NOW, { sample: true, checklist: true, excluded: [T.paperKey(s.papers[0])] });
    const i = p.blocks.findIndex((b) => b.type === "heading" && b.text === "Publication checklist");
    assert.ok(i > p.blocks.findIndex((b) => b.type === "heading" && /^Appendix/.test(b.text)));
    const table = p.blocks[i + 2];
    assert.equal(table.rows.length, 14);
    assert.ok(table.rows.every((r) => r[0] === "☐"));
    const years = table.rows.map((r) => Number(r[1]));
    assert.deepEqual(years, years.slice().sort((a, b) => b - a));
    assert.equal(T.buildTenurePacket(s, NOW, { sample: true }).blocks.some((b) => b.text === "Publication checklist"), false, "off by default");
  });
});
