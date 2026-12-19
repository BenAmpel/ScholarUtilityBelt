import { describe, it } from "node:test";
import assert from "node:assert/strict";
import zlib from "node:zlib";

const T = await import("../src/common/tenure-packet.js");
const { buildDocx } = await import("../src/common/docx-writer.js");

const NOW = new Date(2026, 9, 12, 12, 0, 0);

const snapshot = () => ({
  authorName: "Ana <Q> O'Neil & Co",
  profileUrl: "https://scholar.google.com/citations?user=abc123XYZ&hl=en",
  sidebar: {
    headers: ["", "All", "Since 2021"],
    rows: [["Citations", "5,432", "3,100"], ["h-index", "31", "25"], ["i10-index", "70", "55"]]
  },
  histogram: { years: ["2022", "2023", "2024"], counts: ["400", "900", "1,100"] },
  papers: [
    { title: "Trust in online markets", year: 2020, citations: 1200, authorsText: "A O'Neil, B Lee" },
    { title: "A <script>alert(1)</script> title", year: 2022, citations: 40, authorsText: "A O'Neil" },
    { title: "Old paper", year: 2008, citations: 9, authorsText: "A O'Neil, C Wu" },
    { title: "Undated item", year: null, citations: 3, authorsText: "" },
    { title: "Another", year: 2022, citations: 15, authorsText: "" }
  ],
  partial: false,
  qualityBadgesEnabled: true,
  stats: {
    hIndex: 4, gIndex: 7, mIndex: 0.25, h5Index: 2, firstYear: 2008, totalCitations: 1267,
    soloAuthored: 1, firstAuthor: 3, lastAuthor: 0, middleAuthor: 1,
    qualityCounts: { q1: 3, q2: 0, q3: 0, q4: 0, a: 2, vhb: 0, utd24: 1, ft50: 1, abs4star: 0, core: { "A*": 1, A: 0, B: 0, C: 0 }, era: 4 }
  }
});

const textOf = (packet) => packet.blocks.map((b) => [
  b.text, b.kicker, b.name, b.meta, b.url, b.note, ...(b.header || []), ...((b.rows || []).flat()),
  ...((b.type === "kpis" ? b.items : []).flatMap((k) => [k.label, k.value, k.detail])),
  ...((b.type === "charts" ? b.items : []).flatMap((c) => [c.title, c.source]))
].filter((x) => x != null).join(" ")).join("\n");

describe("parseSidebarTable", () => {
  it("reads Scholar's Cited by box", () => {
    const r = T.parseSidebarTable({ headers: ["", "All", "Since 2021"], rows: [["Citations", "5,432", "3,100"], ["h-index", "31", "25"], ["i10-index", "70", "55"]] });
    assert.deepEqual(r.citations, { all: 5432, recent: 3100 });
    assert.deepEqual(r.hIndex, { all: 31, recent: 25 });
    assert.deepEqual(r.i10Index, { all: 70, recent: 55 });
    assert.equal(r.sinceLabel, "Since 2021");
  });
  it("reads the box in another interface language", () => {
    // German Scholar: translated labels and "." as the thousands separator.
    const r = T.parseSidebarTable({ headers: ["", "Alle", "Seit 2021"], rows: [["Zitiert von", "5.432", "3.100"], ["h-Index", "31", "25"], ["i10-Index", "70", "55"]] });
    assert.deepEqual(r.citations, { all: 5432, recent: 3100 });
    assert.deepEqual(r.hIndex, { all: 31, recent: 25 });
    assert.deepEqual(r.i10Index, { all: 70, recent: 55 });
    assert.equal(r.sinceLabel, "Seit 2021");
  });
  it("tolerates missing, reordered or malformed input", () => {
    assert.deepEqual(T.parseSidebarTable(null).citations, null);
    assert.deepEqual(T.parseSidebarTable({ rows: [["h-index", "x", "y"], ["junk"]] }).hIndex, { all: null, recent: null });
  });
});

describe("pairCitationHistogram", () => {
  it("pairs equal-length lists", () => {
    assert.deepEqual(T.pairCitationHistogram({ years: ["2023", "2024"], counts: ["5", "1,000"] }), [{ year: 2023, citations: 5 }, { year: 2024, citations: 1000 }]);
  });
  it("returns null rather than guessing when lengths differ or values are bad", () => {
    assert.equal(T.pairCitationHistogram({ years: ["2023", "2024"], counts: ["5"] }), null);
    assert.equal(T.pairCitationHistogram({ years: ["abc"], counts: ["5"] }), null);
    assert.equal(T.pairCitationHistogram({ years: [], counts: [] }), null);
    assert.equal(T.pairCitationHistogram(null), null);
  });
});

describe("buildTenurePacket", () => {
  const packet = T.buildTenurePacket(snapshot(), NOW);
  const text = textOf(packet);

  it("includes the author, the generation date and the disclaimers", () => {
    assert.ok(text.includes("Ana <Q> O'Neil & Co"));
    assert.ok(text.includes("Generated 12 October 2026"));
    assert.ok(text.includes("reflects the profile as of that date"));
    assert.ok(text.includes("may require its own format"));
    assert.ok(text.includes("does not claim to meet any institution's requirements"));
  });
  it("opens with a masthead, four key figures and two charts", () => {
    const [mast, kpis, charts] = packet.blocks;
    assert.equal(mast.type, "masthead");
    assert.match(mast.meta, /as of 12 October 2026 · 5 publications$/);
    assert.equal(kpis.type, "kpis");
    assert.deepEqual(kpis.items.map((k) => [k.label, k.value, k.detail]), [
      ["Citations", "5,432", "3,100 since 2021"], ["h-index", "31", "25 since 2021"], ["i10-index", "70", "55 since 2021"], ["Publications", "5", "2008 to 2022"]
    ]);
    assert.equal(charts.type, "charts");
    assert.deepEqual(charts.items.map((c) => c.title), ["Citations per year", "Publications per year"]);
    assert.deepEqual(charts.items[0].data, [{ x: 2022, y: 400 }, { x: 2023, y: 900 }, { x: 2024, y: 1100 }]);
    // publications per year fills empty years with zero so the bars line up with the calendar
    // and runs to the same last year as the citations chart (2024), so the two share a time axis
    assert.equal(charts.items[1].data.length, 17);
    assert.equal(charts.items[1].data.at(-1).x, 2024);
    assert.deepEqual(charts.items[1].data.filter((d) => d.y).map((d) => [d.x, d.y]), [[2008, 1], [2020, 1], [2022, 2]]);
  });
  it("flags publications with more citations than the profile total, and repeated titles", () => {
    const s = snapshot();
    s.papers = s.papers.concat([{ title: "Trust in online markets.", year: 2021, citations: 6000, authorsText: "A O'Neil" }]);
    const p = T.buildTenurePacket(s, NOW);
    const c = p.blocks.find((b) => b.type === "callout" && /^Check before use/.test(b.text));
    assert.ok(c, "a data-check callout");
    assert.match(c.text, /One publication shows more citations than the profile total \(5,432\)/);
    assert.match(c.text, /“Trust in online markets” is listed 2 times/);
    assert.ok(p.blocks.indexOf(c) < p.blocks.findIndex((b) => b.type === "kpis"), "before the key figures");
    assert.ok(T.packetToHtml(p).includes("<br>- "));
    assert.equal(T.buildTenurePacket(snapshot(), NOW).blocks.some((b) => b.type === "callout"), false, "a clean profile has no callout");
  });
  it("marks the current year as partial on the charts", () => {
    const p = T.buildTenurePacket({ ...snapshot(), histogram: { years: ["2025", "2026"], counts: ["10", "3"] } }, NOW);
    const c = p.blocks.find((b) => b.type === "charts").items[0];
    assert.equal(c.partialLast, true);
    assert.match(c.source, /2026 is partial/);
  });
  it("falls back to computed figures, labelled, when the sidebar cannot be read", () => {
    const p = T.buildTenurePacket({ ...snapshot(), sidebar: null }, NOW);
    const k = p.blocks.find((b) => b.type === "kpis");
    assert.deepEqual(k.items[0], { label: "Citations", value: "1,267", detail: "computed from loaded publications" });
    assert.match(k.note, /computed from the loaded publications where marked/);
  });
  it("includes the summary draft with its caveat", () => {
    const i = packet.blocks.findIndex((b) => b.type === "heading" && b.text === "Summary");
    assert.ok(i > 0);
    assert.match(packet.blocks[i + 1].text, /Google Scholar profile lists 5 publications, published between 2008 and 2022/);
    assert.ok(packet.blocks.some((b) => b.type === "note" && /edit it before you use it/.test(b.text)));
  });
  it("labels each index with where it came from", () => {
    const rep = packet.blocks.find((b) => b.type === "table" && b.header[0] === "Reported by Google Scholar");
    assert.deepEqual(rep.header, ["Reported by Google Scholar", "All", "Since 2021"]);
    assert.deepEqual(rep.rows[0], ["Citations", "5,432", "3,100"]);
    assert.deepEqual(rep.rows[1], ["h-index", "31", "25"]);
    const comp = packet.blocks.find((b) => b.type === "table" && b.header[0] === "Computed by the extension");
    const get = (name) => comp.rows.find((r) => r[0] === name);
    assert.match(get("h-index")[2], /from the 5 publications included/);
    assert.equal(get("i10-index")[1], "3");
    // recomputed from the included publications: h 4 over 18 years since 2008
    assert.equal(get("m-index")[1], "0.22");
    assert.match(get("m-index")[2], /2008/);
    for (const r of comp.rows) assert.ok(r[2], `method for ${r[0]}`);
  });
  it("lists citations and publications year by year in the appendix", () => {
    const y = packet.blocks.find((b) => b.type === "table" && b.header[0] === "Year" && b.header[1] === "Citations received");
    assert.deepEqual(y.rows, [["2008", "", "1"], ["2020", "", "1"], ["2022", "400", "2"], ["2023", "900", "0"], ["2024", "1,100", "0"]]);
    assert.match(text, /1 had no year and are not counted/);
    const appendix = packet.blocks.findIndex((b) => b.type === "heading" && /^Appendix/.test(b.text));
    assert.ok(packet.blocks.indexOf(y) > appendix);
  });
  it("gives badge counts, hides zero rows and describes the limits", () => {
    const q = packet.blocks.find((b) => b.type === "table" && b.header[0] === "List or rank");
    const labels = q.rows.map((r) => r[0]);
    assert.ok(labels.includes("FT50") && labels.includes("UTD24") && labels.includes("SJR quartile Q1") && labels.includes("ABDC A* or A") && labels.includes("CORE A*"));
    assert.equal(labels.includes("SJR quartile Q2"), false);
    assert.equal(q.rows.find((r) => r[0] === "SJR quartile Q1")[1], "3");
    assert.match(text, /not a judgement of quality/);
  });
  it("reports authorship counts with a caveat", () => {
    const a = packet.blocks.find((b) => b.type === "table" && b.header[0] === "Position");
    assert.deepEqual(a.rows[0], ["First author", "3"]);
    assert.match(text, /abbreviated or cut short/);
  });
  it("sorts top papers by citations and shows the venue", () => {
    const top = packet.blocks.find((b) => b.type === "table" && b.header[0] === "#");
    assert.deepEqual(top.header, ["#", "Publication", "Venue", "Year", "Cited by"]);
    assert.equal(top.rows[0][1].split("\n")[0], "Trust in online markets");
    assert.equal(top.rows[0][4], "1,200");
    assert.equal(top.rows.length, 5);
    const withVenue = T.buildTenurePacket({ ...snapshot(), papers: [{ title: "T", year: 2020, citations: 5, authorsText: "A", venue: "MIS Quarterly" }] }, NOW);
    assert.equal(withVenue.blocks.find((b) => b.type === "table" && b.header[0] === "#").rows[0][2], "MIS Quarterly");
  });
  it("says so when the chart cannot be read, and leaves the chart out", () => {
    const s = snapshot();
    s.histogram = { years: ["2023"], counts: [] };
    const p = T.buildTenurePacket(s, NOW);
    assert.match(textOf(p), /citations-by-year chart could not be read/);
    assert.deepEqual(p.blocks.find((b) => b.type === "charts").items.map((c) => c.title), ["Publications per year"]);
  });
  it("warns when only part of the profile was loaded", () => {
    const s = snapshot();
    s.partial = true;
    const p = T.buildTenurePacket(s, NOW);
    assert.match(textOf(p), /Only 5 publications had been loaded/);
    assert.match(p.blocks[0].meta, /loaded; the profile lists more/);
  });
  it("says so when venue badges were off, outside the main body", () => {
    const s = snapshot();
    s.qualityBadgesEnabled = false;
    const p = T.buildTenurePacket(s, NOW);
    assert.match(textOf(p), /Venue badges were turned off/);
    assert.equal(p.blocks.some((b) => b.type === "table" && b.header[0] === "List or rank"), false);
  });
  it("copes with an empty or garbage snapshot", () => {
    for (const bad of [null, undefined, {}, "x", { papers: "no", stats: 5, sidebar: 7 }]) {
      const p = T.buildTenurePacket(bad, NOW);
      assert.ok(p.blocks.length > 5);
      assert.match(textOf(p), /Author name not found/);
      assert.match(textOf(p), /could not be read/);
      assert.doesNotMatch(textOf(p), /undefined|NaN/);
    }
  });
  it("drops a profile URL that is not a Scholar profile link", () => {
    const s = snapshot();
    s.profileUrl = "https://evil.example/citations?user=x";
    assert.equal(textOf(T.buildTenurePacket(s, NOW)).includes("evil.example"), false);
  });
  it("never claims to satisfy requirements", () => {
    assert.equal(/satisf(y|ies)|meets? (the )?requirements/i.test(text.replace("does not claim to meet any institution's requirements", "")), false);
  });
});

describe("packetToHtml", () => {
  const packet = T.buildTenurePacket(snapshot(), NOW);
  const html = T.packetToHtml(packet);
  it("escapes titles, names and attribute characters", () => {
    assert.equal(html.includes("<script>"), false);
    assert.ok(html.includes("&lt;script&gt;alert(1)&lt;/script&gt;"));
    assert.ok(html.includes("Ana &lt;Q&gt; O&#39;Neil &amp; Co"));
  });
  it("renders headings, tables and notes", () => {
    assert.ok(html.startsWith('<article class="doc">'));
    assert.ok(html.includes('<header class="mast"><p class="kicker">Research profile report</p><h1>Ana &lt;Q&gt; O&#39;Neil &amp; Co</h1>'));
    assert.ok(html.includes('<div class="kpis"><div class="kpi"><div class="kpi-v">5,432</div><div class="kpi-l">Citations</div>'));
    assert.equal((html.match(/<svg /g) || []).length, 2);
    assert.ok(html.includes("<h2>Most cited publications</h2>"));
    assert.ok(html.includes("<h3>Citation indices</h3>"));
    assert.ok(html.includes('<td class="num">'));
    assert.ok(html.includes('<p class="src">'));
    assert.ok(T.packetToHtml(T.buildTenurePacket({ ...snapshot(), partial: true }, NOW)).includes('<div class="notice">'));
  });
  it("has no inline styles or event handlers (extension CSP)", () => {
    assert.equal(/\sstyle=|\son\w+=/i.test(html), false);
  });
});

describe("packet to docx", () => {
  it("produces a docx whose document.xml carries the escaped author and tables", async () => {
    const packet = T.buildTenurePacket(snapshot(), NOW);
    const bytes = buildDocx(await T.docxBlocks(packet.blocks), { title: packet.title, author: "Scholar Utility Belt", created: NOW, footer: "Footer text" });
    // read document.xml from the stored zip
    const dv = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    let pos = 0, doc = null, ct = false;
    while (dv.getUint32(pos, true) === 0x04034b50) {
      const csize = dv.getUint32(pos + 18, true);
      const nlen = dv.getUint16(pos + 26, true);
      const elen = dv.getUint16(pos + 28, true);
      const name = new TextDecoder().decode(bytes.subarray(pos + 30, pos + 30 + nlen));
      const data = bytes.subarray(pos + 30 + nlen + elen, pos + 30 + nlen + elen + csize);
      assert.equal(zlib.crc32(data) >>> 0, dv.getUint32(pos + 14, true));
      if (name === "word/document.xml") doc = new TextDecoder().decode(data);
      if (name === "[Content_Types].xml") ct = true;
      pos += 30 + nlen + elen + csize;
    }
    assert.ok(ct && doc);
    assert.ok(doc.includes("Ana &lt;Q&gt; O&apos;Neil &amp; Co"));
    assert.ok(doc.includes("&lt;script&gt;alert(1)&lt;/script&gt;"));
    assert.equal(doc.includes("<script>"), false);
    assert.ok((doc.match(/<w:tbl>/g) || []).length >= 6);
    assert.ok(doc.includes('<w:footerReference w:type="default" r:id="rIdFooter"/>'));
  });
  it("turns charts into images when a rasterizer gives PNG bytes, and into tables when it does not", async () => {
    const packet = T.buildTenurePacket(snapshot(), NOW);
    const png = new Uint8Array([0x89, 0x50, 0x4e, 0x47]);
    const seen = [];
    const withImages = await T.docxBlocks(packet.blocks, { rasterize: async (svg, w, h) => { seen.push([svg.slice(0, 4), w, h]); return png; } });
    assert.deepEqual(seen, [["<svg", 600, 200], ["<svg", 600, 200]]);
    const imgs = withImages.filter((b) => b.type === "image");
    assert.equal(imgs.length, 2);
    assert.match(imgs[0].alt, /^Citations per year, 2022: 400, 2023: 900, 2024: 1100$/);
    const noImages = await T.docxBlocks(packet.blocks, { rasterize: async () => null });
    assert.ok(noImages.some((b) => b.type === "table" && b.header[1] === "Citations per year"));
    for (const b of noImages) assert.ok(["kicker", "title", "heading", "paragraph", "note", "callout", "table"].includes(b.type), b.type);
  });
});

describe("chartSvg", () => {
  const svg = T.chartSvg({ title: "Citations <per> year", data: [{ x: 2024, y: 5 }, { x: 2025, y: 12 }, { x: 2026, y: 3 }], partialLast: true });
  it("draws one bar per year, the partial year lighter, with escaped text only", () => {
    assert.equal((svg.match(/<rect /g) || []).length, 3);
    assert.equal((svg.match(/fill="#a9bad0"/g) || []).length, 1);
    assert.ok(svg.includes('aria-label="Citations &lt;per&gt; year"'));
    assert.equal(/<script|\son\w+=|\sstyle=/i.test(svg), false);
    assert.ok(svg.startsWith('<svg xmlns="http://www.w3.org/2000/svg"'));
  });
  it("labels the axis with round numbers and copes with no data", () => {
    assert.ok(svg.includes(">12<") || svg.includes(">15<"));
    assert.doesNotMatch(T.chartSvg({ title: "x", data: [] }), /NaN|undefined/);
  });
});

describe("packetFileName", () => {
  it("makes a safe file name", () => {
    assert.equal(T.packetFileName({ authorName: "Ana O'Neil-Zoë" }, NOW), "scholar-profile-summary-ana-o-neil-zoe-2026-10-12");
    assert.equal(T.packetFileName(null, NOW), "scholar-profile-summary-author-2026-10-12");
  });
});
