// Tenure and promotion packet: turns a snapshot of data the extension has
// already read from a Google Scholar profile page into a document model, and
// renders that model as print-friendly HTML. The same model goes to
// docx-writer.js for the .docx. Pure functions; no DOM, no network.
//
// The packet does not claim to satisfy any institution's requirements. It says
// where every number came from and that it reflects the profile as of the
// generation date.

import { buildResearchSummary, SUMMARY_NOTE } from "./research-summary.js";

const MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];

export const PACKET_DISCLAIMER = "A department or institution may require its own format and its own sources. This summary does not claim to meet any institution's requirements.";

export function escapeHtml(value) {
  return String(value == null ? "" : value)
    .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;").replace(/'/g, "&#39;");
}

function num(v) {
  if (v == null || v === "") return null;
  const n = typeof v === "number" ? v : Number(String(v).replace(/[,\s]/g, ""));
  return Number.isFinite(n) ? n : null;
}

// Scholar's own counts are whole numbers, written "5,432", "5.432" or "5 432" depending on the interface language.
function count(v) {
  if (v == null || v === "") return null;
  if (typeof v === "number") return Number.isFinite(v) ? v : null;
  const digits = String(v).replace(/\D/g, "");
  return digits ? Number(digits) : null;
}

function str(v, max = 400) {
  return String(v == null ? "" : v).replace(/\s+/g, " ").trim().slice(0, max);
}

function fmt(n) {
  const v = num(n);
  if (v == null) return "not available";
  return Number.isInteger(v) ? v.toLocaleString("en-US") : String(Math.round(v * 100) / 100);
}

export function longDate(d) {
  const t = d instanceof Date && !Number.isNaN(d.getTime()) ? d : new Date();
  return `${t.getDate()} ${MONTHS[t.getMonth()]} ${t.getFullYear()}`;
}

/**
 * Read the "Cited by" box of a Scholar profile. Input is plain text pulled from
 * the page: headers like ["", "All", "Since 2021"] and rows like
 * [["Citations", "5,432", "3,100"], ["h-index", "31", "25"], ["i10-index", "70", "55"]].
 */
export function parseSidebarTable(table) {
  const out = { sinceLabel: "", citations: null, hIndex: null, i10Index: null };
  if (!table || !Array.isArray(table.rows)) return out;
  const headers = Array.isArray(table.headers) ? table.headers.map((h) => str(h, 40)) : [];
  out.sinceLabel = headers[2] || "";
  // Rows are always citations, h-index, i10-index in that order; the labels are translated ("Zitiert von", "h-Index"),
  // so a known label wins and the position is the fallback.
  const byPosition = ["citations", "hIndex", "i10Index"];
  table.rows.forEach((row, i) => {
    if (!Array.isArray(row) || row.length < 2) return;
    const label = str(row[0], 40).toLowerCase();
    const pair = { all: count(row[1]), recent: count(row[2]) };
    const key = label === "citations" ? "citations" : label === "h-index" ? "hIndex" : label === "i10-index" ? "i10Index" : byPosition[i];
    if (key && out[key] == null) out[key] = pair;
  });
  return out;
}

/**
 * Pair the profile's per-year citation chart labels with its bar values. Only
 * done when the two lists are the same length; otherwise returns null rather
 * than guessing which bar belongs to which year.
 */
export function pairCitationHistogram(hist) {
  if (!hist || !Array.isArray(hist.years) || !Array.isArray(hist.counts)) return null;
  if (hist.years.length === 0 || hist.years.length !== hist.counts.length) return null;
  const rows = [];
  for (let i = 0; i < hist.years.length; i++) {
    const y = num(hist.years[i]);
    const c = num(hist.counts[i]);
    if (y == null || y < 1900 || y > 2100 || c == null || c < 0) return null;
    rows.push({ year: y, citations: c });
  }
  return rows;
}

const QUALITY_ROWS = [
  ["ft50", "FT50", "Financial Times 50 journal list shipped with the extension"],
  ["utd24", "UTD24", "UT Dallas journal list shipped with the extension"],
  ["a", "ABDC A* or A", "ABDC Journal Quality List ranks shipped with the extension (A* and A counted together)"],
  ["vhb", "VHB JOURQUAL (any rank)", "VHB JOURQUAL 2024 list shipped with the extension"],
  ["abs4star", "ABS 4*", "ABS Academic Journal Guide 2024 list shipped with the extension"],
  ["q1", "SJR quartile Q1", "SCImago Journal Rank quartiles shipped with the extension"],
  ["q2", "SJR quartile Q2", "SCImago Journal Rank quartiles shipped with the extension"],
  ["q3", "SJR quartile Q3", "SCImago Journal Rank quartiles shipped with the extension"],
  ["q4", "SJR quartile Q4", "SCImago Journal Rank quartiles shipped with the extension"],
  ["core:A*", "CORE A*", "CORE/ICORE conference rankings shipped with the extension"],
  ["core:A", "CORE A", "CORE/ICORE conference rankings shipped with the extension"],
  ["core:B", "CORE B", "CORE/ICORE conference rankings shipped with the extension"],
  ["core:C", "CORE C", "CORE/ICORE conference rankings shipped with the extension"],
  ["era", "ERA 2023 listed", "ERA 2023 journal list shipped with the extension"]
];

const LIST_KEYS_ALL = new Set(QUALITY_ROWS.map(([k]) => k));

function qualityCount(qc, key) {
  if (!qc) return 0;
  if (key.startsWith("core:")) return num(qc.core && qc.core[key.slice(5)]) || 0;
  return num(qc[key]) || 0;
}

/** Reduce whatever the page gave us to the fields the packet uses, with sane types and caps. */
export function normalizeSnapshot(raw) {
  const s = raw && typeof raw === "object" ? raw : {};
  const stats = s.stats && typeof s.stats === "object" ? s.stats : {};
  const papers = (Array.isArray(s.papers) ? s.papers : []).slice(0, 5000).map((p) => ({
    title: str(p && p.title, 300),
    year: (() => { const y = num(p && p.year); return y != null && y >= 1900 && y <= 2100 ? y : null; })(),
    citations: Math.max(0, num(p && p.citations) || 0),
    authorsText: str(p && p.authorsText, 300),
    venue: str(p && p.venue, 200),
    // Per-publication venue-list keys and author position (snapshots from 2026-12-19 on); null on older drafts.
    lists: Array.isArray(p && p.lists) ? p.lists.filter((k) => typeof k === "string" && LIST_KEYS_ALL.has(k)) : null,
    role: p && p.role && typeof p.role === "object" ? { first: !!p.role.first, last: !!p.role.last, solo: !!p.role.solo } : null
  }));
  const authorship = {
    solo: num(stats.soloAuthored),
    first: num(stats.firstAuthor),
    middle: num(stats.middleAuthor),
    last: num(stats.lastAuthor)
  };
  return {
    authorName: str(s.authorName, 120) || "Author name not found on the page",
    profileUrl: /^https:\/\/scholar\.google\.[a-z.]+\/citations\?/i.test(str(s.profileUrl, 500)) ? str(s.profileUrl, 500) : "",
    sidebar: parseSidebarTable(s.sidebar),
    perYear: pairCitationHistogram(s.histogram),
    papers,
    partial: !!s.partial,
    qualityEnabled: s.qualityBadgesEnabled !== false,
    stats: {
      hIndex: num(stats.hIndex),
      gIndex: num(stats.gIndex),
      mIndex: num(stats.mIndex),
      h5Index: num(stats.h5Index),
      firstYear: num(stats.firstYear),
      totalCitations: num(stats.totalCitations),
      qualityCounts: stats.qualityCounts && typeof stats.qualityCounts === "object" ? stats.qualityCounts : null
    },
    authorship
  };
}


/** Stable key for a publication, used to remember which ones the user excluded. */
export function paperKey(p) {
  return `${String((p && p.title) || "").toLowerCase().normalize("NFKD").replace(/[^a-z0-9]+/g, " ").trim().slice(0, 160)}|${p && p.year != null ? p.year : ""}`;
}

/** h, g, i10, h5 and m computed from a list of publications. `thisYear` anchors h5 and m. */
export function computeIndices(papers, thisYear) {
  const cites = papers.map((p) => p.citations).sort((a, b) => b - a);
  let h = 0;
  while (h < cites.length && cites[h] >= h + 1) h++;
  let g = 0;
  let sum = 0;
  cites.forEach((c, i) => { sum += c; if (sum >= (i + 1) ** 2) g = i + 1; });
  // Same rules as the profile panel (content.js): h5 counts publications from thisYear - 5 on; m divides by the
  // years since the first publication, at least 1.
  const recent = papers.filter((p) => p.year != null && p.year >= thisYear - 5).map((p) => p.citations).sort((a, b) => b - a);
  let h5 = 0;
  while (h5 < recent.length && recent[h5] >= h5 + 1) h5++;
  const years = papers.map((p) => p.year).filter((y) => y != null);
  const firstYear = years.length ? Math.min(...years) : null;
  const m = firstYear != null ? Math.round((h / Math.max(1, thisYear - firstYear)) * 100) / 100 : null;
  return { h, g, i10: cites.filter((c) => c >= 10).length, h5, m, firstYear, total: cites.reduce((a, b) => a + b, 0) };
}

/**
 * Build the document model. Block types are docx-writer.js's plus four the report renders itself:
 *  { type: "callout", text }                     boxed note
 *  { type: "masthead", kicker, name, meta, url } document header
 *  { type: "kpis", items: [{ label, value, detail }], note }
 *  { type: "charts", items: [{ title, data: [{ x, y }], partialLast, highlightFrom, source }] }
 * docxBlocks() turns the last three into plain docx blocks.
 *
 * Options:
 *  sample      the made-up sample report
 *  reviewFrom  first year of a review period (for example the appointment year): adds period figures, a period
 *              top-cited table and period columns, and shades the years before it on the charts
 *  excluded    paperKey()s of publications the user left out (duplicates, items a department would not count);
 *              every figure the extension computes is recomputed without them, and the appendix lists them
 *  checklist   adds every included publication to the appendix with an empty "Checked" column, to tick off
 *              against the CV before the report goes into a file
 *
 * Layout (2026-12-19 reviewer panel): page 1 is the overview (name, date, coverage, four figures, two charts, the
 * summary draft); then most cited work, authorship and venue lists; detailed figures in an appendix.
 */
export function buildTenurePacket(rawSnapshot, now = new Date(), { sample = false, reviewFrom = null, excluded = [], checklist = false } = {}) {
  const all = normalizeSnapshot(rawSnapshot);
  const date = longDate(now);
  const thisYear = (now instanceof Date && !Number.isNaN(now.getTime()) ? now : new Date()).getFullYear();
  const exSet = new Set(Array.isArray(excluded) ? excluded : []);
  const excludedPapers = all.papers.filter((p) => exSet.has(paperKey(p)));
  const papers = all.papers.filter((p) => !exSet.has(paperKey(p)));
  const snap = { ...all, papers };
  const n = papers.length;
  const sb = all.sidebar;
  const sinceRaw = sb.sinceLabel ? sb.sinceLabel.trim() : "";
  const since = sinceRaw ? sinceRaw.toLowerCase().replace(/^since\s*/, "since ") : "recent";
  const sinceHead = sinceRaw || "Recent";
  const years = papers.map((p) => p.year).filter((y) => y != null);
  const y0 = years.length ? Math.min(...years) : null;
  const y1 = years.length ? Math.max(...years) : null;
  const from = Number.isInteger(reviewFrom) && reviewFrom >= 1900 && reviewFrom <= thisYear ? reviewFrom : null;
  const period = from == null ? null : papers.filter((p) => p.year != null && p.year >= from);
  const idx = computeIndices(papers, thisYear);

  // Per-publication lists and author positions come with snapshots made by this version; older drafts only have
  // whole-profile counts, which cannot be split by period or recomputed after exclusions.
  const perPaperLists = n > 0 && papers.every((p) => Array.isArray(p.lists));
  const perPaperRoles = n > 0 && papers.every((p) => p.role);
  const wholeProfile = excludedPapers.length === 0;
  const authorshipOf = (list) => {
    if (perPaperRoles) {
      const c = { first: 0, solo: 0, last: 0, middle: 0 };
      for (const p of list) {
        if (p.role.first) c.first++;
        if (p.role.solo) c.solo++;
        if (p.role.last) c.last++;
        if (!p.role.first && !p.role.last && !p.role.solo) c.middle++;
      }
      return c;
    }
    return list === papers && wholeProfile ? all.authorship : null;
  };
  const qualityOf = (list) => {
    if (perPaperLists) {
      const qc = { core: {} };
      for (const p of list) for (const k of p.lists) {
        if (k.startsWith("core:")) qc.core[k.slice(5)] = (qc.core[k.slice(5)] || 0) + 1;
        else qc[k] = (qc[k] || 0) + 1;
      }
      return qc;
    }
    return list === papers && wholeProfile ? all.stats.qualityCounts : null;
  };
  const authorship = authorshipOf(papers);
  const quality = qualityOf(papers);
  const periodCites = from != null && all.perYear ? all.perYear.filter((r) => r.year >= from).reduce((a, r) => a + r.citations, 0) : null;
  const chartStartsAfter = from != null && all.perYear && all.perYear.length && all.perYear[0].year > from ? all.perYear[0].year : null;

  const blocks = [];
  const missing = [];
  const metaBits = [sample ? "Sample with made-up data" : "From the Google Scholar profile", `as of ${date}`];
  metaBits.push(`${fmt(n)} publication${n === 1 ? "" : "s"}${all.partial ? " loaded; the profile lists more" : ""}${excludedPapers.length ? ` (${fmt(excludedPapers.length)} excluded)` : ""}`);
  if (from != null) metaBits.push(`review period ${from} to ${thisYear}`);
  blocks.push({ type: "masthead", kicker: "Research profile report", name: all.authorName, meta: metaBits.join(" · "), url: all.profileUrl });

  // Data checks
  const checks = dataChecks(snap);
  if (all.partial) {
    checks.unshift(`Only ${fmt(n)} publication${n === 1 ? "" : "s"} had been loaded on the page when this was generated, and the profile lists more. Counts made from loaded publications are partial; the figures reported by Google Scholar cover the whole profile. To include everything, press Show more on the profile until the list ends, then make the report again.`);
  }
  if (checks.length) blocks.push({ type: "callout", text: checks.length === 1 ? `Check before use: ${checks[0]}` : `Check before use:\n${checks.map((c) => `- ${c}`).join("\n")}` });

  // Key figures
  const kpis = [];
  let anyComputed = false;
  const kpi = (label, reported, computedValue) => {
    if (reported && reported.all != null) {
      kpis.push({ label, value: fmt(reported.all), detail: reported.recent != null ? `${fmt(reported.recent)} ${since}` : "" });
    } else if (computedValue != null && n) {
      anyComputed = true;
      kpis.push({ label, value: fmt(computedValue), detail: "computed from loaded publications" });
    }
  };
  if (from != null) {
    kpis.push({ label: `Publications since ${from}`, value: fmt(period.length), detail: `of ${fmt(n)} in total` });
    if (periodCites != null) kpis.push({ label: `Citations received since ${chartStartsAfter || from}`, value: fmt(periodCites), detail: "from Scholar's per-year chart" });
    kpi("Citations, all time", sb.citations, idx.total);
    kpi("h-index", sb.hIndex, idx.h);
    if (periodCites == null) kpi("i10-index", sb.i10Index, idx.i10);
  } else {
    kpi("Citations", sb.citations, idx.total);
    kpi("h-index", sb.hIndex, idx.h);
    kpi("i10-index", sb.i10Index, idx.i10);
    kpis.push({ label: "Publications", value: fmt(n), detail: y0 == null ? "" : y0 === y1 ? String(y0) : `${y0} to ${y1}` });
  }
  const kpiNote = [`Citations, h-index and i10-index as reported in the Google Scholar profile sidebar${anyComputed ? ", or computed from the loaded publications where marked" : ""}.`];
  kpiNote.push(`Publications counted from the rows loaded on the page${excludedPapers.length ? `, leaving out the ${fmt(excludedPapers.length)} you excluded; Google Scholar's own figures still include them` : ""}.`);
  if (chartStartsAfter) kpiNote.push(`Scholar's per-year chart starts in ${chartStartsAfter}, so citations received before then are not counted.`);
  blocks.push({ type: "kpis", items: kpis, note: kpiNote.join(" ") });

  // Charts, at most 20 years each, on a shared time axis
  const charts = [];
  if (all.perYear && all.perYear.length) {
    const data = all.perYear.slice(-20).map((r) => ({ x: r.year, y: r.citations }));
    const partialLast = data[data.length - 1].x === thisYear;
    charts.push({ title: "Citations per year", data, partialLast, highlightFrom: from, source: `Google Scholar's citations-by-year chart${partialLast ? `; ${thisYear} is partial` : ""}${from != null ? `; years before ${from} are shaded grey` : ""}` });
  } else {
    missing.push("Citations per year: the citations-by-year chart could not be read from the page.");
  }
  const byYear = new Map();
  let undated = 0;
  for (const p of papers) {
    if (p.year == null) undated++;
    else byYear.set(p.year, (byYear.get(p.year) || 0) + 1);
  }
  if (byYear.size) {
    const citeEnd = all.perYear && all.perYear.length ? all.perYear[all.perYear.length - 1].year : y1;
    const end = Math.max(y1, citeEnd);
    const start = Math.max(y0, end - 19);
    const data = [];
    for (let y = start; y <= end; y++) data.push({ x: y, y: byYear.get(y) || 0 });
    const partialLast = end === thisYear;
    charts.push({
      title: "Publications per year",
      data,
      partialLast,
      highlightFrom: from,
      source: `counted from the ${fmt(n)} publication${n === 1 ? "" : "s"} included${undated ? `; ${fmt(undated)} without a year are left out` : ""}${partialLast ? `; ${thisYear} is partial` : ""}${from != null ? `; years before ${from} are shaded grey` : ""}`
    });
  }
  if (charts.length) blocks.push({ type: "charts", items: charts });

  // Summary draft
  const periodTop = period && period.length ? period.slice().sort((a, b) => b.citations - a.citations)[0] : null;
  const summary = buildResearchSummary({ ...snap, excludedCount: excludedPapers.length, authorship: authorship || {}, stats: { ...all.stats, qualityCounts: quality } }, {
    now,
    period: from != null ? { from, publications: period.length, citationsReceived: periodCites, citationsFrom: chartStartsAfter || from, top: periodTop } : null
  });
  if (summary.length) {
    blocks.push({ type: "heading", level: 1, text: "Summary" });
    for (const text of summary) blocks.push({ type: "paragraph", text });
    blocks.push({ type: "note", text: SUMMARY_NOTE });
  }

  // Most cited
  const topTable = (list, heading) => {
    const top = list.slice().sort((x, y) => y.citations - x.citations).slice(0, 10);
    if (!top.length) return;
    blocks.push({ type: "heading", level: 1, text: heading });
    blocks.push({
      type: "table",
      header: ["#", "Publication", "Venue", "Year", "Cited by"],
      rows: top.map((p, i) => [String(i + 1), p.authorsText ? `${p.title}\n${p.authorsText}` : p.title, p.venue, p.year == null ? "" : String(p.year), fmt(p.citations)]),
      numericCols: [4],
      colWidths: [0.45, 5.4, 2.4, 0.8, 0.95]
    });
    blocks.push({ type: "note", text: "Source: title, authors, venue and Cited by count as Google Scholar shows them for each loaded publication on the generation date." });
  };
  if (from != null) topTable(period, `Most cited publications since ${from}`);
  topTable(papers, from != null ? "Most cited publications, all years" : "Most cited publications");

  // Authorship and venue lists: one column, or "since FROM" and "all years" columns with a review period.
  const twoCols = from != null;
  const periodAuth = twoCols ? authorshipOf(period) : null;
  const periodQual = twoCols ? qualityOf(period) : null;
  const arows = [];
  if (authorship) {
    const row = (label, key) => {
      if (authorship[key] == null) return;
      arows.push(twoCols ? [label, periodAuth ? fmt(periodAuth[key]) : "not available", fmt(authorship[key])] : [label, fmt(authorship[key])]);
    };
    row("First author", "first");
    row("Sole author", "solo");
    row("Last author", "last");
    row("Other position", "middle");
  }
  let qrows = [];
  if (all.qualityEnabled && quality) {
    qrows = QUALITY_ROWS.map(([key, label, src]) => {
      const c = qualityCount(quality, key);
      return twoCols ? [label, periodQual ? fmt(qualityCount(periodQual, key)) : "not available", fmt(c), src] : [label, fmt(c), src];
    }).filter((r) => r[twoCols ? 2 : 1] !== "0");
    if (!qrows.length) missing.push("Venue lists: none of the loaded publications matched the venue lists shipped with the extension.");
  } else if (!all.qualityEnabled && sample) {
    missing.push("Venue lists: not shown in the sample, because its venues are invented. A real report counts publications in the FT50, UTD24, ABDC, ABS, VHB, SJR, CORE and ERA lists shipped with the extension.");
  } else if (!all.qualityEnabled) {
    missing.push("Venue lists: not included. Venue badges were turned off in the extension's settings when this was generated.");
  } else {
    missing.push("Venue lists: this snapshot has only whole-profile counts, which cannot leave out excluded publications. Open the profile and make the report again.");
  }
  if (!authorship) missing.push(perPaperRoles || wholeProfile ? "Authorship position: not computed on the page." : "Authorship position: this snapshot has only whole-profile counts, which cannot leave out excluded publications. Open the profile and make the report again.");
  if (arows.length || qrows.length) {
    blocks.push({ type: "heading", level: 1, text: "Authorship and venue lists" });
    if (arows.length) {
      blocks.push({ type: "heading", level: 2, text: "Authorship position" });
      blocks.push(twoCols
        ? { type: "table", header: ["Position", `Since ${from}`, "All years"], rows: arows, numericCols: [1, 2], colWidths: [3, 1.2, 1.2] }
        : { type: "table", header: ["Position", "Publications"], rows: arows, numericCols: [1], colWidths: [3, 1] });
      blocks.push({ type: "note", text: "Source: the extension matches the profile owner's name against the author list Google Scholar shows for each loaded publication. First author includes sole-authored publications and those where the owner is marked with an asterisk; last author counts publications with two or more authors; other position is everything else. Author lists on Scholar can be abbreviated or cut short, so these counts can be off. Whether author order carries meaning depends on the field." });
    }
    if (qrows.length) {
      blocks.push({ type: "heading", level: 2, text: "Venue lists" });
      blocks.push(twoCols
        ? { type: "table", header: ["List or rank", `Since ${from}`, "All years", "Dataset"], rows: qrows, numericCols: [1, 2], colWidths: [2.4, 1, 1, 4.4] }
        : { type: "table", header: ["List or rank", "Publications", "Dataset"], rows: qrows, numericCols: [1], colWidths: [2.6, 1.2, 5] });
      blocks.push({ type: "note", text: "Source: the extension matches the venue name Google Scholar shows for each publication to the datasets named above. A publication can appear in more than one row. A venue that is not in these datasets is not counted anywhere; that is not a judgement of quality. Matching is by name and can miss a venue or match the wrong one. Dataset versions are those shipped with the installed extension." });
    }
  }

  // Appendix
  blocks.push({ type: "heading", level: 1, text: "Appendix: detailed figures" });
  blocks.push({ type: "heading", level: 2, text: "Citation indices" });
  const reported = [];
  if (sb.citations) reported.push(["Citations", fmt(sb.citations.all), sb.citations.recent == null ? "" : fmt(sb.citations.recent)]);
  if (sb.hIndex) reported.push(["h-index", fmt(sb.hIndex.all), sb.hIndex.recent == null ? "" : fmt(sb.hIndex.recent)]);
  if (sb.i10Index) reported.push(["i10-index", fmt(sb.i10Index.all), sb.i10Index.recent == null ? "" : fmt(sb.i10Index.recent)]);
  if (reported.length) {
    blocks.push({ type: "table", header: ["Reported by Google Scholar", "All", sinceHead], rows: reported, numericCols: [1, 2], colWidths: [4, 1.5, 1.5] });
  } else {
    blocks.push({ type: "paragraph", text: "Google Scholar's citation box could not be read from the page, so no reported indices are given." });
  }
  const COMP = `from the ${fmt(n)} publication${n === 1 ? "" : "s"} included`;
  const comp = [["Publications included", fmt(n), `Publication rows loaded on the page${excludedPapers.length ? `, less ${fmt(excludedPapers.length)} excluded` : ""}`]];
  if (n) {
    comp.push(["Citations across included publications", fmt(idx.total), `Sum of each row's Cited by count, ${COMP}`]);
    comp.push(["h-index", fmt(idx.h), `Largest h such that h publications have at least h citations each, ${COMP}`]);
    comp.push(["g-index", fmt(idx.g), `Largest g such that the top g publications have at least g squared citations in total, ${COMP}`]);
    if (idx.m != null) comp.push(["m-index", fmt(idx.m), `h-index divided by the years since the first publication (${idx.firstYear})`]);
    comp.push([`h5-index`, fmt(idx.h5), `h-index over publications from ${thisYear - 5} on`]);
    comp.push(["i10-index", fmt(idx.i10), `Publications with at least 10 citations, ${COMP}`]);
  }
  blocks.push({ type: "table", header: ["Computed by the extension", "Value", "How"], rows: comp, numericCols: [1], colWidths: [3, 1, 5] });
  blocks.push({ type: "note", text: "Computed figures can differ from Google Scholar's when not every publication was loaded or included, or when Scholar counts merged versions differently." });

  const allYears = new Set([...(all.perYear || []).map((r) => r.year), ...byYear.keys()]);
  if (allYears.size) {
    const cites = new Map((all.perYear || []).map((r) => [r.year, r.citations]));
    blocks.push({ type: "heading", level: 2, text: "Year by year" });
    blocks.push({
      type: "table",
      header: ["Year", "Citations received", "Publications"],
      rows: [...allYears].sort((x, y) => x - y).map((y) => [from != null && y >= from ? `${y} *` : String(y), cites.has(y) ? fmt(cites.get(y)) : "", fmt(byYear.get(y) || 0)]),
      numericCols: [1, 2],
      colWidths: [1, 1.5, 1.5]
    });
    blocks.push({ type: "note", text: `Citations received: Google Scholar's citations-by-year chart${all.perYear ? "" : " (not available)"}. Publications: counted from the included publications by the year Google Scholar shows${undated ? `; ${fmt(undated)} had no year and are not counted` : ""}. Scholar lists items it treats as publications; it may include items a department would not count.${from != null ? ` Years marked * are in the review period.` : ""}` });
  }
  if (excludedPapers.length) {
    blocks.push({ type: "heading", level: 2, text: "Publications you excluded" });
    blocks.push({ type: "table", header: ["Publication", "Year", "Cited by"], rows: excludedPapers.map((p) => [p.title, p.year == null ? "" : String(p.year), fmt(p.citations)]), numericCols: [2], colWidths: [6.5, 0.9, 1] });
    blocks.push({ type: "note", text: "Left out of every count the extension makes. Google Scholar's own figures (the sidebar and the per-year chart) still include them." });
  }
  if (checklist && n) {
    blocks.push({ type: "heading", level: 2, text: "Publication checklist" });
    blocks.push({ type: "paragraph", text: "Every publication included above, newest first. Tick each one against your CV; strike out anything that is not yours or that your department would not count, then leave it out on the report page and make the report again." });
    const rows = papers.slice().sort((a, b) => (b.year || 0) - (a.year || 0) || b.citations - a.citations)
      .map((p) => ["☐", p.year == null ? "" : String(p.year), p.authorsText ? `${p.title}\n${p.authorsText}` : p.title, p.venue, fmt(p.citations)]);
    blocks.push({ type: "table", header: ["Checked", "Year", "Publication", "Venue", "Cited by"], rows, numericCols: [4], colWidths: [0.8, 0.7, 5, 2.4, 0.9] });
  }
  if (missing.length) {
    blocks.push({ type: "heading", level: 2, text: "Not included" });
    for (const m of missing) blocks.push({ type: "paragraph", text: m });
  }

  blocks.push({ type: "heading", level: 2, text: "About this document" });
  blocks.push({
    type: "paragraph",
    text: sample
      ? `Generated ${date} by Scholar Utility Belt as a sample. The researcher, publications and numbers are made up to show the layout. A real report is built from the Google Scholar profile page that is open when you make it, and from datasets shipped with the extension.`
      : `Generated ${date} by Scholar Utility Belt from the Google Scholar profile page that was open, and from datasets shipped with the extension. No additional requests were made to Google Scholar. Every number reflects the profile as of that date and changes when the profile changes. Google Scholar profiles can be incomplete or contain errors; check this document against the profile before using it.`
  });
  blocks.push({ type: "paragraph", text: PACKET_DISCLAIMER });

  return { title: `Research profile report - ${all.authorName}`, authorName: all.authorName, generatedLabel: date, blocks, papers: all.papers, excludedCount: excludedPapers.length };
}

/**
 * Consistency checks on the snapshot: a publication with more citations than the profile total, and the same
 * title listed more than once (Scholar sometimes keeps versions apart). Returns plain sentences.
 */
export function dataChecks(snap) {
  const out = [];
  const total = snap.sidebar && snap.sidebar.citations ? snap.sidebar.citations.all : null;
  if (total != null) {
    const over = snap.papers.filter((p) => p.citations > total);
    if (over.length) out.push(`${over.length === 1 ? "One publication shows" : `${fmt(over.length)} publications show`} more citations than the profile total (${fmt(total)}). Scholar may have merged versions differently; check ${over.length === 1 ? "it" : "them"} on the profile.`);
  }
  const key = (t) => String(t || "").toLowerCase().normalize("NFKD").replace(/[^a-z0-9]+/g, " ").trim();
  const seen = new Map();
  for (const p of snap.papers) {
    const k = key(p.title);
    if (k.length < 12) continue;
    seen.set(k, (seen.get(k) || []).concat(p));
  }
  const dupes = [...seen.values()].filter((list) => list.length > 1);
  if (dupes.length) out.push(`${dupes.length === 1 ? `“${dupes[0][0].title}” is listed ${dupes[0].length} times` : `${fmt(dupes.length)} titles are listed more than once, for example “${dupes[0][0].title}”`}. Merge the versions on Google Scholar, or note it, before counting publications.`);
  return out;
}

// ---------------------------------------------------------------------------
// Charts: plain SVG built from numbers only (no text from the page except the year labels, which are numbers).
// ---------------------------------------------------------------------------

const INK = "#1f3a5f";
const INK_LIGHT = "#a9bad0";
const GRID = "#d9dee5";
const LABEL = "#5b6470";

function niceMax(v) {
  if (!(v > 0)) return 1;
  const p = 10 ** Math.floor(Math.log10(v));
  for (const m of [1, 1.2, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10]) if (m * p >= v) return m * p;
  return 10 * p;
}

/** One bar chart as an SVG string. Years are labelled sparsely; the last bar is lighter when its year is partial. */
const PRE_PERIOD = "#c3cad3";

export function chartSvg(item, { width = 340, height = 170 } = {}) {
  const data = Array.isArray(item && item.data) ? item.data.filter((d) => Number.isFinite(d.x) && Number.isFinite(d.y)) : [];
  const W = Math.round(width);
  const H = Math.round(height);
  const marked = Number.isFinite(item && item.highlightFrom) && Array.isArray(item.data) && item.data.some((d, i) => i > 0 && d.x === item.highlightFrom);
  const padL = 40, padR = 8, padT = marked ? 22 : 10, padB = 22;
  const iw = W - padL - padR;
  const ih = H - padT - padB;
  const max = niceMax(Math.max(0, ...data.map((d) => d.y)));
  const font = 'font-family="Helvetica, Arial, sans-serif" font-size="10"';
  const out = [`<svg xmlns="http://www.w3.org/2000/svg" width="${W}" height="${H}" viewBox="0 0 ${W} ${H}" role="img" aria-label="${escapeHtml(item && item.title ? item.title : "Chart")}">`];
  const ticks = Number.isInteger(max / 2) ? [0, max / 2, max] : [0, max];
  for (const t of ticks) {
    const y = padT + ih - (t / max) * ih;
    out.push(`<line x1="${padL}" x2="${W - padR}" y1="${y.toFixed(1)}" y2="${y.toFixed(1)}" stroke="${t === 0 ? "#8b95a1" : GRID}" stroke-width="1"/>`);
    out.push(`<text x="${padL - 6}" y="${(y + 3.5).toFixed(1)}" text-anchor="end" fill="${LABEL}" ${font}>${t.toLocaleString("en-US")}</text>`);
  }
  const bw = iw / Math.max(1, data.length);
  const every = data.length <= 10 ? 1 : data.length <= 20 ? 2 : 5;
  data.forEach((d, i) => {
    const h = (Math.max(0, d.y) / max) * ih;
    const x = padL + i * bw + bw * 0.16;
    const light = item.partialLast && i === data.length - 1;
    const before = Number.isFinite(item.highlightFrom) && d.x < item.highlightFrom;
    if (h > 0) out.push(`<rect x="${x.toFixed(1)}" y="${(padT + ih - h).toFixed(1)}" width="${(bw * 0.68).toFixed(1)}" height="${h.toFixed(1)}" fill="${before ? PRE_PERIOD : light ? INK_LIGHT : INK}"/>`);
    // A dashed line where the review period starts, labelled once.
    if (Number.isFinite(item.highlightFrom) && d.x === item.highlightFrom && i > 0) {
      const lx = (padL + i * bw).toFixed(1);
      out.push(`<line x1="${lx}" x2="${lx}" y1="${padT - 12}" y2="${padT + ih}" stroke="${LABEL}" stroke-width="1" stroke-dasharray="3 3"/>`);
      // Label above the bars, pointing right from the divider.
      out.push(`<text x="${(padL + i * bw + 4).toFixed(1)}" y="${padT - 4}" fill="${LABEL}" ${font}>Review period →</text>`);
    }
    const isLast = i === data.length - 1;
    if (isLast || (data.length - 1 - i) % every === 0) {
      out.push(`<text x="${(padL + i * bw + bw / 2).toFixed(1)}" y="${H - 6}" text-anchor="middle" fill="${LABEL}" ${font}>${Number(d.x)}</text>`);
    }
  });
  out.push("</svg>");
  return out.join("");
}

/** Draw an SVG string to a PNG in a browser page. Returns null outside a browser or on any failure. */
export async function rasterizeSvg(svg, width, height, scale = 2) {
  if (typeof document === "undefined" || typeof Image === "undefined") return null;
  try {
    const img = new Image();
    await new Promise((resolve, reject) => {
      img.onload = resolve;
      img.onerror = reject;
      img.src = `data:image/svg+xml;charset=utf-8,${encodeURIComponent(svg)}`;
    });
    const canvas = document.createElement("canvas");
    canvas.width = Math.round(width * scale);
    canvas.height = Math.round(height * scale);
    const ctx = canvas.getContext("2d");
    ctx.fillStyle = "#fff";
    ctx.fillRect(0, 0, canvas.width, canvas.height);
    ctx.drawImage(img, 0, 0, canvas.width, canvas.height);
    const blob = await new Promise((resolve) => canvas.toBlob(resolve, "image/png"));
    return blob ? new Uint8Array(await blob.arrayBuffer()) : null;
  } catch {
    return null;
  }
}

/**
 * Turn the packet's own block types into docx-writer blocks. Charts become PNG images when `rasterize` returns
 * bytes, and a small table otherwise, so the Word file always carries the numbers.
 */
export async function docxBlocks(blocks, { rasterize = rasterizeSvg } = {}) {
  const out = [];
  for (const b of blocks || []) {
    if (!b || typeof b !== "object") continue;
    if (b.type === "masthead") {
      out.push({ type: "kicker", text: b.kicker });
      out.push({ type: "title", text: b.name });
      out.push({ type: "note", text: b.meta });
      if (b.url) out.push({ type: "note", text: `Profile: ${b.url}` });
    } else if (b.type === "kpis") {
      const items = b.items || [];
      out.push({ type: "table", header: items.map((k) => k.label), rows: [items.map((k) => k.value), items.map((k) => k.detail || "")], align: "center" });
      out.push({ type: "note", text: b.note });
    } else if (b.type === "charts") {
      for (const c of b.items || []) {
        out.push({ type: "heading", level: 3, text: c.title });
        const W = 600, H = 200;
        const png = rasterize ? await rasterize(chartSvg(c, { width: W, height: H }), W, H) : null;
        if (png) out.push({ type: "image", data: png, width: W, height: H, alt: `${c.title}, ${c.data.map((d) => `${d.x}: ${d.y}`).join(", ")}` });
        else out.push({ type: "table", header: ["Year", c.title], rows: c.data.map((d) => [String(d.x), fmt(d.y)]), numericCols: [1], colWidths: [1, 1] });
        out.push({ type: "note", text: `Source: ${c.source}.` });
      }
    } else out.push(b);
  }
  return out;
}

/** Render the model as an HTML fragment (<article class="doc">). All text is escaped. */
export function packetToHtml(packet) {
  const out = ['<article class="doc">'];
  for (const b of (packet && packet.blocks) || []) {
    if (!b || typeof b !== "object") continue;
    if (b.type === "masthead") {
      out.push(`<header class="mast"><p class="kicker">${escapeHtml(b.kicker)}</p><h1>${escapeHtml(b.name)}</h1><p class="meta">${escapeHtml(b.meta)}</p>${b.url ? `<p class="meta">${escapeHtml(b.url)}</p>` : ""}</header>`);
    } else if (b.type === "kpis") {
      out.push(`<div class="kpis">${(b.items || []).map((k) => `<div class="kpi"><div class="kpi-v">${escapeHtml(k.value)}</div><div class="kpi-l">${escapeHtml(k.label)}</div>${k.detail ? `<div class="kpi-d">${escapeHtml(k.detail)}</div>` : ""}</div>`).join("")}</div>`);
      if (b.note) out.push(`<p class="src">${escapeHtml(b.note)}</p>`);
    } else if (b.type === "charts") {
      out.push(`<div class="charts">${(b.items || []).map((c) => `<figure class="chart"><figcaption>${escapeHtml(c.title)}</figcaption>${chartSvg(c)}<p class="src">Source: ${escapeHtml(c.source)}.</p></figure>`).join("")}</div>`);
    } else if (b.type === "title") out.push(`<h1>${escapeHtml(b.text)}</h1>`);
    else if (b.type === "heading") out.push(`<h${b.level === 2 ? 3 : 2}>${escapeHtml(b.text)}</h${b.level === 2 ? 3 : 2}>`);
    else if (b.type === "paragraph") out.push(`<p>${b.bold ? "<strong>" : ""}${escapeHtml(b.text)}${b.bold ? "</strong>" : ""}</p>`);
    else if (b.type === "note") out.push(`<p class="src">${escapeHtml(b.text)}</p>`);
    else if (b.type === "callout") out.push(`<div class="notice">${escapeHtml(b.text).replace(/\n/g, "<br>")}</div>`);
    else if (b.type === "table") {
      const numeric = new Set(b.numericCols || []);
      const head = (b.header || []).map((h, i) => `<th${numeric.has(i) ? ' class="num"' : ""}>${escapeHtml(h)}</th>`).join("");
      const body = (b.rows || []).map((r) => `<tr>${r.map((c, i) => `<td${numeric.has(i) ? ' class="num"' : ""}>${escapeHtml(c).replace(/\n/g, "<br>")}</td>`).join("")}</tr>`).join("");
      out.push(`<table>${head ? `<thead><tr>${head}</tr></thead>` : ""}<tbody>${body}</tbody></table>`);
    }
  }
  out.push("</article>");
  return out.join("\n");
}

export function packetFileName(packet, now = new Date()) {
  const slug = String((packet && packet.authorName) || "author").toLowerCase().normalize("NFKD").replace(/[̀-ͯ]/g, "").replace(/[^a-z0-9]+/g, "-").replace(/^-+|-+$/g, "") || "author";
  const d = now instanceof Date ? now : new Date();
  const p2 = (v) => String(v).padStart(2, "0");
  return `scholar-profile-summary-${slug}-${d.getFullYear()}-${p2(d.getMonth() + 1)}-${p2(d.getDate())}`;
}
