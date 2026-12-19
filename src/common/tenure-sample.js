/**
 * A made-up Scholar profile for the sample tenure packet (src/library/tenure-packet.html?sample=1). Anyone can
 * open the sample, Pro or not, to see what the packet looks like before buying. Every name, title and number here
 * is invented; the person does not exist. The summary numbers are computed from the paper list, so the sample
 * agrees with itself the way a real packet does.
 */

const PAPERS = [
  ["Measuring trust in peer-to-peer lending platforms", 2016, 412, "A Example, J Rivera, M Chen"],
  ["Design principles for explainable credit scoring", 2018, 268, "A Example, K Osei"],
  ["Platform governance and seller exit: a panel study", 2017, 190, "L Novak, A Example"],
  ["When algorithms set prices: evidence from ride-hailing", 2019, 151, "A Example"],
  ["Nudging savings with mobile reminders: a field experiment", 2020, 122, "A Example, P Shah, R Ortiz"],
  ["Data sharing agreements in health information exchanges", 2015, 97, "M Chen, A Example, S Park"],
  ["Fairness audits for automated loan decisions", 2021, 88, "A Example, K Osei, J Rivera"],
  ["Reputation systems under strategic reviewers", 2016, 64, "D Haddad, A Example"],
  ["A taxonomy of fintech business models", 2014, 58, "A Example, L Novak"],
  ["Interpretable machine learning for small business credit", 2022, 41, "A Example, T Moreau"],
  ["Consumer responses to data breach notifications", 2018, 37, "S Park, A Example"],
  ["Open banking adoption across European markets", 2023, 22, "A Example, F Rossi, P Shah"],
  ["Explanations and appeals in automated decisions", 2024, 9, "A Example"],
  ["Teaching case: building a credit model responsibly", 2021, 6, "A Example, R Ortiz"],
  ["Generative AI in loan officer workflows", 2025, 3, "K Osei, A Example"],
].map(([title, year, citations, authorsText]) => ({ title, year, citations, authorsText }));

function hIndex(cites) {
  const sorted = [...cites].sort((a, b) => b - a);
  let h = 0;
  while (h < sorted.length && sorted[h] >= h + 1) h++;
  return h;
}

function gIndex(cites) {
  const sorted = [...cites].sort((a, b) => b - a);
  let sum = 0;
  let g = 0;
  sorted.forEach((c, i) => { sum += c; if (sum >= (i + 1) ** 2) g = i + 1; });
  return g;
}

const SINCE = 2020;
const LATEST = 2025;
const cites = PAPERS.map((p) => p.citations);
const total = cites.reduce((a, b) => a + b, 0);
const firstYear = Math.min(...PAPERS.map((p) => p.year));
const h = hIndex(cites);
// The recent column counts only papers from SINCE on, a simple stand-in for Scholar's "since" figures.
const recentCites = PAPERS.filter((p) => p.year >= SINCE).map((p) => p.citations);
const h5 = hIndex(PAPERS.filter((p) => p.year >= LATEST - 4).map((p) => p.citations));
const i10 = (list) => list.filter((c) => c >= 10).length;

/** Citations per year that add up to the total, rising then levelling, as a real profile's chart does. */
function histogram() {
  const years = [];
  for (let y = firstYear; y <= LATEST; y++) years.push(y);
  const weights = years.map((y, i) => Math.min(i + 1, 8));
  const wsum = weights.reduce((a, b) => a + b, 0);
  const counts = weights.map((w) => Math.floor((total * w) / wsum));
  counts[counts.length - 1] += total - counts.reduce((a, b) => a + b, 0);
  return { years: years.map(String), counts: counts.map(String) };
}

export const SAMPLE_AUTHOR = "Avery Example (fictional researcher)";

export function sampleSnapshot() {
  const authorship = { solo: 0, first: 0, middle: 0, last: 0 };
  for (const p of PAPERS) {
    const names = p.authorsText.split(",").map((s) => s.trim());
    const at = names.indexOf("A Example");
    if (names.length === 1) authorship.solo++;
    else if (at === 0) authorship.first++;
    else if (at === names.length - 1) authorship.last++;
    else authorship.middle++;
  }
  return {
    authorName: SAMPLE_AUTHOR,
    profileUrl: "",
    sidebar: {
      headers: ["", "All", `Since ${SINCE}`],
      rows: [
        ["Citations", String(total), String(recentCites.reduce((a, b) => a + b, 0))],
        ["h-index", String(h), String(hIndex(recentCites))],
        ["i10-index", String(i10(cites)), String(i10(recentCites))],
      ],
    },
    histogram: histogram(),
    papers: PAPERS.map((p) => ({ ...p })),
    partial: false,
    // Quality badges come from the shipped journal lists, which cannot rate invented venues, so they stay off.
    qualityBadgesEnabled: false,
    stats: {
      hIndex: h,
      gIndex: gIndex(cites),
      mIndex: Math.round((h / (LATEST - firstYear + 1)) * 100) / 100,
      h5Index: h5,
      firstYear,
      totalCitations: total,
      soloAuthored: authorship.solo,
      firstAuthor: authorship.first,
      middleAuthor: authorship.middle,
      lastAuthor: authorship.last,
      qualityCounts: null,
    },
  };
}
