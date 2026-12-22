/**
 * A made-up Scholar profile for the sample tenure packet (src/library/tenure-packet.html?sample=1). Anyone can
 * open the sample, Pro or not, to see what the packet looks like before buying. Every name, title and number here
 * is invented; the person does not exist. The summary numbers are computed from the paper list and the
 * per-year chart, so the sample agrees with itself the way a real packet does.
 */

// Venue names are invented too ("Example ..."), so nothing here points at a real journal.
const J1 = "Example Journal of Finance and Technology";
const J2 = "Example Review of Information Systems";
const C1 = "Proceedings of the Example Conference on Digital Markets";
const PAPERS = [
  ["Measuring trust in peer-to-peer lending platforms", 2016, 412, "A Example, J Rivera, M Chen", J1],
  ["Design principles for explainable credit scoring", 2018, 268, "A Example, K Osei", J2],
  ["Platform governance and seller exit: a panel study", 2017, 190, "L Novak, A Example", J2],
  ["When algorithms set prices: evidence from ride-hailing", 2019, 151, "A Example", J1],
  ["Nudging savings with mobile reminders: a field experiment", 2020, 122, "A Example, P Shah, R Ortiz", J1],
  ["Data sharing agreements in health information exchanges", 2015, 97, "M Chen, A Example, S Park", J2],
  ["Fairness audits for automated loan decisions", 2021, 88, "A Example, K Osei, J Rivera", C1],
  ["Reputation systems under strategic reviewers", 2016, 64, "D Haddad, A Example", C1],
  ["A taxonomy of fintech business models", 2014, 31, "A Example, L Novak", J1],
  ["Interpretable machine learning for small business credit", 2022, 41, "A Example, T Moreau, K Osei", J2],
  ["Consumer responses to data breach notifications", 2018, 14, "S Park, A Example", C1],
  ["Open banking adoption across European markets", 2023, 11, "A Example, F Rossi, P Shah", J1],
  ["Explanations and appeals in automated decisions", 2024, 9, "A Example", J2],
  ["Teaching case: building a credit model responsibly", 2021, 6, "A Example, R Ortiz", ""],
  ["Generative AI in loan officer workflows", 2025, 3, "K Osei, A Example", C1],
].map(([title, year, citations, authorsText, venue]) => ({ title, year, citations, authorsText, venue }));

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

const cites = PAPERS.map((p) => p.citations);
const total = cites.reduce((a, b) => a + b, 0);
const firstYear = Math.min(...PAPERS.map((p) => p.year));
const h = hIndex(cites);
const i10 = (list) => list.filter((c) => c >= 10).length;

/**
 * Citations received per year, first publication year to the current year, adding up to the total. The curve
 * rises then levels, and the current year gets only the share of the year that has passed, as on a real profile.
 */
function histogram(now) {
  const thisYear = now.getFullYear();
  const years = [];
  for (let y = firstYear; y <= thisYear; y++) years.push(y);
  const dayOfYear = (now - new Date(thisYear, 0, 1)) / 86400000;
  const weights = years.map((y, i) => Math.min(i + 1, 8) * (y === thisYear ? Math.max(0.05, dayOfYear / 365) : 1));
  const wsum = weights.reduce((a, b) => a + b, 0);
  const counts = weights.map((w) => Math.floor((total * w) / wsum));
  counts[counts.length - 2] += total - counts.reduce((a, b) => a + b, 0);
  return { years, counts };
}

export const SAMPLE_AUTHOR = "Avery Example";

export function sampleSnapshot(now = new Date()) {
  const hist = histogram(now);
  // Google Scholar's "since" column covers the current year and the five before it.
  const since = now.getFullYear() - 5;
  const recentTotal = hist.years.reduce((a, y, i) => a + (y >= since ? hist.counts[i] : 0), 0);
  // Citations each paper received since then: its citations spread evenly from its publication year to now, then
  // scaled so they add up to the chart's recent total. Older papers keep less, so the recent h- and i10-index come
  // out below the all-time ones, as on a real profile.
  const thisYear = now.getFullYear();
  const raw = PAPERS.map((p) => p.citations * Math.min(1, (thisYear - since + 1) / (thisYear - p.year + 1)));
  const rawSum = raw.reduce((a, b) => a + b, 0);
  const recentCites = raw.map((c) => Math.floor((c * recentTotal) / rawSum));
  // Counted the way the profile page counts: first author includes sole-authored; last author needs two or more.
  const authorship = { solo: 0, first: 0, last: 0 };
  for (const p of PAPERS) {
    const names = p.authorsText.split(",").map((s) => s.trim());
    const at = names.indexOf("A Example");
    if (names.length === 1) authorship.solo++;
    if (at === 0) authorship.first++;
    if (names.length > 1 && at === names.length - 1) authorship.last++;
  }
  const lastYear = Math.max(...PAPERS.map((p) => p.year));
  return {
    authorName: SAMPLE_AUTHOR,
    profileUrl: "",
    sidebar: {
      headers: ["", "All", `Since ${since}`],
      rows: [
        ["Citations", String(total), String(recentTotal)],
        ["h-index", String(h), String(hIndex(recentCites))],
        ["i10-index", String(i10(cites)), String(i10(recentCites))],
      ],
    },
    histogram: { years: hist.years.map(String), counts: hist.counts.map(String) },
    papers: PAPERS.map((p) => {
      const names = p.authorsText.split(",").map((x) => x.trim());
      const at = names.indexOf("A Example");
      // Author position per publication, so a review period can split the authorship table.
      return { ...p, lists: [], role: { first: at === 0, last: names.length > 1 && at === names.length - 1, solo: names.length === 1 } };
    }),
    partial: false,
    // Venue lists cannot rate invented venues, so venue badges are off in the sample.
    qualityBadgesEnabled: false,
    stats: {
      hIndex: h,
      gIndex: gIndex(cites),
      mIndex: Math.round((h / (lastYear - firstYear + 1)) * 100) / 100,
      h5Index: hIndex(PAPERS.filter((p) => p.year >= now.getFullYear() - 4).map((p) => p.citations)),
      firstYear,
      totalCitations: total,
      soloAuthored: authorship.solo,
      firstAuthor: authorship.first,
      lastAuthor: authorship.last,
      qualityCounts: null,
    },
  };
}
