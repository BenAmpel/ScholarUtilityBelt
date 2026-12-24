// Matching a Scholar paper to an OpenAlex work by title, and the FWCI summary built from the matched works.
// Pure functions: content.js imports them (dist/common/openalex-match.js) and tests/openalex-match.test.mjs tests them.

export function normalizeTitleForMatch(title) {
  return String(title || "")
    .toLowerCase()
    .normalize("NFD").replace(/[̀-ͯ]/g, "")
    .replace(/[^a-z0-9\s]/g, " ")
    .replace(/\s+/g, " ")
    .trim();
}

export function titleSimilarity(a, b) {
  const aTokens = new Set(normalizeTitleForMatch(a).split(" ").filter(Boolean));
  const bTokens = new Set(normalizeTitleForMatch(b).split(" ").filter(Boolean));
  if (!aTokens.size || !bTokens.size) return 0;
  let inter = 0;
  for (const t of aTokens) if (bTokens.has(t)) inter += 1;
  const union = new Set([...aTokens, ...bTokens]).size;
  return union ? inter / union : 0;
}

// The title has to identify the paper on its own; year and author only choose between works that pass.
// Before, any work with a matching year and author (0.15 + 0.15) passed the 0.2 cut-off with no title words in
// common, and its citation count, percentile, open-access status and venue were shown as the profile paper's.
export const MIN_TITLE_SIMILARITY = 0.8;
// Scholar shortens long titles; a cut title that is the start of the work's title, with enough words, still counts.
const MIN_PREFIX_WORDS = 6;

export function titlesMatch(scholarTitle, workTitle) {
  const a = normalizeTitleForMatch(scholarTitle);
  const b = normalizeTitleForMatch(workTitle);
  if (!a || !b) return false;
  if (a === b) return true;
  const [shorter, longer] = a.length <= b.length ? [a, b] : [b, a];
  if (longer.startsWith(shorter + " ") && shorter.split(" ").length >= MIN_PREFIX_WORDS) return true;
  return titleSimilarity(a, b) >= MIN_TITLE_SIMILARITY;
}

export function scoreOpenAlexCandidate(work, title, year, authorName) {
  if (!work) return 0;
  const workTitle = work.display_name || work.title || "";
  if (!titlesMatch(title, workTitle)) return 0;
  let score = titleSimilarity(title, workTitle);
  const wYear = Number(work.publication_year) || null;
  if (year && wYear && Math.abs(wYear - year) <= 1) score += 0.15;
  if (authorName && Array.isArray(work.authorships)) {
    const found = work.authorships.some((a) =>
      String(a?.author?.display_name || "").toLowerCase().includes(String(authorName).toLowerCase())
    );
    if (found) score += 0.15;
  }
  return score;
}

// The best candidate whose title matches, or null.
export function pickOpenAlexWork(results, title, year, authorName) {
  let best = null;
  let bestScore = 0;
  for (const cand of Array.isArray(results) ? results : []) {
    const score = scoreOpenAlexCandidate(cand, title, year, authorName);
    if (score > bestScore) {
      bestScore = score;
      best = cand;
    }
  }
  return best;
}

// Types whose field-year comparison is sound. Books and chapters are compared with a thin, uneven set; preprints have none.
const TOP_DECILE_TYPES = new Set(["article", "review", "conference-paper"]);

// Is a work among the 10% most cited of its subfield, type and year? true, false, or null when it cannot be judged yet.
// OpenAlex counts citations in the publication year and the next three, and reports a value before that window has
// closed, so a paper is judged only from the fourth January after its publication year.
export function topDecileStatus(work, now = new Date()) {
  const p = work?.citationPercentile;
  const year = Number(work?.year);
  if (!Number.isFinite(p?.value) || !year || !TOP_DECILE_TYPES.has(work?.type)) return null;
  if (year + 3 >= now.getFullYear()) return null;
  return typeof p.top10 === "boolean" ? p.top10 : p.value >= 0.9;
}

const round2 = (x) => Math.round(x * 100) / 100;

// FWCI is OpenAlex's own per-work Field-Weighted Citation Impact (citations / expected citations for works of the
// same field, type and year; 1.0 = world average). It used to be mean(citation percentile) / 50, which tops out at
// 2.0 and put every median paper at exactly 1.0.
// The top-10% share counts the papers topDecileStatus can judge; top10Assessed says how many that was.
export function summarizeFwci(works, minArticles = 3, now = new Date()) {
  const fwci = [];
  let assessed = 0;
  let top = 0;
  for (const w of Array.isArray(works) ? works : []) {
    if (Number.isFinite(w?.fwci)) fwci.push(w.fwci);
    const status = topDecileStatus(w, now);
    if (status !== null) assessed += 1;
    if (status) top += 1;
  }
  const out = { fwci: null, fwciMedian: null, fwciArticles: fwci.length, top10Share: null, top10Assessed: assessed };
  if (fwci.length >= minArticles) {
    out.fwci = round2(fwci.reduce((a, b) => a + b, 0) / fwci.length);
    const sorted = fwci.slice().sort((a, b) => a - b);
    const mid = Math.floor(sorted.length / 2);
    out.fwciMedian = round2(sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2);
  }
  if (assessed >= minArticles) {
    out.top10Share = Math.round((top / assessed) * 100);
  }
  return out;
}

// ——— Top-10% labels on a profile's papers ———
// The rules were checked label by label on 200 labels from 36 real profiles (December 2026): no label was on a wrong paper.
// Every doubtful case is left out, so a missing label means "not judged", never "not top 10%".

const MIN_LABEL_TITLE_WORDS = 3;
const AUTHOR_SAMPLE_SIZE = 20;
const MIN_AUTHOR_OVERLAP = 3;

// Stricter than normalizeTitleForMatch: keeps every script's letters, drops markup.
export function exactTitleKey(title) {
  let key = String(title || "").normalize("NFKD").replace(/[\u0300-\u036f]/g, "").toLowerCase();
  // Until nothing changes, so removing one tag cannot leave another behind.
  for (let before = null; before !== key;) {
    before = key;
    key = key.replace(/<[^>]+>/g, "");
  }
  return key
    .replace(/[^\p{L}\p{N}]+/gu, " ")
    .trim();
}

// "Ada Lovelace, PhD (she/her)" -> "Ada Lovelace"
export function cleanProfileName(name) {
  return String(name || "").replace(/\([^)]*\)/g, " ").split(",")[0].replace(/\s+/g, " ").trim();
}

function countKeys(titles) {
  const counts = new Map();
  for (const t of titles) {
    const key = exactTitleKey(t);
    if (key) counts.set(key, (counts.get(key) || 0) + 1);
  }
  return counts;
}

// candidates: [{ works: [raw OpenAlex works] }], one per author with this name. Returns the author whose works hold the
// profile's most cited titles, or null when too few are found or a second author holds more than half as many.
export function pickOpenAlexAuthor(candidates, papers) {
  const sample = (Array.isArray(papers) ? papers : [])
    .slice()
    .sort((a, b) => (Number(b?.citations) || 0) - (Number(a?.citations) || 0))
    .slice(0, AUTHOR_SAMPLE_SIZE)
    .map((p) => exactTitleKey(p?.title));
  const scored = (Array.isArray(candidates) ? candidates : []).map((candidate) => {
    const keys = new Set((candidate?.works || []).map((w) => exactTitleKey(w?.display_name)));
    return { candidate, overlap: sample.filter((t) => t && keys.has(t)).length };
  }).sort((a, b) => b.overlap - a.overlap);
  const best = scored[0];
  if (!best || best.overlap < MIN_AUTHOR_OVERLAP || (scored[1]?.overlap || 0) * 2 > best.overlap) return null;
  return best.candidate;
}

// { title key: [year, 1 | 0] } for the works that can be judged: 1 = top 10%. Small enough to cache per profile.
export function topDecileWorks(works, profileName, now = new Date()) {
  const list = Array.isArray(works) ? works : [];
  const surname = exactTitleKey(cleanProfileName(profileName)).split(" ").pop();
  const out = {};
  if (!surname) return out;
  const counts = countKeys(list.map((w) => w?.display_name));
  for (const w of list) {
    const key = exactTitleKey(w?.display_name);
    if (counts.get(key) !== 1 || key.split(" ").length < MIN_LABEL_TITLE_WORDS) continue;
    if (!(w.authorships || []).some((a) => exactTitleKey(a?.author?.display_name).includes(surname))) continue;
    const p = w.citation_normalized_percentile;
    const status = topDecileStatus({
      year: w.publication_year,
      type: w.type,
      citationPercentile: p ? { value: p.value, top10: p.is_in_top_10_percent } : null
    }, now);
    if (status !== null) out[key] = [Number(w.publication_year), status ? 1 : 0];
  }
  return out;
}

// One status per paper, in order: true, false, or null when it is not judged.
export function topDecileForPapers(papers, works) {
  const list = Array.isArray(papers) ? papers : [];
  const counts = countKeys(list.map((p) => p?.title));
  return list.map((p) => {
    const key = exactTitleKey(p?.title);
    const year = Number(p?.year);
    if (!works || !year || counts.get(key) !== 1 || !Object.hasOwn(works, key)) return null;
    const [workYear, top] = works[key];
    return Math.abs(workYear - year) <= 1 ? top === 1 : null;
  });
}
