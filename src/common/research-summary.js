/**
 * Research summary: a short, editable draft about a researcher, written from a normalized profile snapshot
 * (see normalizeSnapshot in tenure-packet.js). Used by the Narrative panel on Scholar profiles and by the tenure
 * packet. Pure template prose, no network and no model.
 *
 * Rules, from the 2026-12-19 reviewer panel (ChatGPT, Gemini, Grok, Meta AI all agreed):
 *  - Only figures a committee can check against the profile: publications, citations, h-index, most cited work,
 *    venues, authorship position, recent output, frequent co-authors.
 *  - Never: Gini, citation half-life, citations per career year, title-word "themes", acceleration claims.
 *  - A sentence is left out when its data is missing, zero or too thin, rather than written around a gap.
 *  - No gendered pronouns: third person repeats the name or uses neutral wording.
 */

const fmt = (n) => Number(n || 0).toLocaleString("en-US");
const plural = (n, one, many = `${one}s`) => `${fmt(n)} ${n === 1 ? one : many}`;
const NAME_MISSING = "Author name not found on the page";

/** "a, b and c" */
function listJoin(items) {
  if (items.length <= 1) return items.join("");
  return `${items.slice(0, -1).join(", ")} and ${items[items.length - 1]}`;
}

function longDate(d) {
  return d.toLocaleDateString("en-GB", { day: "numeric", month: "long", year: "numeric" });
}

function nameTokens(s) {
  return String(s || "").normalize("NFKD").replace(/[̀-ͯ]/g, "").toLowerCase()
    .replace(/[^a-z\s-]/g, " ").split(/\s+/).filter(Boolean);
}

/** Matches "A Example" or "Avery Example" in a Scholar author list to the profile owner "Avery Example". */
export function ownerMatcher(authorName) {
  const t = nameTokens(authorName);
  if (!t.length) return () => false;
  const last = t[t.length - 1];
  const initial = t[0][0];
  return (written) => {
    const w = nameTokens(written);
    return w.length > 0 && w[w.length - 1] === last && (w.length === 1 || w[0][0] === initial);
  };
}

/** Co-authors with at least `min` shared publications, most frequent first. */
export function frequentCoauthors(papers, authorName, min = 3) {
  const isOwner = ownerMatcher(authorName);
  const counts = new Map();
  for (const p of papers) {
    const seen = new Set();
    for (const raw of String(p.authorsText || "").split(",")) {
      const name = raw.trim();
      if (!name || /^(\.\.\.|…)$/.test(name) || isOwner(name)) continue;
      const key = nameTokens(name).join(" ");
      if (!key || seen.has(key)) continue;
      seen.add(key);
      const cur = counts.get(key) || { name, count: 0 };
      cur.count++;
      counts.set(key, cur);
    }
  }
  return [...counts.values()].filter((c) => c.count >= min).sort((a, b) => b.count - a.count || a.name.localeCompare(b.name));
}

/** Venues with at least `min` publications, most frequent first. Venue strings are compared case-insensitively. */
export function frequentVenues(papers, min = 2) {
  const counts = new Map();
  for (const p of papers) {
    const v = String(p.venue || "").trim();
    if (!v) continue;
    const key = v.toLowerCase();
    const cur = counts.get(key) || { name: v, count: 0 };
    cur.count++;
    counts.set(key, cur);
  }
  return [...counts.values()].filter((c) => c.count >= min).sort((a, b) => b.count - a.count || a.name.localeCompare(b.name));
}

const LIST_NAMES = [
  ["ft50", "the Financial Times 50 list"],
  ["utd24", "the UT Dallas 24 list"],
  ["abs4star", "the ABS list at grade 4*"],
  ["a", "the ABDC list at A* or A"],
  ["q1", "the first quartile of their SJR subject category"],
];

/**
 * Build the summary. `snap` is the output of normalizeSnapshot. Returns an array of plain-text paragraphs
 * (escape before putting into HTML).
 */
/**
 * `period` (optional): { from, publications, citationsReceived, citationsFrom, top } for a review period such as the
 * years since appointment. It replaces the generic "since four years ago" sentence with the period's own figures.
 */
export function buildResearchSummary(snap, { person = "third", now = new Date(), period = null } = {}) {
  const papers = Array.isArray(snap && snap.papers) ? snap.papers : [];
  const n = papers.length;
  if (!n) return [];
  const first = person === "first";
  const realName = snap.authorName && snap.authorName !== NAME_MISSING ? snap.authorName : "";
  const who = realName || "The researcher";
  const date = longDate(now);
  const years = papers.map((p) => p.year).filter((y) => y != null);
  const y0 = years.length ? Math.min(...years) : null;
  const y1 = years.length ? Math.max(...years) : null;
  const span = y0 == null ? "" : y0 === y1 ? `, published in ${y0}` : `, published between ${y0} and ${y1}`;
  const paras = [];

  // 1. Record and citations.
  {
    const s = [];
    const ex = Number(snap.excludedCount) || 0;
    if (ex > 0 && !snap.partial) {
      // The reader left some publications out of the report.
      s.push(`This summary covers ${fmt(n)} of the ${fmt(n + ex)} publications on ${first ? "my" : realName ? `${realName}'s` : "the"} Google Scholar profile${span}.`);
    } else if (snap.partial) {
      // Only part of the list was loaded: say what the figures cover without "here" (the text gets pasted elsewhere).
      s.push(first
        ? `This summary covers ${plural(n, "publication")} from my Google Scholar profile${span}; the profile lists more.`
        : `This summary covers ${plural(n, "publication")} from ${realName ? `${realName}'s` : "the"} Google Scholar profile${span}; the profile lists more.`);
    } else {
      s.push(first
        ? `My Google Scholar profile lists ${plural(n, "publication")}${span}.`
        : `${realName ? `${realName}'s` : "The"} Google Scholar profile lists ${plural(n, "publication")}${span}.`);
    }
    const sb = snap.sidebar || {};
    if (sb.citations && sb.citations.all != null) {
      const since = sb.sinceLabel ? sb.sinceLabel.trim().replace(/^since\s*/i, "since ") : "";
      const recent = sb.citations.recent != null && /^since \d{4}$/.test(since) ? `, ${fmt(sb.citations.recent)} of them received ${since}` : "";
      const h = sb.hIndex && sb.hIndex.all != null ? `${recent ? "," : ""} and an h-index of ${fmt(sb.hIndex.all)}` : "";
      s.push(first
        ? `As of ${date}, Google Scholar reports ${plural(sb.citations.all, "citation")} to my work${recent}${h}.`
        : `As of ${date}, Google Scholar reports ${plural(sb.citations.all, "citation")}${recent}${h}.`);
    } else {
      const total = papers.reduce((a, p) => a + (p.citations || 0), 0);
      if (total > 0) s.push(`Together these publications have ${plural(total, "citation")} on Google Scholar as of ${date}.`);
    }
    paras.push(s.join(" "));
  }

  // 2. Most cited work and venues.
  {
    const s = [];
    const top = papers.filter((p) => p.citations > 0 && p.title).sort((a, b) => b.citations - a.citations).slice(0, 2);
    if (top.length) {
      const where = (p) => [p.venue, p.year].filter(Boolean).join(", ");
      const t1 = top[0];
      const among = snap.partial || snap.excludedCount ? "Among the publications covered, the" : first ? "My" : "The";
      let line = `${among} most cited work is “${t1.title}”${where(t1) ? ` (${where(t1)})` : ""}, with ${plural(t1.citations, "citation")}`;
      if (top[1]) line += `, followed by “${top[1].title}”${where(top[1]) ? ` (${where(top[1])})` : ""} with ${fmt(top[1].citations)}`;
      s.push(`${line}.`);
    }
    const venues = frequentVenues(papers).slice(0, 2);
    if (venues.length === 2) s.push(`The most frequent venues are ${venues[0].name} (${plural(venues[0].count, "publication")}) and ${venues[1].name} (${fmt(venues[1].count)}).`);
    else if (venues.length === 1) s.push(`The most frequent venue is ${venues[0].name} (${plural(venues[0].count, "publication")}).`);
    const qc = snap.qualityEnabled && snap.stats ? snap.stats.qualityCounts : null;
    if (qc) {
      const parts = LIST_NAMES.map(([k, label]) => [Number(qc[k]) || 0, label]).filter(([c]) => c > 0).slice(0, 2);
      if (parts.length) {
        s.push(`Matching venue names against the journal lists shipped with Scholar Utility Belt, ${listJoin(parts.map(([c, label], i) => `${i === 0 ? plural(c, "publication") : fmt(c)} appeared in journals on ${label}`))}${parts.length > 1 ? " (a publication can be on more than one list)" : ""}.`);
      }
    }
    if (s.length) paras.push(s.join(" "));
  }

  // 3. Authorship, recent output, co-authors.
  {
    const s = [];
    const a = snap.authorship || {};
    // As counted on the profile page: first author includes sole-authored publications; last author needs 2+ authors.
    const firstN = Number(a.first) || 0;
    const soleN = Number(a.solo) || 0;
    const lastN = Number(a.last) || 0;
    const roles = [];
    if (firstN > 0) roles.push(`first author on ${fmt(firstN)}${soleN > 0 && soleN <= firstN ? ` (${fmt(soleN)} of them sole-authored)` : ""}`);
    else if (soleN > 0) roles.push(`sole author on ${fmt(soleN)}`);
    if (lastN > 0) roles.push(`last author on ${fmt(lastN)}`);
    if (roles.length) {
      const of = snap.partial || snap.excludedCount ? `of the ${fmt(n)} publications covered` : `of the ${fmt(n)} publications`;
      s.push(`${first ? "I am" : `${who} is`} ${listJoin(roles)} ${of}.`);
    }
    if (period && Number.isInteger(period.from)) {
      const pubs = Number(period.publications) || 0;
      let line = `Since ${period.from}, the start of the review period, ${plural(pubs, "publication")} ${pubs === 1 ? "has" : "have"} appeared`;
      if (period.citationsReceived != null) line += `, and ${first ? "my" : "the"} profile has received ${plural(period.citationsReceived, "citation")}${period.citationsFrom !== period.from ? ` since ${period.citationsFrom}` : ""}`;
      s.push(`${line}.`);
      const t = period.top;
      if (t && pubs > 1 && t.citations > 0) {
        const where = [t.venue, t.year].filter(Boolean).join(", ");
        s.push(`The most cited of them is “${t.title}”${where ? ` (${where})` : ""}, with ${plural(t.citations, "citation")}.`);
      }
    } else {
      const recentStart = now.getFullYear() - 4;
      const recent = papers.filter((p) => p.year != null && p.year >= recentStart).length;
      if (recent > 0 && y0 != null && y0 < recentStart) {
        s.push(`Since ${recentStart}, ${plural(recent, "publication")} ${recent === 1 ? "has" : "have"} appeared.`);
      }
    }
    const co = frequentCoauthors(papers, realName).slice(0, 3);
    if (co.length === 1) {
      s.push(`${first ? "My most frequent" : "The most frequent"} co-author is ${co[0].name} (${plural(co[0].count, "publication")}).`);
    } else if (co.length) {
      s.push(`${first ? "My frequent" : "Frequent"} co-authors include ${listJoin(co.map((c, i) => `${c.name} (${i === 0 ? plural(c.count, "publication") : fmt(c.count)})`))}.`);
    }
    if (s.length) paras.push(s.join(" "));
  }
  return paras;
}

export const SUMMARY_NOTE = "Drafted by Scholar Utility Belt from the figures on the profile page. Check it against the profile and edit it before you use it.";
