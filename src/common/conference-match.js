// Conference names. The same conference is printed a different way every year and by every publisher ("Proceedings of the
// 49th Annual ACM SIGACT Symposium on Theory of Computing", "ACM Symposium on Theory of Computing"), so an exact string
// match misses most of them, and a prefix match gives one conference another's rank ("ACM International Conference on
// Multimedia" is not "... Multimedia in Asia").
//
// The rule here: take off only what changes from year to year or names a sponsor, then the remaining words must be EQUAL,
// in order. Words that make a volume something other than the main proceedings (workshops, companion, extended abstracts,
// posters, a track name) are never taken off, so such a volume cannot equal the main conference. No overlap score and no
// edit distance: a missing badge is better than another venue's.
// Everything is local; no network calls.

const SPECIAL_LETTERS = { "ø": "o", "ł": "l", "đ": "d", "ð": "d", "þ": "th", "ß": "ss", "æ": "ae", "œ": "oe", "ı": "i" };
/** Lowercase, with accents taken off the letter they sit on ("française" to "francaise"), so both spellings agree. */
export function foldLatin(s) {
  const t = String(s || "").toLowerCase();
  // eslint-disable-next-line no-control-regex
  if (/^[\x00-\x7f]*$/.test(t)) return t;
  return t.normalize("NFKD").replace(/\p{M}+/gu, "").replace(/[øłđðþßæœı]/g, (c) => SPECIAL_LETTERS[c]);
}

// Editors' notes inside a list's own names: "(was NIPS)", "(previously IWPC, changed in 2006)", "(merged with DIMEA ...)".
const LIST_NOTE = /\((?:[^()]|\([^()]*\))*\b(?:was|were|previously|formerly|former|now|merged|merger|merge|joined|combined|changed|chnaged|prior to|also known as|amalgamation|incorporating|includings?|sharing|removed)\b(?:[^()]|\([^()]*\))*\)?/gi;
/** A list's name without the quotes and notes around it. */
export function cleanListName(name) {
  return String(name || "").replace(/^\s*"+|"+\s*$/g, "").replace(LIST_NOTE, " ").replace(/\s+/g, " ").trim();
}

const SPONSORS = new Set(["acm", "ieee", "cvf", "rsj", "ifip", "usenix", "siam", "iapr", "iet", "spie", "asme", "aiaa", "ims",
  "eurographics", "springer", "wic", "esa", "eatcs", "aaai", "isca", "embs", "comsoc"]);
const isSponsor = (w) => SPONSORS.has(w) || /^sig(?!nal|nature|nific|ma|ht|ns?$)[a-z]{2,9}$/.test(w);
// A SIG is part of ACM.
const sponsorFamily = (w) => (w.startsWith("sig") ? "acm" : w === "cvf" || w === "embs" || w === "comsoc" ? "ieee" : w);

// Only words that never tell two venues apart. "in" and "and" stay: "Artificial Intelligence in Education" and "Artificial
// Intelligence and Education" are different conferences.
const STOP = new Set(["the", "of", "on", "a", "an"]);
const EDITION = new Set(["annual", "proceedings", "proceeding", "proc"]);
const EXPAND = new Map([["conf", "conference"], ["intl", "international"], ["int", "international"], ["symp", "symposium"]]);
const ORDINAL_UNIT = new Set(["first", "second", "third", "fourth", "fifth", "sixth", "seventh", "eighth", "ninth", "tenth",
  "eleventh", "twelfth", "thirteenth", "fourteenth", "fifteenth", "sixteenth", "seventeenth", "eighteenth", "nineteenth",
  "twentieth", "thirtieth", "fortieth", "fiftieth", "sixtieth", "seventieth", "eightieth", "ninetieth", "hundredth"]);
const ORDINAL_TENS = new Set(["twenty", "thirty", "forty", "fifty", "sixty", "seventy", "eighty", "ninety"]);
const ROMAN = /^(?=[ivxl]+$)(?:xl|l?x{0,3})(?:ix|iv|v?i{0,3})$/;
const EVENT_WORD = /\b(?:conferences?|conf|symposium|symposia|symp|workshop|congress|meeting|colloquium|convention|interspeech|proceedings|proc)\b/;
export const looksLikeConference = (s) => EVENT_WORD.test(foldLatin(s));

// Labels of the main volumes, which do not make a volume something else. "Volume 5: Industry Track" keeps its words.
const MAIN_VOLUME = /\b(?:volume|vol|v)\.?\s*(?:\d+|[ivx]+)\b\s*:?|\b(?:long|short|full|research|technical) papers\b|\bmain (?:conference|volume|track)\b/g;

const compact = (s) => foldLatin(s).replace(/[^a-z0-9]+/g, "");
const compactWords = (s) => new Set(foldLatin(s).replace(/[^a-z0-9]+/g, " ").trim().split(" "));
/** "CHI '21", "WWW 2018", "ICDE-2019" and "ICIS 2024-Summer I" to "chi", "www", "icde", "icis". */
const SEASON = /(?:19|20)\d{2}[\s-]+(?:spring|summer|fall|autumn|winter)\b/i;
const acronymKey = (s) => compact(String(s || "").replace(/((?:19|20)\d{2})[\s-]+(?:spring|summer|fall|autumn|winter)(?:[\s-]+[ivx]+)?\s*$/i, "$1").replace(/[\s'’:_-]*(?:(?:19|20)\d{2}|['’]\s?\d{2})\s*$/, ""));

function readName(name) {
  const text = foldLatin(name).replace(/&/g, " and ").replace(/\bint['’]l\b/g, "international").replace(/\bieee[-\s](?:cs|computer society)\b/g, "ieee").replace(/['’]\s?\d{2}\b/g, " ").replace(MAIN_VOLUME, " ");
  const words = text.replace(/[^a-z0-9]+/g, " ").trim().split(" ").filter(Boolean).map((w) => EXPAND.get(w) || w);
  const sponsors = new Set();
  const kept = [];
  for (let i = 0; i < words.length; i++) {
    const w = words[i];
    if (/^(?:19|20)\d{2}$/.test(w) || /^\d+(?:st|nd|rd|th)$/.test(w) || EDITION.has(w) || STOP.has(w)) continue;
    // An edition in words or Roman numerals stands in front of the name ("IEEE Seventh International Conference",
    // "XXXVII Brazilian Symposium"); inside it the word names something ("Second Language Acquisition").
    if (kept.every(([, sp]) => sp) && (ORDINAL_UNIT.has(w) || (ORDINAL_TENS.has(w) && ORDINAL_UNIT.has(words[i + 1])) || ROMAN.test(w))) continue;
    if (isSponsor(w)) { sponsors.add(sponsorFamily(w)); kept.push([w, true]); continue; }
    kept.push([w, false]);
  }
  while (kept.length && /^\d+$/.test(kept[kept.length - 1][0])) kept.pop();
  return { kept, sponsors };
}
const strictKey = (kept) => kept.filter(([, sp]) => !sp).map(([w]) => w).join(" ");
const GENERIC = new Set(["international", "conference", "symposium", "meeting", "joint", "technical", "congress"]);
const subjectOf = (key) => key.split(" ").filter((w) => !GENERIC.has(w)).join(" ");
const EVENT_TYPE = new Set(["conference", "symposium", "meeting", "congress"]);
const eventType = (key) => key.split(" ").find((w) => EVENT_TYPE.has(w)) || "";

/** Mostly the same words, counted over the words of both: a short name inside a longer one is not the same conference. */
function similar(a, b) {
  const wordsOf = (s) => new Set(s.split(" ").filter((w) => !["and", "in", "for", "to", "with"].includes(w)));
  const A = wordsOf(a);
  const B = wordsOf(b);
  let n = 0;
  for (const w of A) if (B.has(w)) n++;
  return n / (A.size + B.size - n) >= 0.6;
}

// Official proceedings titles that share too few words with the list's own name for the rules below. `list` is words that
// must be in the list's name, so that a reused acronym cannot take the title. A title that starts with ACM needs an ACM
// (or SIG) in the venue text: plain "International Conference on Multimedia" is not known to be ACM Multimedia.
const OFFICIAL_TITLES = [
  { acronyms: ["sigmod"], list: "management data", titles: ["International Conference on Management of Data"], dated: true },
  { acronyms: ["www"], list: "world wide web", titles: ["ACM Web Conference", "ACM on Web Conference", "The Web Conference", "World Wide Web Conference", "International Conference on World Wide Web", "International World Wide Web Conference"] },
  { acronyms: ["pods"], list: "principles database systems", titles: ["ACM Symposium on Principles of Database Systems"] },
  { acronyms: ["sigcse"], list: "computer science education", titles: ["ACM Technical Symposium on Computer Science Education"] },
  { acronyms: ["acmmm", "mm"], list: "multimedia", titles: ["ACM International Conference on Multimedia", "ACM Multimedia Conference", "ACM on Multimedia Conference", "ACM Multimedia"] },
  { acronyms: ["acl"], list: "computational linguistics", titles: ["Annual Meeting of the Association for Computational Linguistics", "Annual Meeting of the Association for Computational Linguistics and the International Joint Conference on Natural Language Processing"] },
  { acronyms: ["emnlp"], list: "empirical methods", titles: ["Conference on Empirical Methods in Natural Language Processing and the International Joint Conference on Natural Language Processing"] },
  { acronyms: ["naacl"], list: "computational linguistics", titles: ["Conference of the North American Chapter of the Association for Computational Linguistics", "Conference of the North American Chapter of the Association for Computational Linguistics: Human Language Technologies", "Conference of the Nations of the Americas Chapter of the Association for Computational Linguistics: Human Language Technologies"] },
  { acronyms: ["eacl"], list: "computational linguistics", titles: ["Conference of the European Chapter of the Association for Computational Linguistics"] },
  { acronyms: ["cscw"], list: "computer supported cooperative work", titles: ["ACM Conference on Computer Supported Cooperative Work and Social Computing"] },
  { acronyms: ["eurosys"], list: "eurosys", titles: ["European Conference on Computer Systems"] },
  { acronyms: ["jcdl"], list: "digital libraries", titles: ["ACM Joint Conference on Digital Libraries", "Joint Conference on Digital Libraries"] },
  { acronyms: ["sigcomm"], list: "computer communication", titles: ["ACM Conference on Special Interest Group on Data Communication"] },
  { acronyms: ["asiaccs"], list: "computer communications security", titles: ["ACM Asia Conference on Computer and Communications Security", "ACM Symposium on Information, Computer and Communications Security"] },
  { acronyms: ["socg"], list: "computational geometry", titles: ["Annual Symposium on Computational Geometry"] },
  { acronyms: ["icer"], list: "computing education research", titles: ["ACM Conference on International Computing Education Research"] },
  { acronyms: ["buildsys"], list: "energy efficient built environments", titles: ["ACM International Conference on Embedded Systems for Energy-Efficient Built Environments"] },
  { acronyms: ["icmi"], list: "multimodal interaction", titles: ["International Conference on Multimodal Interfaces"] },
  { acronyms: ["gecco"], list: "evolutionary", titles: ["Genetic and Evolutionary Computation Conference", "Annual Conference on Genetic and Evolutionary Computation"] },
  { acronyms: ["date"], list: "design automation test europe", titles: ["Conference on Design, Automation and Test in Europe", "Design, Automation & Test in Europe Conference & Exhibition"] },
  { acronyms: ["pact"], list: "compilation techniques", titles: ["International Conference on Parallel Architectures and Compilation Techniques"] },
  { acronyms: ["group"], list: "supporting group work", titles: ["International Conference on Supporting Group Work"] },
  { acronyms: ["mmasia"], list: "multimedia asia", titles: ["ACM Multimedia Asia", "ACM Multimedia Asia Conference"] },
  { acronyms: ["fse"], list: "foundations software engineering", titles: ["Joint Meeting of the European Software Engineering Conference and the ACM SIGSOFT Symposium on the Foundations of Software Engineering", "ACM Joint Meeting on European Software Engineering Conference and Symposium on the Foundations of Software Engineering", "ACM SIGSOFT International Symposium on Foundations of Software Engineering", "Joint Meeting on Foundations of Software Engineering"] },
].map((o) => ({ ...o, list: o.list.split(" "), titles: o.titles.map((t) => { const r = readName(t); return { key: strictKey(r.kept), acm: r.sponsors.has("acm") }; }) }));

/**
 * Index one list. `rows` is [name, rank] pairs, the name as the list prints it with "|" between its other names; a later
 * row for the same conference replaces the earlier one when it comes from another `edition` (the current CORE list is read
 * after the older one). Rows of one edition that disagree leave no rank, in whatever order they come; the same row given
 * twice is the reader's own correction, and its last rank counts. Ranks are kept
 * even when they are not letters ("Journal Published"), because such a row still shares its acronym with others.
 */
export function buildConferenceIndex(rows, { knownAcronyms = null } = {}) {
  const entries = [];
  const byKey = new Map(); // strict key -> entries
  const bySubject = new Map(); // key without "international", "conference" and the like -> entries
  const byOfficial = new Map(); // curated official title -> { entry, acm }
  const byAcronym = new Map(); // acronym -> entries
  const byTitle = new Map(); // whole title -> entry, for names too short to have a key ("ACM Multimedia")
  const put = (map, key, entry) => {
    if (!key) return;
    const at = map.get(key);
    if (!at) map.set(key, [entry]);
    else if (!at.includes(entry)) at.push(entry);
  };
  // A word that also stands inside other names ("systems", "data") is not taken for an acronym at the end of one.
  const inside = new Set();
  if (knownAcronyms) for (const [name] of rows) for (const w of String(name).toLowerCase().split(/[^a-z0-9]+/).slice(0, -1)) inside.add(w);
  for (const [rawName, rank, edition = ""] of rows) {
    const parts = String(rawName || "").split("|").map(cleanListName).filter(Boolean);
    if (!parts.length) continue;
    const acronyms = new Set();
    const keys = new Set();
    const sponsors = new Set();
    const former = new Set();
    const names = new Set(); // every word of each name, sponsors too, run together
    // "Advances in Neural Information Processing Systems (was NIPS)": the former acronym still names it.
    for (const m of String(rawName).matchAll(/\((?:was|previously|formerly)\s+([A-Z][A-Za-z]*[A-Z][A-Za-z]*)\b(?!\s+[a-z])/g)) former.add(acronymKey(m[1]));
    for (const [i, part] of parts.entries()) {
      // An acronym the list prints in brackets inside the name: "Annual Conference (AMCIS)".
      const inner = part.match(/\(([A-Za-z][A-Za-z0-9&/ -]{1,12})\)/);
      if (inner && !isSponsor(compact(inner[1]))) acronyms.add(acronymKey(inner[1]));
      if (i > 0 && !/\s\S+\s/.test(part)) { acronyms.add(acronymKey(part)); if (!/\s/.test(part)) continue; }
      const { kept, sponsors: sp } = readName(part.replace(/\([^()]*\)/g, " "));
      // A stored key can end in its acronym ("... mobile computing and networking mobicom").
      const last = kept.length > 3 ? kept[kept.length - 1][0] : "";
      if (last && !inside.has(last) && knownAcronyms?.has(last)) { acronyms.add(last); kept.pop(); }
      const key = strictKey(kept);
      names.add(kept.map(([w]) => w).join(""));
      if (key.includes(" ")) keys.add(key);
      for (const s of sp) sponsors.add(s);
    }
    if (!keys.size && !acronyms.size && !/\s/.test(parts[0])) acronyms.add(acronymKey(parts[0])); // a row that is only "DSN"
    acronyms.delete("");
    const keyList = [...keys];
    // The same conference in an older edition of the list: same key, or same acronym and mostly the same words.
    let entry = null;
    // "SIAM International Conference on Data Mining" (SDM) and "IEEE International Conference on Data Mining" (ICDM).
    const sponsorsMeet = (e) => !e.sponsors.size || !sponsors.size || [...sponsors].some((s) => e.sponsors.has(s));
    const compatible = (e) => {
      if (!sponsorsMeet(e)) return false;
      // CCF ranks both the journal "World Wide Web" and the conference.
      if (e.edition === edition && looksLikeConference(e.title) !== looksLikeConference(parts[0])) return false;
      if (!e.acronyms.size || !acronyms.size || e.edition !== edition) return true;
      // "KDD" and "SIGKDD", "HOT CHIPS" and "HOTCHIPS (HCS)" are one conference; "KDD" and "WKDD" are not.
      const plain = (a) => a.replace(/^(?:sig|acm|ieee|usenix)(?=[a-z0-9]{2})/, "");
      return [...acronyms].some((a) => [...e.acronyms].some((b) => plain(a).startsWith(plain(b)) || plain(b).startsWith(plain(a))));
    };
    const title = compact(parts[0]);
    const sameTitle = byTitle.get(title);
    if (sameTitle && compatible(sameTitle)) entry = sameTitle;
    for (const k of keyList) entry ||= (byKey.get(k) || []).find(compatible) || null;
    if (!entry) {
      for (const a of acronyms) entry ||= (byAcronym.get(a) || []).find((e) => compatible(e) && e.keys.some((x) => keyList.some((y) => similar(subjectOf(x) || x, subjectOf(y) || y)))) || null;
    }
    if (entry) {
      if (entry.edition !== edition) entry.ranks.clear();
      entry.edition = edition;
      entry.title = parts[0];
      for (const k of keyList) if (!entry.keys.includes(k)) entry.keys.push(k);
      for (const a of acronyms) entry.acronyms.add(a);
      for (const s of sponsors) entry.sponsors.add(s);
      for (const n of names) entry.names.add(n);
      for (const a of former) entry.former.add(a);
    } else {
      entry = { title: parts[0], rank: "", ranks: new Map(), edition, keys: keyList, names, acronyms, former, sponsors };
      entries.push(entry);
    }
    entry.ranks.set(rawName, rank);
    byTitle.set(title, entry);
    for (const k of entry.keys) { put(byKey, k, entry); put(bySubject, subjectOf(k), entry); }
    for (const a of entry.acronyms) put(byAcronym, a, entry);
  }
  for (const e of entries) {
    const ranks = new Set(e.ranks.values());
    if (ranks.size === 1) [e.rank] = ranks;
    // The h5 list holds some conferences twice, once with SCImago's all-time H index (CVPR 422 and 601). A five-year count
    // is never above the all-time one, so the smaller is the h5-index; when they are far apart, neither can be trusted.
    else if ([...ranks].every((x) => typeof x === "number") && Math.max(...ranks) <= 3 * Math.min(...ranks)) e.rank = Math.min(...ranks);
  }
  // After the current acronyms, so that a former one never takes another conference's.
  const heldNow = new Set(byAcronym.keys());
  for (const e of entries) for (const a of e.former) if (!heldNow.has(a)) { put(byAcronym, a, e); e.acronyms.add(a); }
  for (const o of OFFICIAL_TITLES) {
    const holders = new Set(o.acronyms.flatMap((a) => byAcronym.get(a) || []).filter((e) => { const w = compactWords(e.title); return o.list.every((x) => w.has(x)); }));
    // Lists without acronyms (the Scholar h5-index) are found by one of the official titles itself.
    if (!holders.size) for (const t of o.titles) for (const e of byKey.get(t.key) || []) if (!t.acm || e.sponsors.has("acm")) holders.add(e);
    if (holders.size > 1) for (const e of holders) if (!looksLikeConference(e.title)) holders.delete(e);
    if (holders.size !== 1) continue;
    const entry = [...holders][0];
    for (const t of o.titles) byOfficial.set(t.key, { entry, acm: t.acm, dated: o.dated, acronyms: o.acronyms });
    for (const a of o.acronyms) if (!byAcronym.has(a)) { byAcronym.set(a, [entry]); entry.acronyms.add(a); }
  }
  return { entries, byKey, bySubject, byOfficial, byAcronym };
}

// Words that say a volume is not the main proceedings. In brackets or after a dash they stay part of the name, however
// they are capitalised: "(CVPR) (POSTERS)", "(ICIS) (TREOs)", "- Industry Track".
export const SEPARATE_VOLUME = /work-?shops?|wkshps?|companion|adjunct|treos?|abstracts?|posters?|demo|tutorial|consortium|findings|track|proceedings|papers|industry|student|doctoral|late.breaking|challenge|expo\b|satellite/i;

// Acronyms the venue text itself prints: in brackets, after a dash at the end, or in front of the name with a year.
/** Longer than any venue Scholar prints; past it the text is not one, and the patterns here would take long over it. */
export const MAX_VENUE = 1000;
const LEADING_ACRONYM = /^\s*(?:(?:IEEE|ACM)\s+)?([A-Z][\w+&/-]{1,12}?)\s*['’]?\s?(?:(?:19|20)?\d{2})\s*(?::|[-–—]\s|[-–—](?=[A-Z]|(?:19|20)\d{2}\b))/;
function printedAcronyms(venue) {
  const out = [];
  const s = String(venue || "");
  for (const m of s.matchAll(/\(([^()]{2,40})\)/g)) {
    const t = m[1].trim();
    if (/^(?:vol|volume|cat|part|no)\b/i.test(t) || SEPARATE_VOLUME.test(t) || isSponsor(compact(t))) continue;
    // A bracket with several capitals and no ordinary words: "(CVPR)", "(ICSE-SEIP)", "(CVPR 2019)", "(PerCom Workshops)".
    if ((t.match(/[A-Z]/g) || []).length >= 2 && t.split(/\s+/).length <= 3) out.push(acronymKey(t));
  }
  const tail = s.match(/\s[-–—]\s+([A-Za-z][\w+&/@ -]{1,14}?)\s*['’]?\s?(?:(?:19|20)?\d{2})?\s*$/);
  if (tail && !SEPARATE_VOLUME.test(tail[1]) && (tail[1].match(/[A-Z]/g) || []).length >= 2) out.push(acronymKey(tail[1]));
  // Scholar closes the spaces around a dash: "ICASSP 2023-2023 IEEE International Conference on ...".
  const head = s.match(LEADING_ACRONYM);
  if (head && (head[1].match(/[A-Z]/g) || []).length >= 2) out.push(acronymKey(head[1]));
  return out.filter(Boolean);
}

// NeurIPS prints its datasets papers in the main proceedings and names the track after the conference.
const MAIN_TRACK = /[\s,:;(-]*\b(?:evaluations?|datasets?)\s+(?:&|and)\s+(?:datasets?|benchmarks?)\s+track\b\)?\s*$/i;

/** An acronym as print shows one: two capitals, or long enough to be nothing else ("Interspeech"). "Group" is a word. */
const looksLikeAcronym = (s) => (s.match(/[A-Z]/g) || []).length >= 2 || (s.length >= 8 && !/\s/.test(s));

/** "ACM SIGKDD ... Knowledge Discovery and Data Mining": the entry that names ACM, before one that names no sponsor. */
function namedSponsor(entries, sponsors) {
  const named = entries.filter((e) => [...sponsors].some((s) => e.sponsors.has(s)));
  return named.length ? named : entries;
}

/**
 * The list entry for a conference as Scholar prints it, or null. Only complete names: a name Scholar cut short can hide
 * "Workshops" in the part that is missing, so it gets none.
 */
export function matchConference(rawVenue, index, shared = null) {
  if (!index?.entries?.length || /…|\.\.\./.test(rawVenue)) return null;
  let venue = String(rawVenue || "").replace(/\s+/g, " ");
  if (venue.length > MAX_VENUE) return null;
  // USENIX prints the year bare: "(OSDI 20)", "(USENIX Security 21)".
  venue = venue.replace(/\(((?=[^()]*[A-Z][^()]*[A-Z])[A-Za-z][\w+&/@-]*(?: [A-Z][\w+&/@-]*){0,2}) (\d{2})\)/g, "($1 '$2)");
  // Volumes 1 and 2 of ACL, NAACL and the like are the long and short papers; demos, student workshop and tutorials follow.
  // ASPLOS and others split the main papers over more volumes, so the number says nothing there.
  if (/computational linguistics/i.test(venue) && /\bvol(?:ume|\.)?\s*(?:[3-9]|\d{2})\b/i.test(venue)) return null;
  if (/neural information processing/i.test(venue)) venue = venue.replace(MAIN_TRACK, "");
  const printed = printedAcronyms(venue);
  // Take the acronym back out of the name before reading its words: brackets, "CHI '21:" in front, "- WWW '18" at the end.
  let bare = String(venue || "").replace(/\(([^()]{2,40})\)/g, (all, t) => (printed.includes(acronymKey(t)) || /^(?:19|20)\d{2}$/.test(t.trim()) ? " " : ` ${t} `));
  if (printed.length) {
    bare = bare.replace(/\s[-–—]\s+[A-Za-z][\w+&/@ -]{1,14}?\s*['’]?\s?(?:(?:19|20)?\d{2})?\s*$/, (m) => (printed.includes(acronymKey(m.replace(/^\s*[-–—]\s*/, ""))) ? " " : m))
      .replace(LEADING_ACRONYM, " ");
  }
  const { kept, sponsors } = readName(bare);
  const key = strictKey(kept);
  if (!key) return null;
  // An acronym in the text that is not this conference's says it is another one: "(COMM)", "(ICSE-SEIP)".
  // A list writes "IEEE BigData" and "IEEE VIS" where print has "(BigData)" and "(VIS)".
  const agrees = (e) => !e.acronyms.size || printed.every((p) => e.acronyms.has(p) || [...e.sponsors].some((s) => e.acronyms.has(s + p)));
  const sameSponsor = (e) => !sponsors.size || !e.sponsors.size || [...sponsors].some((s) => e.sponsors.has(s));
  const only = (list) => (list.length === 1 ? list[0] : null);

  let official = index.byOfficial.get(key);
  // Without ACM or the acronym, "International Conference on Management of Data" is SIGMOD only with the year in front, as ACM
  // prints it; India's COMAD has the same name and counts its editions ("14th International Conference on ...").
  if (official?.dated && !sponsors.has("acm") && !printed.length && !/^\s*(?:proceedings of the )?(?:19|20)\d{2} international\b/i.test(venue)) official = null;
  const asPrinted = (e) => e.names.has(compact(kept.map(([w]) => w).join("")));
  if (official) {
    // The h5 list has some of these titles as rows of their own. In a rank list the same words can be another conference:
    // CORE's "International Conference on Management of Data" is India's COMAD, and ACM prints that title for SIGMOD.
    const own = !official.acm || sponsors.has("acm") ? (index.byKey.get(key) || []).filter((e) => typeof e.rank === "number" && agrees(e) && asPrinted(e)) : [];
    if (own.length === 1) return own[0];
    // "(EMNLP-IJCNLP)" after the full joint title.
    const joint = / and .*joint conference/.test(key) && printed.every((p) => [...official.entry.acronyms].some((a) => p.startsWith(a) || p.endsWith(a)));
    if ((joint || printed.every((p) => official.entry.acronyms.has(p) || official.acronyms.includes(p))) && (!official.acm || sponsors.has("acm"))) return official.entry;
    // "International Conference on Multimedia" without ACM: not known to be ACM Multimedia, nor anything else.
    if (official.acm && !sponsors.size && !printed.length) return null;
  }
  // One word beside the sponsor's ("SIGGRAPH Asia", "IEEE Visualization"): only the whole name will do.
  if (!key.includes(" ") && kept.length > 1) {
    const whole = kept.map(([w]) => w).join("");
    const named = index.entries.filter((e) => e.names.has(whole) && agrees(e));
    if (named.length) return only(named);
  }
  if (key.includes(" ")) {
    const exact = namedSponsor((index.byKey.get(key) || []).filter((e) => agrees(e) && sameSponsor(e)), sponsors);
    // Without a word like "conference" the text can be a journal's name ("Computer Vision"): sponsors must be equal too.
    const literal = exact.filter(asPrinted);
    if (!looksLikeConference(venue)) return literal.length === 1 ? literal[0] : null;
    if (literal.length === 1) return literal[0];
    // A list may hold the acronym in front of the name: "milcom military communications conference".
    if (!exact.length) for (const p of printed) for (const e of index.byKey.get(`${p} ${key}`) || []) if (sameSponsor(e)) exact.push(e);
    if (exact.length) return exact.every((e) => e.rank === exact[0].rank) ? exact[exact.length - 1] : null;
  }
  // The name carries the conference's acronym as a word ("CHI Conference on Human Factors in Computing Systems"): then the
  // subject must be equal, and only "international", "conference" and the like may differ.
  const words = kept.map(([w]) => w);
  const seen = new Set(printed);
  for (const w of words) seen.add(w);
  const confirmed = new Set();
  for (const a of seen) {
    for (const e of index.byAcronym.get(a) || []) {
      const rest = words.filter((w) => w !== a && !isSponsor(w) && !GENERIC.has(w)).join(" ");
      // Nothing but the acronym and "conference": "Proceedings of the ACM SIGCOMM 2019 Conference".
      if (!sameSponsor(e)) continue;
      // "AAMAS Conference" says as little as "AAMAS 2024": the same acronyms are unsure, unless a sponsor decides.
      const unsure = shared?.has(a) && !(shared.get(a) === "journal" ? isEvent(e) : [...sponsors].some((s) => e.sponsors.has(s)));
      if (!rest && !unsure && words.includes(a) && words.includes("conference") && venue.split(/[^A-Za-z0-9+&/]+/).some((t) => looksLikeAcronym(t) && acronymKey(t) === a) && agrees(e)) confirmed.add(e);
      if (rest && agrees(e) && e.keys.some((k) => subjectOf(k).split(" ").filter((w) => w !== a).join(" ") === rest)) confirmed.add(e);
    }
  }
  if (confirmed.size) return only([...confirmed]);
  // Same subject word for word, with only "international" or the kind of event differing, when something vouches for it:
  //  - the venue names the entry's own sponsor ("ACM SIGKDD Conference on ..." for "ACM International Conference on ..."), or
  //  - the list's name has no kind of event at all ("Architectural Support for Programming Languages and Operating Systems").
  // Without that, "International" in front of a known name is how a different conference is usually named.
  const subject = subjectOf(key);
  if (subject.split(" ").length >= 2) {
    const type = eventType(key);
    const near = (index.bySubject.get(subject) || []).filter((e) => agrees(e) && sameSponsor(e) && e.keys.some((k) => {
      if (subjectOf(k) !== subject) return false;
      const t = eventType(k);
      if (!t) return subject.split(" ").length >= 3;
      return t === type && sponsors.size > 0;
    }));
    if (near.length) return only(near);
  }
  return null;
}

// Acronyms two listed conferences share, where the proceedings themselves settle it: AIS publishes "ICIS 2024 Proceedings",
// while the other ICIS (IEEE/ACIS Computer and Information Science) prints its whole name. The other DSN in CORE is a small
// workshop held at DSN itself.
const BARE_ACRONYM_OWNER = {
  icis: "internationalconferenceoninformationsystems",
  dsn: "ieeeifipinternationalconferenceondependablesystemsandnetworks",
};

/**
 * Acronyms that one list alone cannot tell are unsure. CORE has two conferences called FSE and CCF only one of them; TMI is a
 * conference in CORE and a journal in CCF. "venue": no list may use it. "journal": the journal of the same name may not, so
 * "AAMAS 2024" is the conference and never the journal Autonomous Agents and Multi-Agent Systems.
 */
export function sharedAcronyms(core, ccf, journalRows = []) {
  const shared = new Map();
  for (const index of [core, ccf]) for (const [a, list] of index?.byAcronym || []) if (list.length > 1) shared.set(a, "venue");
  const subject = (key) => (subjectOf(key) || key).replace(/ /g, "");
  const compare = (a, key) => {
    const conference = core?.byAcronym.get(a)?.[0];
    if (conference && !shared.has(a)) shared.set(a, subject(conference.keys[0]) === subject(key) ? "journal" : "venue");
  };
  // A list that keeps its journals apart says which they are; in another, a title without "conference" is taken for one.
  if (journalRows.length) {
    for (const [name] of journalRows) {
      const [title, ...others] = String(name).split("|").map(cleanListName);
      for (const o of others) if (!/\s/.test(o) && !ccf?.byAcronym.has(acronymKey(o))) compare(acronymKey(o), strictKey(readName(title).kept));
    }
  } else for (const [a, [entry]] of ccf?.byAcronym || []) if (!isEvent(entry)) compare(a, entry.keys[0]);
  return shared;
}
const isEvent = (e) => looksLikeConference(e.title) || /special interest group/i.test(e.title);

/**
 * The entry a bare acronym stands for ("CVPR", "NeurIPS 2023", "AMCIS 2024 Proceedings"), or null when the text is more than
 * an acronym or when the acronym belongs to more than one conference in the list (FSE: Foundations of Software
 * Engineering, Fast Software Encryption).
 */
export function matchAcronym(venue, index, shared = null) {
  const s = String(venue || "").replace(/,\s*[a-z]?\d[\d\s,–-]*$/i, "").replace(/^\s*(?:proceedings of (?:the )?|proc\.? (?:of (?:the )?)?)/i, "")
    .replace(/^\s*(?:19|20)\d{2}\s+/, "").replace(/[\s,]+proceedings\s*$/i, "").trim();
  if (!s || s.length > 40) return null;
  // "CHI 2024 (CHI '24)" says it twice.
  const twice = s.match(/^([^()]+?)\s*\(([^()]+)\)$/);
  const text = twice && acronymKey(twice[1]) === acronymKey(twice[2]) ? twice[1] : s;
  if (text.length > 24) return null;
  const name = text.replace(/[\s'’:_-]*(?:(?:19|20)\d{2}|['’]\s?\d{2})\s*$/, "");
  if (!looksLikeAcronym(name)) return null;
  let a = acronymKey(name);
  const allowed = (e) => shared?.get(a) !== "venue" && (shared?.get(a) !== "journal" || isEvent(e));
  // "ACM SIGMOD 2024", "IEEE INFOCOM 2018": the sponsor must be the entry's. "IEEE ICIS" is not the information systems ICIS.
  const sponsor = index?.byAcronym?.has(a) ? null : name.match(/^((?:ACM|IEEE|USENIX)(?:\/[A-Z]{3,6})*)\s+/);
  if (sponsor) {
    a = acronymKey(name.slice(sponsor[0].length));
    const all = index?.byAcronym?.get(a) || [];
    const own = all.filter((e) => sponsor[1].toLowerCase().split("/").some((s) => e.sponsors.has(s)));
    if (own.length) return own.length === 1 ? own[0] : null;
    return all.length === 1 && !all[0].sponsors.size && allowed(all[0]) ? all[0] : null;
  }
  const list = index?.byAcronym?.get(a) || [];
  // "ICIS 2024-Summer I" is IEEE/ACIS's: the information systems conference meets once a year.
  const unsure = list.length > 1 || shared?.get(a) === "venue";
  if (unsure && SEASON.test(text)) return null;
  const owner = Object.hasOwn(BARE_ACRONYM_OWNER, a) && BARE_ACRONYM_OWNER[a];
  const owned = owner && index?.entries?.find((e) => compact(e.title.replace(/\([^()]*\)/g, "")) === owner);
  // "ICIS 2024 Proceedings" is how AISeL prints it; "ICIS 2024" alone is only most likely this one, and is shown as a close match.
  if (owned) return unsure && !/\bproceedings\b/i.test(venue) ? { ...owned, assumed: true } : owned;
  if (!unsure) return list[0] && allowed(list[0]) ? list[0] : null;
  // Others stay undecided: DAC is Design Automation and also Digital Arts and Culture.
  return list.find((e) => compact(e.title.replace(/\([^()]*\)/g, "")) === a) || null;
}
