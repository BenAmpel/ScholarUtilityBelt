// Search string translator: pure text logic, no network, no storage.
//
// A search is a list of concept blocks. Terms inside a block are joined with OR, blocks are joined with AND,
// and an optional NOT block is excluded. The same search is written out in the syntax of Google Scholar,
// PubMed, Scopus and Web of Science, plus a plain Boolean string. Where a target cannot express something
// exactly, the result carries a warning that says so. Nothing is invented: a truncated term is never expanded
// unless the user typed the variants themselves.
//
// The syntax rules used here are the ones documented in the page's "Syntax notes" (SYNTAX_DATE).

export const SYNTAX_DATE = "2026-12";
export const SCHOLAR_QUERY_LIMIT = 256;
export const MAX_SAVED_SEARCHES = 50;
export const MAX_BLOCKS = 20;
export const MAX_TERMS_PER_BLOCK = 100;
export const MAX_TERM_CHARS = 200;
export const MAX_NAME_CHARS = 120;
export const MAX_VARIANT_TEXT_CHARS = 5000;

export const SCOPES = ["title", "tiab"];

export const TARGETS = [
  { id: "scholar", label: "Google Scholar" },
  { id: "pubmed", label: "PubMed" },
  { id: "scopus", label: "Scopus" },
  { id: "wos", label: "Web of Science" },
  { id: "plain", label: "Plain Boolean" }
];

// Words that would be read as an operator if left bare.
const RESERVED = new Set(["and", "or", "not", "near", "same"]);

// Characters that are structure in the target's syntax. They cannot be escaped, so they are replaced by a space.
const STRUCTURAL = {
  scholar: /[()"]/g,
  pubmed: /[()[\]"]/g,
  scopus: /[(){}"]/g,
  wos: /[()"]/g,
  plain: /[()"]/g
};

const SIMPLE_WORD = /^[\p{L}\p{N}_*?]+$/u;

function squash(s) {
  // Straighten curly quotes, drop control and zero-width characters, collapse white space.
  return String(s == null ? "" : s)
    .normalize("NFC")
    .replace(/[\u201C\u201D\u201E\u201F\u2033\u00AB\u00BB]/g, '"')
    .replace(/[\u2018\u2019\u201A\u201B\u2032]/g, "'")
    // eslint-disable-next-line no-control-regex
    .replace(/[\u0000-\u0008\u000B\u000C\u000E-\u001F\u007F\u200B-\u200D\u2060\uFEFF]/g, "")
    .replace(/\s+/g, " ")
    .trim();
}

/** Split typed text into terms: one per line or separated by semicolons. Commas are left alone. */
export function splitTerms(text) {
  if (Array.isArray(text)) return text.map((t) => String(t == null ? "" : t));
  return String(text == null ? "" : text).split(/[\n\r;]+/);
}

/**
 * Read one typed term. Surrounding double quotes mean the user wants a phrase.
 * Returns null when nothing usable is left.
 */
export function parseTerm(raw) {
  let s = squash(raw);
  if (!s) return null;
  let quoted = false;
  let strippedInner = false;
  if (s.length >= 2 && s.startsWith('"') && s.endsWith('"')) {
    quoted = true;
    s = s.slice(1, -1);
  }
  if (s.includes('"')) {
    strippedInner = true;
  }
  s = squash(s.replace(/"/g, " "));
  if (!s) return null;
  let truncated = false;
  if (s.length > MAX_TERM_CHARS) {
    s = s.slice(0, MAX_TERM_CHARS).trim();
    truncated = true;
  }
  const wild = wildcardKind(s);
  return { text: s, quoted, phrase: /\s/.test(s), wildcard: wild, strippedInner, tooLong: truncated };
}

/**
 * "none": no wildcard. "end": every wildcard is a single * at the end of a word (truncation).
 * "lead": a wildcard begins a word. "inner": any other * or ?.
 */
export function wildcardKind(text) {
  if (!/[*?]/.test(text)) return "none";
  const words = String(text).split(/\s+/);
  let lead = false;
  let inner = false;
  for (const w of words) {
    if (!/[*?]/.test(w)) continue;
    if (/^[*?]/.test(w)) lead = true;
    else if (!/^[^*?]+\*$/.test(w)) inner = true;
  }
  if (lead) return "lead";
  if (inner) return "inner";
  return "end";
}

function normKey(s) {
  return squash(s).toLowerCase();
}

/** Parse the optional Scholar variants text: lines like `model* = model | models | modelling`. */
export function parseVariants(text) {
  const out = {};
  const lines = String(text == null ? "" : text).slice(0, MAX_VARIANT_TEXT_CHARS).split(/\r?\n/);
  for (const line of lines) {
    const i = line.indexOf("=");
    if (i < 1) continue;
    const key = normKey(line.slice(0, i).replace(/^"|"$/g, ""));
    if (!key || !/[*?]/.test(key)) continue;
    const vals = line
      .slice(i + 1)
      .split(/[|;,]/)
      .map((v) => v.trim())
      .filter(Boolean);
    if (vals.length) out[key] = vals;
  }
  return out;
}

// ── Block cleaning ───────────────────────────────────────────────────────────

function cleanScope(scope) {
  return scope === "title" ? "title" : "tiab";
}

/**
 * Turn raw input into parsed blocks. Empty blocks are dropped. Returns { blocks, not, warnings }
 * where each block is { scope, terms: [parsed term] }. Duplicate terms (ignoring case) are removed.
 */
export function cleanSearch(spec) {
  const warnings = [];
  const input = spec && typeof spec === "object" ? spec : {};
  const rawBlocks = Array.isArray(input.blocks) ? input.blocks : [];

  const readBlock = (b, label) => {
    if (!b || typeof b !== "object") return null;
    const seen = new Set();
    const terms = [];
    let dup = 0;
    let capped = false;
    for (const raw of splitTerms(b.terms)) {
      const t = parseTerm(raw);
      if (!t) continue;
      if (t.tooLong) warnings.push(`${label}: a term was longer than ${MAX_TERM_CHARS} characters and was cut.`);
      const key = t.text.toLowerCase();
      if (seen.has(key)) { dup++; continue; }
      if (terms.length >= MAX_TERMS_PER_BLOCK) { capped = true; continue; }
      seen.add(key);
      terms.push(t);
    }
    if (dup) warnings.push(`${label}: ${dup} duplicate term${dup === 1 ? "" : "s"} removed.`);
    if (capped) warnings.push(`${label}: only the first ${MAX_TERMS_PER_BLOCK} terms are used.`);
    if (!terms.length) return null;
    return { scope: cleanScope(b.scope), terms };
  };

  const blocks = [];
  let n = 0;
  for (const b of rawBlocks) {
    n++;
    if (blocks.length >= MAX_BLOCKS) {
      warnings.push(`Only the first ${MAX_BLOCKS} blocks are used.`);
      break;
    }
    const r = readBlock(b, `Block ${n}`);
    if (r) blocks.push(r);
  }
  const not = input.not ? readBlock(input.not, "NOT block") : null;
  return { blocks, not, warnings };
}

// ── Per-target term writing ──────────────────────────────────────────────────

// Replace characters that are structure in the target's syntax. Returns the cleaned text or null when empty.
function scrub(text, target, ctx) {
  const re = STRUCTURAL[target];
  const cleaned = squash(text.replace(re, " "));
  if (cleaned !== text) ctx.warn(`Characters that act as syntax in ${labelOf(target)} were replaced by spaces in "${text}".`);
  if (!cleaned || !/[\p{L}\p{N}]/u.test(cleaned)) {
    ctx.warn(`"${text}" had nothing left to search after removing syntax characters and was dropped.`);
    return null;
  }
  return cleaned;
}

function labelOf(id) {
  const t = TARGETS.find((x) => x.id === id);
  return t ? t.label : id;
}

function needsQuotes(term, text) {
  if (term.quoted || term.phrase) return true;
  if (RESERVED.has(text.toLowerCase())) return true;
  return !SIMPLE_WORD.test(text);
}

function makeCtx() {
  const warnings = [];
  const seen = new Set();
  return {
    warnings,
    warn(msg) {
      if (!seen.has(msg)) { seen.add(msg); warnings.push(msg); }
    }
  };
}

/** The text of one term in the target's syntax, without any field tag. Returns null if dropped. */
function writeTerm(term, target, ctx, opts) {
  const text = scrub(term.text, target, ctx);
  if (text == null) return null;
  const wc = wildcardKind(text);
  const quote = needsQuotes(term, text);

  if (target === "pubmed") {
    if (wc === "lead" || wc === "inner") {
      ctx.warn(`PubMed only accepts * at the end of a word; the wildcard in "${text}" was kept as typed and PubMed may ignore it. List the spellings you want as separate terms.`);
    } else if (wc === "end" && /\s/.test(text)) {
      ctx.warn(`PubMed does not reliably expand * inside a quoted phrase ("${text}"). Check Search details, or list the phrase variants as separate terms.`);
    } else if (wc === "end" && quote) {
      ctx.warn(`"${text}" was quoted because of punctuation, and PubMed may not expand * inside quotes. Check Search details.`);
    }
    if (/\?/.test(text)) ctx.warn(`PubMed has no single-character wildcard (?); "${text}" was kept as typed.`);
    return quote ? `"${text}"` : text;
  }

  if (target === "scopus") {
    if (wc === "lead") ctx.warn(`Scopus may reject a wildcard at the start of a word ("${text}").`);
    if (wc !== "none" && quote) ctx.warn(`Scopus: check that the wildcard in the quoted term "${text}" behaves as intended; wildcards are not allowed in exact {} phrases.`);
    if (opts.scopusPhrase === "exact") {
      if (wc !== "none") return quote ? `"${text}"` : text;
      return `{${text}}`;
    }
    return quote ? `"${text}"` : text;
  }

  if (target === "wos") {
    if (wc === "lead") ctx.warn(`Web of Science limits a wildcard at the start of a word ("${text}"); it needs several characters after it. Check the result count.`);
    return quote ? `"${text}"` : text;
  }

  // Scholar and plain
  return quote ? `"${text}"` : text;
}

function writeTerms(terms, target, ctx, opts) {
  const out = [];
  for (const t of terms) {
    const w = writeTerm(t, target, ctx, opts);
    if (w != null) out.push(w);
  }
  return out;
}

function group(items, joiner) {
  if (items.length === 0) return "";
  if (items.length === 1) return items[0];
  return `(${items.join(joiner)})`;
}

// ── Targets ──────────────────────────────────────────────────────────────────

function writePlain(clean, opts) {
  const ctx = makeCtx();
  const parts = [];
  for (const b of clean.blocks) {
    const g = group(writeTerms(b.terms, "plain", ctx, opts), " OR ");
    if (g) parts.push(g);
  }
  let query = parts.join(" AND ");
  if (clean.not) {
    const g = group(writeTerms(clean.not.terms, "plain", ctx, opts), " OR ");
    if (g && query) query += ` AND NOT ${g}`;
    else if (g) ctx.warn("A NOT block needs at least one other block; it was left out.");
  }
  if ([...clean.blocks, ...(clean.not ? [clean.not] : [])].some((b) => b.scope === "title")) {
    ctx.warn("A plain string has no field restriction, so title-only scope is not expressed.");
  }
  return { query, warnings: ctx.warnings };
}

function pubmedTag(scope) {
  return scope === "title" ? "[ti]" : "[tiab]";
}

function writePubmed(clean, opts) {
  const ctx = makeCtx();
  const blockText = (b) => {
    const tag = pubmedTag(b.scope);
    const items = writeTerms(b.terms, "pubmed", ctx, opts).map((t) => t + tag);
    return group(items, " OR ");
  };
  const parts = clean.blocks.map(blockText).filter(Boolean);
  let query = parts.join(" AND ");
  if (clean.not) {
    const g = blockText(clean.not);
    if (g && query) query += ` NOT ${g}`;
    else if (g) ctx.warn("A NOT block needs at least one other block; it was left out.");
  }
  if (query) {
    if ([...clean.blocks, ...(clean.not ? [clean.not] : [])].some((b) => b.scope === "tiab")) {
      ctx.warn("[tiab] covers title and abstract only. Author keywords and MeSH headings are not searched by it.");
    }
  }
  return { query, warnings: ctx.warnings };
}

function writeScopus(clean, opts) {
  const ctx = makeCtx();
  const blockText = (b) => {
    const items = writeTerms(b.terms, "scopus", ctx, opts);
    if (!items.length) return "";
    const field = b.scope === "title" ? "TITLE" : "TITLE-ABS-KEY";
    return `${field}(${items.join(" OR ")})`;
  };
  const parts = clean.blocks.map(blockText).filter(Boolean);
  let query = parts.join(" AND ");
  if (clean.not) {
    const g = blockText(clean.not);
    if (g && query) query += ` AND NOT ${g}`;
    else if (g) ctx.warn("A NOT block needs at least one other block; it was left out.");
  }
  if (query && opts.scopusPhrase !== "exact") {
    // Only mention it when the query has a phrase.
    if (/"/.test(query)) ctx.warn('Double quotes in Scopus are a loose phrase match (punctuation ignored, some word forms allowed). Switch to exact {} phrases if you need a strict match.');
  }
  if (query && opts.scopusPhrase === "exact" && /\{/.test(query)) {
    ctx.warn("Exact {} matching also applies to single words and turns off Scopus's word-form matching.");
  }
  return { query, warnings: ctx.warnings };
}

function writeWos(clean, opts) {
  const ctx = makeCtx();
  const blockText = (b) => {
    const items = writeTerms(b.terms, "wos", ctx, opts);
    if (!items.length) return "";
    const field = b.scope === "title" ? "TI" : "TS";
    return `${field}=(${items.join(" OR ")})`;
  };
  const parts = clean.blocks.map(blockText).filter(Boolean);
  let query = parts.join(" AND ");
  if (clean.not) {
    const g = blockText(clean.not);
    if (g && query) query += ` NOT ${g}`;
    else if (g) ctx.warn("A NOT block needs at least one other block; it was left out.");
  }
  if (query) {
    if ([...clean.blocks, ...(clean.not ? [clean.not] : [])].some((b) => b.scope === "tiab")) {
      ctx.warn("TS= (Topic) searches title, abstract, author keywords and Keywords Plus, which is wider than title and abstract. Use TI= and AB= in the Advanced search if you need exactly those.");
    }
  }
  return { query, warnings: ctx.warnings };
}

function scholarTerm(t, ctx, opts, prefix) {
  const w = writeTerm(t, "scholar", ctx, opts);
  return w == null ? null : prefix + w;
}

// Expand a block's terms for Scholar. A term with * or ? is replaced by the variants the user typed, or by
// the term without the wildcard characters (with a warning) when none were typed.
function scholarItems(b, ctx, opts, variants, prefix) {
  const items = [];
  const seen = new Set();
  const push = (s) => {
    if (s != null && !seen.has(s)) { seen.add(s); items.push(s); }
  };
  for (const t of b.terms) {
    if (t.wildcard === "none") {
      push(scholarTerm(t, ctx, opts, prefix));
      continue;
    }
    const key = normKey(t.text);
    const vs = variants[key];
    if (vs && vs.length) {
      for (const v of vs) {
        const p = parseTerm(v);
        if (p) push(scholarTerm({ ...p, wildcard: "none", text: p.text.replace(/[*?]/g, "") }, ctx, opts, prefix));
      }
      continue;
    }
    const stripped = squash(t.text.replace(/[*?]/g, ""));
    ctx.warn(`Google Scholar has no truncation. "${t.text}" was searched as "${stripped}". Add the forms you want as separate terms, or type them under Scholar variants.`);
    if (stripped) push(scholarTerm({ ...t, text: stripped, wildcard: "none", phrase: /\s/.test(stripped) }, ctx, opts, prefix));
  }
  return items;
}

function writeScholar(clean, opts) {
  const ctx = makeCtx();
  const variants = opts.variants || {};
  const all = [...clean.blocks, ...(clean.not ? [clean.not] : [])];
  const allTitle = all.length > 0 && all.every((b) => b.scope === "title");
  const anyTitle = all.some((b) => b.scope === "title");
  const hasOrGroup = clean.blocks.some((b) => b.terms.length > 1);

  const build = (mode) => {
    // mode: "all" (allintitle: prefix, bare terms) or "per" (intitle: on each title term).
    const parts = [];
    for (const b of clean.blocks) {
      const prefix = mode === "per" && b.scope === "title" ? "intitle:" : "";
      const items = scholarItems(b, ctx, opts, variants, prefix);
      if (items.length) parts.push(items.join(" OR "));
    }
    let q = parts.join(" ");
    if (clean.not) {
      const prefix = mode === "per" && clean.not.scope === "title" ? "-intitle:" : "-";
      const items = scholarItems(clean.not, ctx, opts, variants, "").map((s) => prefix + s);
      if (items.length && q) q += " " + items.join(" ");
      else if (items.length) ctx.warn("A NOT block needs at least one other block; it was left out.");
    }
    return q;
  };

  let query;
  const alternates = [];
  if (allTitle) {
    const bare = build("all");
    query = bare ? `allintitle: ${bare}` : "";
    if (bare && hasOrGroup) {
      ctx.warn("allintitle: asks for every word in the title, and Scholar does not document how it treats OR after it. Test the result count, or use the intitle: version below.");
      const per = build("per");
      if (per) alternates.push({ label: "intitle: on each term", query: per });
    }
  } else {
    query = build("per");
    if (anyTitle) {
      ctx.warn("Title scope is written as intitle: on each title term. Blocks set to title and abstract are searched in the full text, because Scholar has no abstract field.");
    } else if (query) {
      ctx.warn("Scholar has no title-and-abstract field: every term is searched in the full text and the record details.");
    }
  }
  if (query && clean.blocks.length + (clean.not ? 1 : 0) > 1 && hasOrGroup) {
    ctx.warn("Scholar ignores most nested parentheses, so no grouping is written. The string relies on OR binding tighter than the implied AND between blocks. Check the first results.");
  }
  if (clean.not && query) {
    ctx.warn("A minus sign excludes a word or phrase anywhere it appears, not only in the chosen field.");
  }
  if (query.length > SCHOLAR_QUERY_LIMIT) {
    ctx.warn(`The Scholar query is ${query.length} characters. Scholar accepts about ${SCHOLAR_QUERY_LIMIT}; a longer query may be cut or refused. Shorten the terms or split the search.`);
  }
  for (const a of alternates) {
    a.length = a.query.length;
    if (a.query.length > SCHOLAR_QUERY_LIMIT) {
      ctx.warn(`The "${a.label}" version is ${a.query.length} characters, over the ${SCHOLAR_QUERY_LIMIT} limit.`);
    }
  }
  return { query, warnings: ctx.warnings, alternates };
}

// ── Public API ───────────────────────────────────────────────────────────────

/**
 * Translate a search into every target.
 * spec: { blocks: [{ terms, scope }], not: { terms, scope } | null, variants?: string, scopusPhrase?: "loose" | "exact" }
 * Returns { empty, notes, results: [{ id, label, query, length, warnings, alternates }] }.
 */
export function translateSearch(spec) {
  const clean = cleanSearch(spec);
  const input = spec && typeof spec === "object" ? spec : {};
  const opts = {
    variants: parseVariants(input.variants),
    scopusPhrase: input.scopusPhrase === "exact" ? "exact" : "loose"
  };
  const writers = { scholar: writeScholar, pubmed: writePubmed, scopus: writeScopus, wos: writeWos, plain: writePlain };
  const empty = clean.blocks.length === 0;
  const results = TARGETS.map((t) => {
    if (empty) {
      const warnings = [...clean.warnings];
      warnings.push(clean.not ? "Add at least one block before the NOT block." : "Add terms to a block to build a query.");
      return { id: t.id, label: t.label, query: "", length: 0, warnings, alternates: [] };
    }
    const r = writers[t.id](clean, opts);
    return {
      id: t.id,
      label: t.label,
      query: r.query,
      length: r.query.length,
      warnings: [...clean.warnings, ...r.warnings],
      alternates: r.alternates || []
    };
  });
  return { empty, results };
}

/** The Scholar search URL for a query. Opening it is the user's action; nothing is fetched here. */
export function scholarSearchUrl(query) {
  return `https://scholar.google.com/scholar?q=${encodeURIComponent(String(query || ""))}`;
}

// ── Saved searches ───────────────────────────────────────────────────────────

function newId() {
  return `st:${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
}

function cleanBlockInput(b) {
  const terms = Array.isArray(b && b.terms) ? b.terms.map((t) => String(t == null ? "" : t)).join("\n") : String((b && b.terms) || "");
  return { terms: terms.slice(0, MAX_TERMS_PER_BLOCK * (MAX_TERM_CHARS + 1)), scope: cleanScope(b && b.scope) };
}

/** Make a stored record from loose input. Returns null when it is unusable. */
export function normalizeSavedSearch(raw, now = Date.now()) {
  if (!raw || typeof raw !== "object") return null;
  const name = squash(raw.name).slice(0, MAX_NAME_CHARS);
  if (!name) return null;
  const blocks = (Array.isArray(raw.blocks) ? raw.blocks : []).slice(0, MAX_BLOCKS).map(cleanBlockInput);
  const not = raw.not && typeof raw.not === "object" ? cleanBlockInput(raw.not) : { terms: "", scope: "tiab" };
  const id = typeof raw.id === "string" && /^[\w:.-]{1,64}$/.test(raw.id) ? raw.id : newId();
  const ts = Number.isFinite(raw.updatedAt) ? raw.updatedAt : now;
  return {
    id,
    name,
    blocks,
    not,
    variants: String(raw.variants || "").slice(0, MAX_VARIANT_TEXT_CHARS),
    scopusPhrase: raw.scopusPhrase === "exact" ? "exact" : "loose",
    updatedAt: ts
  };
}

/** Add or replace a record (matched by id, then by name ignoring case), newest first, capped. */
export function upsertSaved(list, record, max = MAX_SAVED_SEARCHES) {
  const base = Array.isArray(list) ? list : [];
  const rec = normalizeSavedSearch(record);
  if (!rec) return { list: base, added: false, capped: false };
  const nameKey = rec.name.toLowerCase();
  const rest = base.filter((x) => x && x.id !== rec.id && String(x.name || "").toLowerCase() !== nameKey);
  const next = [rec, ...rest];
  const capped = next.length > max;
  return { list: next.slice(0, max), added: true, capped };
}

export function removeSaved(list, id) {
  return (Array.isArray(list) ? list : []).filter((x) => x && x.id !== id);
}

export const EXPORT_FORMAT = "scholar-utility-belt-search-translator";

export function exportSaved(list, now = Date.now()) {
  return JSON.stringify({ format: EXPORT_FORMAT, version: 1, exportedAt: new Date(now).toISOString(), searches: Array.isArray(list) ? list : [] }, null, 2);
}

/** Read an export file. Returns { ok, searches, skipped, error }. Nothing is stored here. */
export function parseSavedImport(text) {
  if (typeof text !== "string" || text.length > 2_000_000) return { ok: false, error: "That file is too large or not text.", searches: [], skipped: 0 };
  let data;
  try {
    data = JSON.parse(text);
  } catch {
    return { ok: false, error: "That file is not valid JSON.", searches: [], skipped: 0 };
  }
  const arr = Array.isArray(data) ? data : data && Array.isArray(data.searches) ? data.searches : null;
  if (!arr) return { ok: false, error: "No saved searches found in that file.", searches: [], skipped: 0 };
  const searches = [];
  let skipped = 0;
  for (const raw of arr) {
    const rec = normalizeSavedSearch(raw);
    if (rec) searches.push(rec); else skipped++;
  }
  return { ok: true, searches, skipped };
}

/** Merge imported records into the list. An existing record with the same name or id is replaced. Capped. */
export function mergeImported(list, incoming, max = MAX_SAVED_SEARCHES) {
  let cur = Array.isArray(list) ? list : [];
  let dropped = 0;
  for (const rec of incoming) {
    const r = upsertSaved(cur, rec, max);
    if (r.capped) dropped++;
    cur = r.list;
  }
  return { list: cur, dropped };
}

// ── Methods-section export ───────────────────────────────────────────────────

function fence(s) {
  return "```text\n" + s + "\n```";
}

/**
 * Markdown for a methods section: for each saved search, the string per database and the date.
 * `date` is an ISO date (YYYY-MM-DD) the user ran or wrote the search.
 */
export function searchesToMarkdown(searches, date) {
  const list = Array.isArray(searches) ? searches : [];
  const day = /^\d{4}-\d{2}-\d{2}$/.test(String(date)) ? date : new Date().toISOString().slice(0, 10);
  const lines = ["# Search strategy", "", `Search strings written on ${day} with the Scholar Utility Belt search string translator (syntax rules of ${SYNTAX_DATE}). Run each string in its own database and record the date it was run and the number of records returned.`, ""];
  if (!list.length) lines.push("No searches.", "");
  for (const s of list) {
    const rec = normalizeSavedSearch(s);
    if (!rec) continue;
    const out = translateSearch(rec);
    lines.push(`## ${rec.name}`, "");
    for (const r of out.results) {
      if (!r.query) continue;
      lines.push(`### ${r.label}`, "", fence(r.query), "");
      if (r.warnings.length) {
        lines.push("Limits of this translation:", "");
        for (const w of r.warnings) lines.push(`- ${w}`);
        lines.push("");
      }
    }
  }
  return lines.join("\n").replace(/\n{3,}/g, "\n\n").trimEnd() + "\n";
}
