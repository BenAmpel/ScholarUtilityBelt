import { normalizeVenueName, normalizeVhbRank } from "../common/quality.js";
import { buildKciIndex } from "../common/kci.js";
import { buildTssciIndex } from "../common/tssci.js";
import { fetchDataJson, fetchDataText } from "../common/gzip-fetch.js";

export async function loadEraAndNorwegian() {
  if (window.__suEraNorwegian) return window.__suEraNorwegian;
  let eraSet = new Set();
  let norwegianMap = new Map();
  let absIndex = new Map();
  let subtitleNames = {};
  try {
    // The Norwegian register is fetched together with the other two, not after them.
    const [eraText, absText, norJson] = await Promise.all([
      fetchDataText("src/data/era2023.txt.gz").catch(() => ""),
      fetchDataText("src/data/abs2024.csv").catch(() => ""),
      fetchDataJson("src/data/norwegian_compact.json.gz").catch(() => null)
    ]);

    for (const line of (eraText || "").split(/\r?\n/)) {
      const t = line.trim();
      if (!t || t.startsWith("#")) continue;
      const n = normalizeVenueName(t);
      if (n) eraSet.add(n);
    }

    if (norJson && typeof norJson === "object") {
      for (const [key, level] of Object.entries(norJson)) {
        if (level === "1" || level === "2") norwegianMap.set(key, level);
      }
      // Where the subtitle begins, for names whose punctuation the other lists have lost.
      if (norJson["#names"] && typeof norJson["#names"] === "object") subtitleNames = norJson["#names"];
    }

    for (const line of (absText || "").split(/\r?\n/)) {
      const idx = line.lastIndexOf(",");
      if (idx <= 0 || idx >= line.length - 1) continue;
      const name = line.slice(0, idx).trim().replace(/^"|"$/g, "");
      const rank = line.slice(idx + 1).trim();
      if (!name || !rank) continue;
      const n = normalizeVenueName(name);
      // Keyed by the list's own name: compileQualityIndex normalizes it and needs the colon to match
      // "MIS Quarterly: Management Information Systems" to Scholar's "MIS Quarterly".
      if (n && /^4\*?$|^[1234]$/i.test(rank)) absIndex.set(name, rank);
    }
  } catch (_) {
    eraSet = new Set();
    norwegianMap = new Map();
    absIndex = new Map();
    subtitleNames = {};
  }
  const result = { eraSet, norwegianMap, absIndex, subtitleNames };
  // A failed fetch leaves every list empty; keep that answer for this render only, so the next one tries again.
  if (eraSet.size || norwegianMap.size || absIndex.size) window.__suEraNorwegian = result;
  return result;
}

// Called only when the reader has KCI badges on.
export async function loadKciIndex() {
  if (window.__suKciIndex) return window.__suKciIndex;
  let index = new Map();
  try {
    index = buildKciIndex(await fetchDataText("src/data/kci2025.txt.gz"));
  } catch (_) {
    // No KCI badges this time; the next refresh tries again.
  }
  if (index.size) window.__suKciIndex = index;
  return index;
}

// Called only when the reader has TSSCI and THCI badges on.
export async function loadTssciIndex() {
  if (window.__suTssciIndex) return window.__suTssciIndex;
  let index = new Map();
  try {
    index = buildTssciIndex(await fetchDataText("src/data/tssci2025.txt.gz"));
  } catch (_) {
    // No badges this time; the next refresh tries again.
  }
  if (index.size) window.__suTssciIndex = index;
  return index;
}

export async function loadH5Index() {
  if (window.__suH5Index) return window.__suH5Index;
  try {
    const data = (await fetchDataJson("src/data/venue_h5_index.json.gz")) || {};
    if (Object.keys(data).length) window.__suH5Index = data;
    return data;
  } catch (_) {
    return {};
  }
}

export async function loadVhbIndex() {
  if (window.__suVhbIndex) return window.__suVhbIndex;
  const map = new Map();
  try {
    const url = chrome.runtime.getURL("src/data/vhb2024.csv");
    const r = await fetch(url);
    const text = r.ok ? await r.text() : "";
    for (const line of (text || "").split(/\r?\n/)) {
      const idx = line.lastIndexOf(",");
      if (idx <= 0 || idx >= line.length - 1) continue;
      const name = line.slice(0, idx).trim();
      const rank = normalizeVhbRank(line.slice(idx + 1).trim());
      if (!name || !rank) continue;
      for (const syn of String(name).split("|")) {
        const n = normalizeVenueName(syn);
        if (n) map.set(n, rank);
      }
    }
  } catch (_) {}
  if (map.size) window.__suVhbIndex = map;
  return map;
}

export async function loadImpactIndex() {
  if (window.__suImpactIndex) return window.__suImpactIndex;
  const map = new Map();
  try {
    const text = await fetchDataText("src/data/journal_impact_2024.csv.gz");
    for (const line of (text || "").split(/\r?\n/)) {
      if (!line || /^\s*Journal\s*Name\s*,/i.test(line)) continue;
      const idx = line.lastIndexOf(",");
      if (idx <= 0 || idx >= line.length - 1) continue;
      const name = line.slice(0, idx).trim().replace(/^"|"$/g, "");
      const raw = line.slice(idx + 1).trim();
      const val = parseFloat(String(raw || "").replace(/[^0-9.]/g, ""));
      if (!name || !Number.isFinite(val) || val <= 0) continue;
      const n = normalizeVenueName(name);
      if (n) map.set(n, val);
    }
  } catch (_) {}
  if (map.size) window.__suImpactIndex = map;
  return map;
}

function fnv1a32(str) {
  let h = 2166136261;
  const prime = 16777619;
  for (let i = 0; i < str.length; i++) {
    h ^= str.charCodeAt(i);
    h = Math.imul(h, prime);
  }
  return h >>> 0;
}

function bloomIndices(doi, m, k) {
  const s = String(doi).toLowerCase().trim();
  const h1 = fnv1a32(s);
  const h2 = (fnv1a32(s + "salt") | 1) >>> 0;
  const indices = [];
  for (let i = 0; i < k; i++) {
    indices.push(((h1 + i * h2) >>> 0) % m);
  }
  return indices;
}

function decodeBloomBits(bitsBase64) {
  const bin = atob(String(bitsBase64 || ""));
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

export async function loadRetractionBloom() {
  if (window.__suRetractionBloom) return window.__suRetractionBloom;
  try {
    const url = chrome.runtime.getURL("src/data/retraction_bloom.json");
    const r = await fetch(url);
    const data = r.ok ? await r.json() : null;
    if (!data || !data.bits || !data.m || !data.k) throw new Error("Invalid bloom data");
    const bits = decodeBloomBits(data.bits);
    window.__suRetractionBloom = { m: data.m, k: data.k, bits, source: data.source, built: data.built, count: data.count };
    return window.__suRetractionBloom;
  } catch (_) {
    window.__suRetractionBloom = null;
    return null;
  }
}

export async function loadTorturedPhrases() {
  if (window.__suTorturedPhrases !== undefined) return window.__suTorturedPhrases;
  try {
    const url = chrome.runtime.getURL("src/data/tortured_phrases.txt");
    const r = await fetch(url);
    const text = r.ok ? await r.text() : "";
    const phrases = text.split(/\r?\n/)
      .map((l) => l.trim().toLowerCase())
      .filter((l) => l && !l.startsWith("#"));
    window.__suTorturedPhrases = phrases.length ? phrases : null;
  } catch {
    window.__suTorturedPhrases = null;
  }
  return window.__suTorturedPhrases;
}

export function bloomHasDoi(doi, bloom) {
  if (!doi || !bloom) return false;
  const { m, k, bits } = bloom;
  if (!m || !k || !bits) return false;
  for (const idx of bloomIndices(doi, m, k)) {
    const byteIdx = idx >> 3;
    const mask = 1 << (idx & 7);
    if ((bits[byteIdx] & mask) === 0) return false;
  }
  return true;
}

const retractionCheckCache = new Map();

export async function checkRetractionStatus(doi) {
  const key = String(doi).toLowerCase().trim();
  if (!key || key.length < 10) return false;
  if (retractionCheckCache.has(key)) return retractionCheckCache.get(key);
  try {
    const url = `https://api.crossref.org/works/${encodeURIComponent(key)}?mailto=scholar-extension@local`;
    const r = await fetch(url);
    if (!r.ok) {
      retractionCheckCache.set(key, false);
      return false;
    }
    const data = await r.json();
    const updatedBy = data?.message?.["updated-by"];
    const isRetracted = Array.isArray(updatedBy) && updatedBy.length > 0;
    retractionCheckCache.set(key, isRetracted);
    return isRetracted;
  } catch {
    retractionCheckCache.set(key, false);
    return false;
  }
}
