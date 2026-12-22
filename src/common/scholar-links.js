/**
 * Helpers for the links Scholar puts in a result row's right-hand file column
 * (.gs_or_ggsm / .gs_ggs): the [PDF]/[HTML] link and, since 2026-08-25, "Quick read".
 *
 * Quick read opens a Google-generated, query-focused summary in a dialog. It is not a
 * file, so it must never be treated as the paper's PDF. The markup was observed on
 * 2026-10-12 (anchor.gs_or_aia whose text starts with "Quick read" and whose href is a
 * signed /scholar URL); the class is Google's, so the text and path checks are fallbacks.
 */

/** True when the anchor is Scholar's Quick read link. Duck-typed so tests need no DOM. */
export function isQuickReadLink(a) {
  if (!a) return false;
  if (a.classList && typeof a.classList.contains === "function" && a.classList.contains("gs_or_aia")) {
    return true;
  }
  const label = String(a.textContent || "").replace(/\s+/g, " ").trim();
  return /^quick read\b/i.test(label);
}

/** First anchor in the file column that is a real file link (not Quick read), or null. */
export function firstFileColumnLink(anchors) {
  for (const a of Array.from(anchors || [])) {
    if (!isQuickReadLink(a)) return a;
  }
  return null;
}

/**
 * Tells a normal Scholar response from Google's "we are limiting you" answers: HTTP 429, a redirect to
 * the /sorry/ page, or a CAPTCHA page (which can come back as 200 with a form). Returns "rate_limit",
 * "captcha", or null for an ordinary response. The extension only reports this to the user; it never
 * tries to solve or get around the check.
 */
export function classifyScholarResponse({ status, url, html } = {}) {
  if (/\/sorry\//i.test(String(url || ""))) return "captcha";
  const body = String(html || "").slice(0, 200000);
  if (/id=["']gs_captcha|g-recaptcha|name=["']captcha["']|unusual traffic from your computer|not a robot/i.test(body)) return "captcha";
  if (Number(status) === 429) return "rate_limit";
  return null;
}

/**
 * Minutes-to-wait logic for the cooldown that follows a CAPTCHA or 429. The cooldown ends early when this
 * page was loaded after the block and Scholar served it normally: the user has done the check (or the
 * limit has lifted), which is what the CAPTCHA message asks them to do. A page loaded before the block,
 * or a page that is itself a check, keeps the wait.
 */
export function scholarCooldownLeft({ until, now, cooldownMs, pageLoadedAt, pageIsNormal } = {}) {
  const left = Math.max(0, Number(until || 0) - Number(now || 0));
  if (!left) return 0;
  const blockedAt = Number(until) - Number(cooldownMs || 0);
  if (pageIsNormal && Number(pageLoadedAt) > blockedAt) return 0;
  return left;
}

/** chrome.storage.local keys for the cooldown: when it ends, and what started it ("captcha" or "rate_limit"). */
export const SCHOLAR_COOLDOWN_KEY = "scholarCooldownUntil";
export const SCHOLAR_COOLDOWN_KIND_KEY = "scholarCooldownKind";

/** The buttons that check the cooldown and refuse to ask Scholar for more pages while it runs. */
export const SCHOLAR_PAUSED_FEATURES = Object.freeze([
  "Load more pages (search results)",
  "Load all for full stats (author profiles)",
  "Compare authors (author profiles)",
]);

/** "12 min left", "Less than a minute left", or "" when the cooldown is over. Minutes round up. */
export function formatCooldownLeft(ms) {
  const n = Number(ms);
  if (!Number.isFinite(n) || n <= 0) return "";
  if (n < 60000) return "Less than a minute left";
  return `${Math.ceil(n / 60000)} min left`;
}

/**
 * What the cooldown notice on the Scholar page says, or null when it should not show (no time left).
 * The link opens the current Scholar page (or Scholar's home page) in a new tab, where Google shows its own
 * check; the extension never tries to answer it.
 */
export function scholarCooldownNotice({ leftMs, kind, pageUrl } = {}) {
  const timeLeft = formatCooldownLeft(leftMs);
  if (!timeLeft) return null;
  let solveUrl = "https://scholar.google.com/";
  try {
    const u = new URL(String(pageUrl || ""));
    const h = u.hostname.toLowerCase();
    if (u.protocol === "https:" && (h === "scholar.google.com" || h.startsWith("scholar.google."))) solveUrl = u.href;
  } catch (_) { /* keep Scholar's home page */ }
  const rateLimited = kind === "rate_limit";
  return {
    kind: rateLimited ? "rate_limit" : "captcha",
    title: rateLimited ? "Scholar is limiting requests" : "Scholar asked for a robot check",
    hint: rateLimited
      ? "Wait for the cooldown to end, or press Retry to try now."
      : "Complete the check in Scholar, then press Retry.",
    linkText: rateLimited ? "Open Scholar in a new tab" : "Complete the check in Scholar",
    solveUrl,
    timeLeft,
    features: [...SCHOLAR_PAUSED_FEATURES],
  };
}

/** Ends the cooldown now (the Retry button): removes both keys from the given chrome.storage area. */
export async function clearScholarCooldown(area) {
  if (!area || typeof area.remove !== "function") return;
  await area.remove([SCHOLAR_COOLDOWN_KEY, SCHOLAR_COOLDOWN_KIND_KEY]);
}

const DOI_IN_TEXT = /10\.\d{4,9}\/[^\s"'<>]+/i;
const DOI_URL_TAILS = /\/(full|abstract|pdf|epdf|pdfdirect|meta|summary|html|fulltext|references|citedby|figures|suppl(?:ementary)?)(\/.*)?$/i;
/** A DOI cleaned of URL encoding, query strings, publisher page suffixes and trailing punctuation, or null. */
export function cleanDoi(raw) {
  if (!raw) return null;
  let d = String(raw);
  try { d = decodeURIComponent(d); } catch (_) { /* keep the raw text */ }
  const m = DOI_IN_TEXT.exec(d);
  if (!m) return null;
  d = m[0].replace(/[?#&].*$/, "").replace(DOI_URL_TAILS, "").replace(/\.pdf$/i, "");
  d = d.replace(/[.,;:)\]}>'"]+$/, "");
  return /^10\.\d{4,9}\/\S+$/.test(d) ? d : null;
}
/** The DOI a Scholar result itself shows: from its links first (publisher and doi.org URLs), then its snippet text. */
export function findResultDoi(hrefs = [], text = "") {
  for (const h of hrefs) {
    const d = cleanDoi(h);
    if (d) return d;
  }
  return cleanDoi(text);
}

/** `raw` if it is an absolute http(s) URL, else "". For href attributes built from fetched or imported data. */
export function safeHref(raw) {
  const s = String(raw ?? "").trim();
  if (!/^https?:\/\//i.test(s)) return "";
  try {
    const u = new URL(s);
    return u.protocol === "http:" || u.protocol === "https:" ? s : "";
  } catch (_) {
    return "";
  }
}
/**
 * What a link under a Scholar result points to, from its address rather than its text, so it works in every
 * interface language: "cited" (/scholar?cites=), "versions" (/scholar?cluster=) or "related" (q=related:).
 */
export function scholarRowLinkKind(href) {
  let u;
  try { u = new URL(String(href || ""), "https://scholar.google.com"); } catch (_) { return null; }
  if (!/^scholar\.google\./.test(u.hostname) || u.pathname !== "/scholar") return null;
  if (u.searchParams.has("cites")) return "cited";
  if (u.searchParams.has("cluster")) return "versions";
  if (/^related:/.test(u.searchParams.get("q") || "")) return "related";
  return null;
}
/**
 * The count in a "Cited by" link's text in any language: "Cited by 1,234", "Zitiert von: 1.234",
 * "Cité 1 234 fois", "被引用次数：1234". Thousands separators are dropped. Null when there is no number.
 */
export function citedByCount(text) {
  const m = String(text || "").match(/\d[\d.,\u00a0\u202f ]*/);
  if (!m) return null;
  const n = parseInt(m[0].replace(/\D/g, ""), 10);
  return Number.isFinite(n) ? n : null;
}

export const OA_FOUND_TEXT = "Free legal copy";
export const OA_NONE_TEXT = "No free copy found (checked Unpaywall)";
/**
 * The open-access badge for a result, from its cached Unpaywall entry ({ ts, data, err? }).
 * Three states, kept apart so a failed lookup is never shown as "no free copy":
 *   found      Unpaywall lists a free legal copy: "Free legal copy", linked to it when there is a URL.
 *   none       Unpaywall answered and lists no free copy: "No free copy found (checked Unpaywall)".
 *              This includes data: null without err, which content.js stores only for a 404/410
 *              (Unpaywall has no record of the DOI); every other failure is stored with err set.
 *   unchecked  no DOI, not looked up yet, or the lookup failed (err set): no badge (null).
 */
export function unpaywallBadge(entry) {
  if (!entry || typeof entry !== "object" || entry.err) return null;
  const d = entry.data;
  if (d !== null && typeof d !== "object") return null;
  if (d && d.isOa === true) {
    const status = d.oaStatus ? ` (${String(d.oaStatus).toUpperCase()})` : "";
    const host = d.hostType ? ` · ${d.hostType}` : "";
    return {
      state: "found",
      text: OA_FOUND_TEXT,
      cls: "su-external-oa",
      title: `Open access${status}${host}, found by Unpaywall`,
      href: safeHref(d.bestOaUrlPdf) || safeHref(d.bestOaUrl) || "",
    };
  }
  if (d === null || d.isOa === false) {
    return {
      state: "none",
      text: OA_NONE_TEXT,
      cls: "su-external-oa-none",
      title: "Unpaywall lists no free legal copy of this DOI",
      href: "",
    };
  }
  return null;
}

/**
 * Fetch one external URL: directly from the page when preferBackground is false, otherwise (or when the direct
 * request cannot be made at all) through the service worker. A direct request that gets an HTTP answer, such as
 * a 429 from OpenAlex or a 404, is final: asking again through the worker would get the same answer.
 * A thrown error (network, CORS, abort) or any other status falls back to the worker once.
 * @param {string} url
 * @param {object} opts - responseType "json" | "text", timeoutMs, headers, preferBackground
 * @param {object} deps - fetchImpl, sendMessage, noteFailure(msg), onOpenAlexRateLimited()
 * @returns {Promise<any|null>} the body, or null on any failure
 */
export async function fetchExternalBody(url, opts = {}, deps = {}) {
  if (!url) return null;
  const { responseType = "json", timeoutMs = 10000, headers = null, preferBackground = true } = opts;
  const { fetchImpl, sendMessage, noteFailure = () => {}, onOpenAlexRateLimited = () => {} } = deps;
  let isOpenAlex = false;
  try { isOpenAlex = new URL(String(url)).hostname === "api.openalex.org"; } catch { /* not a URL: not OpenAlex */ }
  if (!preferBackground) {
    try {
      const ctrl = new AbortController();
      const t = setTimeout(() => ctrl.abort(), timeoutMs);
      let res;
      try {
        res = await fetchImpl(url, { credentials: "omit", headers: headers || {}, signal: ctrl.signal });
      } finally {
        clearTimeout(t);
      }
      if (res.ok) return responseType === "text" ? await res.text() : await res.json();
      if (res.status === 429 && isOpenAlex) onOpenAlexRateLimited();
      noteFailure(`HTTP ${res.status}`);
      // 429 (rate limited) and 404 (not there) would get the same answer through the worker, so stop here.
      // Any other status (403, 5xx) may be about the page's origin or a passing fault: try the worker once.
      if (res.status === 429 || res.status === 404) return null;
    } catch (_) { noteFailure("network"); }
  }
  try {
    const res = await sendMessage({ action: "fetchExternal", url, responseType, timeoutMs, headers: headers || {} });
    if (res?.ok) return res.body;
    if (res?.error && isOpenAlex && String(res.error).includes("429")) onOpenAlexRateLimited();
    noteFailure(res?.error || "no response");
  } catch (_) { noteFailure("message failed"); }
  return null;
}
