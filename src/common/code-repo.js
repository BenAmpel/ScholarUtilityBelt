/**
 * Code repositories behind the "Code" link: which links are repositories, where an abstract names one, what to ask the
 * host for the hover preview, and how to read the answer. Pure: no DOM, no requests.
 *
 * Loaded twice: as a module by the content script, and as a global (SUCodeRepo) by the service worker, which makes the
 * requests. The worker builds every URL from parseRepoUrl(), so a page can only ever ask it about a repository.
 */

// First path segments on github.com that are site pages, not owners.
const GITHUB_PAGES = new Set(["about", "apps", "collections", "contact", "customer-stories", "enterprise", "explore", "features", "issues", "login", "marketplace", "new", "notifications", "orgs", "pricing", "pulls", "search", "security", "settings", "site", "sponsors", "stars", "topics", "trending", "users"]);
const GITLAB_PAGES = new Set(["-", "admin", "dashboard", "explore", "groups", "help", "projects", "search", "users"]);
const BITBUCKET_PAGES = new Set(["account", "blog", "dashboard", "product", "repo", "support"]);
const HF_PAGES = new Set(["api", "blog", "chat", "collections", "docs", "enterprise", "join", "learn", "login", "models", "organizations", "papers", "posts", "pricing", "settings", "tasks"]);

const NAME = /^[\w.-]+$/;
const validName = (s) => typeof s === "string" && s.length <= 120 && NAME.test(s) && !/^\.+$/.test(s);
const stripGit = (s) => s.replace(/\.git$/i, "");

/**
 * The repository a link points into, or null for anything else (a profile, an organization, a docs page).
 * @returns {null | {host: string, hostLabel: string, type: string, owner: string, name: string, url: string, key: string, preview: boolean}}
 *   `type` is "repository", or on Hugging Face "model", "dataset" or "space". `preview` says whether the host has an
 *   API we read.
 */
export function parseRepoUrl(raw) {
  let u;
  try { u = new URL(String(raw || "")); } catch { return null; }
  if ((u.protocol !== "https:" && u.protocol !== "http:") || u.username || u.password || u.port) return null;
  const site = u.hostname.toLowerCase().replace(/^www\./, "");
  const segs = u.pathname.split("/").filter(Boolean);
  const make = (host, hostLabel, type, owner, name, path, preview = true) =>
    owner.split("/").every(validName) && validName(name)
      ? { host, hostLabel, type, owner, name, url: `https://${path}`, key: `${host}:${type}:${owner}/${name}`.toLowerCase(), preview }
      : null;
  if (site === "github.com") {
    if (segs.length < 2 || GITHUB_PAGES.has(segs[0].toLowerCase())) return null;
    const name = stripGit(segs[1]);
    return make("github", "GitHub", "repository", segs[0], name, `github.com/${segs[0]}/${name}`);
  }
  if (site === "gitlab.com") {
    // Groups can be nested: everything before "/-/" is the project path.
    const dash = segs.indexOf("-");
    const parts = dash === -1 ? segs : segs.slice(0, dash);
    if (parts.length < 2 || GITLAB_PAGES.has(parts[0].toLowerCase())) return null;
    const name = stripGit(parts[parts.length - 1]);
    const owner = parts.slice(0, -1).join("/");
    return make("gitlab", "GitLab", "repository", owner, name, `gitlab.com/${owner}/${name}`);
  }
  if (site === "bitbucket.org") {
    if (segs.length < 2 || BITBUCKET_PAGES.has(segs[0].toLowerCase())) return null;
    const name = stripGit(segs[1]);
    return make("bitbucket", "Bitbucket", "repository", segs[0], name, `bitbucket.org/${segs[0]}/${name}`, false);
  }
  if (site === "huggingface.co") {
    const first = (segs[0] || "").toLowerCase();
    const type = first === "datasets" ? "dataset" : first === "spaces" ? "space" : "model";
    const rest = type === "model" ? segs : segs.slice(1);
    if (rest.length < 2 || (type === "model" && HF_PAGES.has(first))) return null;
    const prefix = type === "model" ? "" : `${first}/`;
    return make("huggingface", "Hugging Face", type, rest[0], rest[1], `huggingface.co/${prefix}${rest[0]}/${rest[1]}`);
  }
  return null;
}

// Ends at white space, quotes, brackets and the braces and backslashes of LaTeX (\url{...}, \href{...}{GitHub}).
const REPO_URL_IN_TEXT = /(?:https?:\/\/)?(?:www\.)?\b(?:github\.com|gitlab\.com|bitbucket\.org|huggingface\.co)\/[^\s<>"'`()[\]{}\\|,;]+/gi;
const CODE_WORDS = /\b(?:code|implementation|repo|repository|software|package|source)\b/i;

/**
 * Code repositories named in a piece of text (an arXiv abstract or comments line, a snippet), best first: one introduced
 * as code comes before one that is not, then the order in the text. Reading lists ("awesome-...") are left out, and so are
 * Hugging Face models and datasets, which are not code. A link cut off by "…" is left out: its name may be incomplete.
 * @returns {{url: string, name: string}[]}
 */
export function findReposInText(text) {
  const s = String(text || "");
  const found = [];
  const seen = new Set();
  for (const m of s.matchAll(REPO_URL_IN_TEXT)) {
    const end = m.index + m[0].length;
    if (/…|\.{3}/.test(m[0]) || /^\s*(?:…|\.{3})/.test(s.slice(end))) continue;
    const link = m[0].replace(/[.:!?*_~]+$/, "");
    const repo = parseRepoUrl(/^https?:/i.test(link) ? link : `https://${link}`);
    if (!repo || repo.type === "model" || repo.type === "dataset" || /^awesome\b/i.test(repo.name) || seen.has(repo.key)) continue;
    seen.add(repo.key);
    const sentence = s.slice(Math.max(0, m.index - 90), m.index).split(/[.!?]\s/).pop();
    found.push({ url: repo.url, name: `${repo.owner}/${repo.name}`, code: CODE_WORDS.test(sentence) });
  }
  return [...found.filter((f) => f.code), ...found.filter((f) => !f.code)].map(({ url, name }) => ({ url, name }));
}

/**
 * The repositories an arXiv record names, each with where: "abstract" or "comments". A repository in both counts once.
 */
export function reposInArxivRecord({ summary = "", comment = "" } = {}) {
  const out = [];
  const seen = new Set();
  for (const [where, text] of [["abstract", summary], ["comments", comment]]) {
    for (const r of findReposInText(text)) {
      const key = r.url.toLowerCase();
      if (seen.has(key)) continue;
      seen.add(key);
      out.push({ ...r, where });
    }
  }
  return out;
}

const HF_KIND = { model: "models", dataset: "datasets", space: "spaces" };

/** The public API addresses for one repository. `files` is "" where the facts already list the files, or there is no API. */
export function previewRequests(repo) {
  const enc = encodeURIComponent;
  if (repo?.host === "github") {
    const base = `https://api.github.com/repos/${enc(repo.owner)}/${enc(repo.name)}`;
    return { facts: base, files: `${base}/contents` };
  }
  if (repo?.host === "gitlab") {
    const base = `https://gitlab.com/api/v4/projects/${enc(`${repo.owner}/${repo.name}`)}`;
    return { facts: `${base}?license=true`, files: `${base}/repository/tree?per_page=100` };
  }
  if (repo?.host === "huggingface") {
    return { facts: `https://huggingface.co/api/${HF_KIND[repo.type]}/${enc(repo.owner)}/${enc(repo.name)}`, files: "" };
  }
  return { facts: "", files: "" };
}

const str = (v, max) => (typeof v === "string" ? v.replace(/\s+/g, " ").trim().slice(0, max) : "");
const num = (v) => (Number.isFinite(v) && v >= 0 ? v : null);
const day = (v) => (typeof v === "string" && /^\d{4}-\d{2}-\d{2}/.test(v) ? v.slice(0, 10) : "");

/** The host's answer as the card's facts. Everything is plain text and capped; unknown fields are "" or null. */
export function readFacts(repo, body) {
  const b = body && typeof body === "object" ? body : {};
  const base = { description: "", language: "", stars: null, likes: null, license: "", updated: "", archived: false, fork: false };
  if (repo.host === "github") {
    const spdx = str(b.license?.spdx_id, 40);
    return {
      ...base,
      // GitHub stores emoji as :shortcodes:, which mean nothing outside its own pages.
      description: str(String(b.description || "").replace(/:[a-z0-9_+-]+:/g, " "), 300),
      language: str(b.language, 40),
      stars: num(b.stargazers_count),
      license: spdx === "NOASSERTION" ? "" : spdx,
      updated: day(b.pushed_at),
      archived: b.archived === true,
      fork: b.fork === true,
    };
  }
  if (repo.host === "gitlab") {
    return {
      ...base,
      description: str(b.description, 300),
      stars: num(b.star_count),
      license: str(b.license?.nickname || b.license?.name, 40),
      updated: day(b.last_activity_at),
      archived: b.archived === true,
      fork: !!b.forked_from_project,
    };
  }
  const license = b.cardData?.license;
  return {
    ...base,
    description: str(b.cardData?.short_description || b.description, 300),
    language: str(b.pipeline_tag || b.sdk, 40),
    likes: num(b.likes),
    license: str(Array.isArray(license) ? license[0] : license, 40),
    updated: day(b.lastModified),
  };
}

export const MAX_FILES = 5;

/**
 * The top level of the repository: folders first, then files, dotfiles last in each group; the first five and how many
 * more there are. `more` is null when the host did not send the full list. Null when the answer is not a list.
 */
export function readFiles(repo, body) {
  let entries;
  let complete = true;
  if (repo.host === "huggingface") {
    if (!Array.isArray(body?.siblings)) return null;
    const top = new Map();
    for (const f of body.siblings) {
      const [first, ...rest] = String(f?.rfilename || "").split("/");
      if (first) top.set(first, top.get(first) || rest.length > 0);
    }
    entries = [...top].map(([name, dir]) => ({ name, dir }));
  } else {
    if (!Array.isArray(body)) return null;
    entries = body.filter((e) => e && typeof e.name === "string").map((e) => ({ name: e.name, dir: e.type === "dir" || e.type === "tree" }));
    complete = repo.host !== "gitlab" || body.length < 100;
  }
  const dot = (e) => (e.name.startsWith(".") ? 1 : 0);
  entries.sort((a, b) => Number(b.dir) - Number(a.dir) || dot(a) - dot(b) || a.name.localeCompare(b.name, "en", { sensitivity: "base" }));
  const list = entries.slice(0, MAX_FILES).map((e) => ({ name: str(e.name, 80), dir: e.dir }));
  return { list, more: complete ? entries.length - list.length : null };
}

/**
 * When a host may be asked again, in ms since 1970, or 0 when the answer is no limit. GitHub says 403 or 429 with
 * "remaining: 0" and a reset time for the hourly limit, and Retry-After for its short-term one; a plain 403 is neither.
 * A successful answer that used the last request counts too.
 * @param {{status: number, header: (name: string) => string|null, now: number}} res
 */
export function limitedUntil({ status, header, now }) {
  const wait = Number(header("retry-after"));
  const spent = header("x-ratelimit-remaining") === "0" || header("ratelimit-remaining") === "0";
  const limited = status === 429 || (status === 403 && (spent || wait > 0)) || (status === 200 && spent);
  if (!limited) return 0;
  const hour = now + 60 * 60 * 1000;
  if (wait > 0) return Math.min(now + wait * 1000, hour);
  const reset = Number(header("x-ratelimit-reset") || header("ratelimit-reset")) * 1000;
  return reset > now ? Math.min(reset, hour) : now + 60 * 1000;
}

/** 950 → "950", 1234 → "1.2k", 162345 → "162k". */
export function shortCount(n) {
  if (!Number.isFinite(n)) return "";
  if (n < 1000) return String(n);
  if (n < 999500) {
    const k = n / 1000;
    return `${k < 9.95 ? k.toFixed(1).replace(/\.0$/, "") : Math.round(k)}k`;
  }
  return `${(n / 1e6).toFixed(1).replace(/\.0$/, "")}M`;
}

const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

/** The card's one line of facts: "Python · 1.2k stars · MIT · Last push Mar 2024". */
export function factsLine(repo, facts) {
  const parts = [];
  if (facts.language) parts.push(facts.language);
  if (facts.stars != null) parts.push(`${shortCount(facts.stars)} ${facts.stars === 1 ? "star" : "stars"}`);
  if (facts.likes != null) parts.push(`${shortCount(facts.likes)} ${facts.likes === 1 ? "like" : "likes"}`);
  if (facts.license) parts.push(facts.license);
  const m = /^(\d{4})-(\d{2})/.exec(facts.updated || "");
  if (m) parts.push(`${repo.host === "github" ? "Last push" : "Last activity"} ${MONTHS[Number(m[2]) - 1]} ${m[1]}`);
  return parts.join(" · ");
}
