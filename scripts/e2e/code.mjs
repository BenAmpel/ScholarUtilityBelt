// The "Code" link's preview card, in the built extension: where the link comes from, what is asked and when, and how the
// card opens, fills, moves and closes. Offline: Scholar pages come from tests/e2e/fixtures and the worker's requests to
// arXiv and GitHub are answered here.
//   node build.js && node scripts/e2e/code.mjs          EDGE_PATH=/path/to/Microsoft\ Edge to override the browser
//   LIVE=1 SHOTS=/some/folder   answer the code hosts from the internet instead, and save pictures of the card
import { chromium } from "playwright";
import fs from "node:fs";
import { createRequire } from "node:module";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
const EXT = path.resolve(ROOT, process.env.EXT_DIR || ".");
const EDGE = process.env.EDGE_PATH || "/Volumes/Extreme SSD/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge";
const AXE = createRequire(import.meta.url).resolve("axe-core/axe.min.js");
const LIVE = !!process.env.LIVE;
const SHOTS = process.env.SHOTS || "";
const results = [];
const check = (name, ok, detail = "") => { results.push(ok); console.log(`${ok ? "PASS" : "FAIL"}  ${name}${detail ? "  (" + detail + ")" : ""}`); };

// Row 0 links to a repository, row 1 names one in its snippet, row 2 is an arXiv paper, row 3 a repository that is gone.
let page = fs.readFileSync(path.join(ROOT, "tests/e2e/fixtures/scholar-results.html"), "utf8");
const snippet = (n, html) => { let i = -1; page = page.replace(/<div class="gs_rs">[^]*?<\/div>/g, (m) => (++i === n ? `<div class="gs_rs">${html}</div>` : m)); };
snippet(1, "We release our code at github.com/PriNing/ODM for everyone.");
page = page.replace('"https://example.org/paper0"', '"https://github.com/huggingface/transformers/tree/main/src"')
  .replace('"https://example.org/paper2"', '"https://arxiv.org/abs/2106.09685"')
  .replace('"https://example.org/paper3"', '"https://github.com/alexblck/vixen"');

const profileDir = fs.mkdtempSync(path.join(os.tmpdir(), "sub-code-"));
const ctx = await chromium.launchPersistentContext(profileDir, {
  executablePath: EDGE, headless: false, colorScheme: "light",
  slowMo: Number(process.env.SLOWMO || 0), args: [`--disable-extensions-except=${EXT}`, `--load-extension=${EXT}`, "--headless=new", "--no-first-run"],
  viewport: { width: 1280, height: 800 },
});
const opened = [];
await ctx.route("**/*", (route) => {
  const u = new URL(route.request().url());
  if (/^scholar\.google\./.test(u.hostname)) return u.pathname === "/scholar" ? route.fulfill({ status: 200, contentType: "text/html", body: page }) : route.fulfill({ status: 204, body: "" });
  if (u.protocol === "chrome-extension:" || u.protocol === "data:") return route.continue();
  if (LIVE && /^(api\.github\.com|gitlab\.com|huggingface\.co)$/.test(u.hostname)) return route.continue();
  if (u.hostname === "github.com") { opened.push(u.href); return route.fulfill({ status: 200, contentType: "text/html", body: "<title>repo</title>" }); }
  return route.abort();
});

try {
  const sw = ctx.serviceWorkers()[0] || await ctx.waitForEvent("serviceworker", { timeout: 20000 });
  await sw.evaluate((live) => {
    const real = self.fetch.bind(self);
    self.asked = [];
    self.held = {}; // part of a URL: a promise its answer waits for
    self.fetch = async (input, init) => {
      const url = String(input?.url || input);
      if (url.startsWith("chrome-extension:")) return real(input, init);
      const codeHost = /^https:\/\/(api\.github\.com|gitlab\.com|huggingface\.co)\//.test(url);
      if (codeHost) self.asked.push(url);
      if (codeHost && live) return real(input, init);
      const json = (body, status = 200) => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
      for (const [part, released] of Object.entries(self.held)) if (url.includes(part)) await released;
      if (url.startsWith("https://export.arxiv.org/")) {
        return new Response('<feed xmlns="http://www.w3.org/2005/Atom" xmlns:arxiv="http://arxiv.org/schemas/atom"><entry><id>http://arxiv.org/abs/2106.09685v2</id><summary>We release a package at \\url{https://github.com/microsoft/LoRA}. Baselines: https://github.com/base/line.</summary></entry></feed>');
      }
      if (url.includes("alexblck")) return json({ message: "Not Found" }, 404);
      if (url.endsWith("/contents")) return json([["README.md", "file"], ["src", "dir"], [".github", "dir"], ["tests", "dir"], ["docs", "dir"], ["setup.py", "file"], ["LICENSE", "file"]].map(([name, type]) => ({ name, type })));
      if (codeHost) return json({ description: `About ${url.split("/").pop()} <img src=x onerror=window.pwned=1>`, language: "Python", stargazers_count: 12345, license: { spdx_id: "MIT" }, pushed_at: "2024-12-17T00:00:00Z", archived: url.includes("LoRA") });
      throw new TypeError("offline");
    };
  }, LIVE);
  const asked = () => sw.evaluate(() => self.asked.slice());

  const p = await ctx.newPage();
  const errors = [];
  p.on("pageerror", (e) => errors.push(e.message));
  await p.goto("https://scholar.google.com/scholar?hl=en&q=sleep+deprivation+working+memory");
  const link = (n) => p.locator(".gs_r.gs_or").nth(n).locator(".su-row-links a.su-artifact-badge");
  const card = p.locator("#su-code-card");
  await link(0).waitFor({ timeout: 20000 });
  await link(2).waitFor({ timeout: 20000 }).catch(() => {});
  const shown = () => p.evaluate(() => { const c = document.getElementById("su-code-card"); return c && !c.hidden ? c.innerText : ""; });
  // Waits end when the thing happens, not after a fixed time: GitHub's runner can take a second over a mouse move.
  const until = async (test) => { for (let i = 0; i < 100; i++) { const t = await shown(); if (test(t)) return t; await p.waitForTimeout(100); } return shown(); };
  const showing = (re) => until((t) => re.test(t));
  const gone = () => until((t) => t === "");
  const away = async () => { await p.mouse.move(1270, 790); await p.waitForTimeout(350); await gone(); };
  const shot = async (name) => { if (SHOTS) await p.screenshot({ path: path.join(SHOTS, `${name}.png`), clip: { x: 150, y: 60, width: 900, height: 720 } }); };

  const hrefs = await Promise.all([0, 1, 2, 3].map((n) => link(n).getAttribute("href").catch(() => null)));
  check("the Code link comes from the row, the snippet, or the arXiv record when it arrives",
    hrefs[0] === "https://github.com/huggingface/transformers/tree/main/src" && hrefs[1] === "https://github.com/PriNing/ODM" && hrefs[2] === "https://github.com/microsoft/LoRA", JSON.stringify(hrefs));
  check("rows without code have no Code link", await p.evaluate(() => [...document.querySelectorAll(".gs_r.gs_or")].filter((r) => r.querySelector(".su-artifact-badge")).length) === 5);
  check("nothing is asked of a code host before the pointer rests on a link", (await asked()).length === 0);

  // A real pass first, over a link no other check uses, with the time the pointer spent on the link as the page saw it.
  await link(7).evaluate((a) => {
    a.addEventListener("pointerenter", () => { window.__in = performance.now(); }, { once: true });
    a.addEventListener("pointerleave", () => { window.__dwell = Math.round(performance.now() - window.__in); }, { once: true });
  });
  await link(7).hover();
  await p.waitForTimeout(120);
  await away();
  await p.waitForTimeout(600);
  const pass = { dwell: await p.evaluate(() => window.__dwell), shown: await shown(), asked: (await asked()).length };
  check("a real pass opens a card only if it lasted 300 ms, and the card is gone afterwards", pass.shown === "" && (pass.dwell >= 290 || pass.asked === 0), JSON.stringify(pass));
  await sw.evaluate(() => { self.asked = []; });
  // Timed inside the page: on a slow machine the trip from here to the browser alone can outlast the 300 ms.
  await link(0).evaluate((a) => new Promise((done) => {
    a.dispatchEvent(new PointerEvent("pointerenter", { pointerType: "mouse" }));
    setTimeout(() => { a.dispatchEvent(new PointerEvent("pointerleave", { pointerType: "mouse" })); setTimeout(done, 600); }, 120);
  }));
  check("passing over the link opens nothing and asks nothing", (await shown()) === "" && (await asked()).length === 0);

  await link(0).hover();
  await p.locator("#su-code-card .su-code-card-files").waitFor({ timeout: 8000 }).catch(() => {});
  let text = await shown();
  check("resting on it shows the repository: name, facts, files, and where the link came from",
    /huggingface\/\s*transformers/.test(text) && /GitHub/.test(text) && /stars/.test(text) && /\+\d+ more/.test(text) && /Linked in this result/.test(text), JSON.stringify(text));
  check("two requests, both to GitHub's public API", JSON.stringify(await asked()) === JSON.stringify(["https://api.github.com/repos/huggingface/transformers", "https://api.github.com/repos/huggingface/transformers/contents"]));
  check("text from the repository stays text", await p.evaluate(() => !window.pwned && !document.querySelector("#su-code-card img")));
  check("the link names the card and has no second tooltip", (await link(0).getAttribute("aria-describedby")) === "su-code-card" && !(await link(0).getAttribute("title")));
  await shot("light");

  const box = await card.boundingBox();
  await p.mouse.move(box.x + 60, box.y + 30, { steps: 6 });
  await p.waitForTimeout(500);
  check("the pointer can move onto the card and it stays", (await shown()) !== "");
  await p.keyboard.press("Escape");
  check("Escape closes it", (await shown()) === "" && !(await link(0).getAttribute("aria-describedby")));
  await away();

  await link(0).hover();
  await showing(/stars/);
  check("a second look is answered from the device", /stars/.test(await shown()) && (await asked()).length === 2);
  await away();
  check("leaving closes it", (await shown()) === "");

  if (!LIVE) {
    // The first repository answers late, after the pointer has moved to another link.
    await sw.evaluate(() => { self.held = { ODM: new Promise((r) => { self.release = r; }) }; });
    await link(1).hover();
    const loading = await showing(/Loading/);
    await link(2).hover();
    await showing(/LoRA[\s\S]*more/);
    await sw.evaluate(() => self.release());
    await p.waitForTimeout(1000);
    text = await shown();
    check("a late answer never lands on another link's card", /Loading/.test(loading) && /microsoft\/\s*LoRA/.test(text) && /About LoRA/.test(text) && !/ODM/.test(text), JSON.stringify(text));
    check("an arXiv find says so, flags an archived repository, and names the others", /Linked in the arXiv abstract/.test(text) && /Archived/.test(text) && /Also named: base\/line/.test(text));
    await away();
  } else {
    // The real hosts, asked by the worker with the extension's own origin and permissions. moved: renamed on GitHub.
    for (const [what, url] of [["GitLab", "https://gitlab.com/gitlab-org/cli"], ["Hugging Face model", "https://huggingface.co/google-bert/bert-base-uncased"], ["Hugging Face Space", "https://huggingface.co/spaces/open-llm-leaderboard/open_llm_leaderboard"], ["a renamed GitHub repository", "https://github.com/facebookresearch/pytorch_geometric"]]) {
      const res = await p.evaluate(() => 0).then(() => sw.evaluate(async (u) => { const f = await codePreview(u, "facts"); return f.files || f.status !== "ok" ? f : codePreview(u, "files"); }, url));
      console.log(`info  ${what}: ${JSON.stringify(res).slice(0, 420)}`);
    }
    await link(2).hover();
    await p.waitForTimeout(2500);
    await shot("arxiv");
    await away();
  }

  await link(3).hover();
  await showing(/was not found/);
  check("a repository that is gone is called that", /was not found/.test(await shown()));
  await shot("missing");
  await away();

  // Keyboard: Tab to the link, read the card, Tab on. The card takes no focus.
  await p.evaluate(() => { const l = document.querySelectorAll(".gs_r.gs_or")[0].querySelectorAll(".gs_fl.gs_flb a"); [...l].filter((a) => !a.closest(".su-row-links")).pop().focus(); });
  await p.keyboard.press("Tab");
  await showing(/stars/);
  const kb = await p.evaluate(() => ({ on: document.activeElement.className, open: !document.getElementById("su-code-card").hidden }));
  await p.keyboard.press("Tab");
  await gone();
  const after = await p.evaluate(() => ({ inCard: !!document.activeElement.closest("#su-code-card"), open: !document.getElementById("su-code-card").hidden }));
  check("the keyboard opens it on focus and closes it on leaving, without entering it", /su-artifact-badge/.test(kb.on) && kb.open && !after.inCard && !after.open, JSON.stringify({ kb, after }));

  // A window too short below the link: the card goes above it and stays inside.
  await p.setViewportSize({ width: 640, height: 420 });
  await p.evaluate(() => document.querySelectorAll(".gs_r.gs_or")[0].scrollIntoView({ block: "end" }));
  await p.waitForTimeout(200);
  await link(0).hover();
  await showing(/more/);
  const fit = await p.evaluate(() => {
    const c = document.getElementById("su-code-card").getBoundingClientRect();
    const t = document.querySelector("[aria-describedby=su-code-card]").getBoundingClientRect();
    return { inside: c.top >= 0 && c.left >= 0 && c.right <= innerWidth && c.bottom <= innerHeight, clear: c.bottom <= t.top || c.top >= t.bottom, h: Math.round(c.height) };
  });
  check("in a small window it stays inside and off the link", fit.inside && fit.clear && fit.h > 60, JSON.stringify(fit));
  const t0 = Date.now();
  const scrolled = await p.evaluate(() => { const y = window.scrollY; window.scrollBy(0, 40); return window.scrollY - y; });
  await p.waitForFunction(() => { const c = document.getElementById("su-code-card"); return !c || c.hidden; }, null, { timeout: 5000 }).catch(() => {});
  check("scrolling closes it", scrolled !== 0 && (await shown()) === "", `scrolled ${scrolled}px, closed after ${Date.now() - t0} ms`);
  await p.setViewportSize({ width: 1280, height: 800 });
  await p.evaluate(() => window.scrollTo(0, 0));
  await away();

  for (const theme of ["light", "dark"]) {
    await sw.evaluate(async (t) => { const { settings = {} } = await chrome.storage.local.get({ settings: {} }); await chrome.storage.local.set({ settings: { ...settings, theme: t } }); }, theme);
    await p.reload();
    await link(0).waitFor({ timeout: 20000 });
    await p.waitForTimeout(600);
    await link(0).hover();
    await p.locator("#su-code-card .su-code-card-files").waitFor({ timeout: 8000 }).catch(() => {});
    await p.waitForTimeout(250);
    await p.addScriptTag({ path: AXE }).catch(() => {});
    const bad = await p.evaluate(async () => (await window.axe.run("#su-code-card", { runOnly: ["wcag2a", "wcag2aa", "wcag21a", "wcag21aa"] })).violations.map((v) => `${v.id}: ${v.nodes.map((n) => n.target).join(" ")}`));
    check(`${theme}: no WCAG 2.1 AA problem axe can find in the card`, bad.length === 0, bad.join("; "));
    await shot(`theme-${theme}`);
    await away();
  }

  await link(0).hover();
  await showing(/more/);
  const [tab] = await Promise.all([ctx.waitForEvent("page", { timeout: 5000 }).catch(() => null), link(0).click()]);
  await tab?.waitForLoadState().catch(() => {});
  await gone();
  check("a click opens the repository in a new tab, at the page the row linked to, and closes the card", opened.at(-1) === "https://github.com/huggingface/transformers/tree/main/src" && !!tab && (await shown()) === "");
  await tab?.close();
  await p.bringToFront();
  await away();
  await link(0).hover();
  await showing(/more/);
  const tabs = ctx.pages().length;
  await p.locator("#su-code-card .su-code-card-files li").first().click();
  await p.waitForTimeout(400);
  check("a click on a file name opens nothing and leaves the card open", ctx.pages().length === tabs && (await shown()) !== "");
  const [tab2] = await Promise.all([ctx.waitForEvent("page", { timeout: 5000 }).catch(() => null), card.locator(".su-code-card-name").click()]);
  check("a click on the repository's name does what the link does", !!tab2);
  await tab2?.close();
  await p.bringToFront();

  // Look up extra signals off: the link stays, the card shows the name, and nothing is asked.
  const before = (await asked()).length;
  await sw.evaluate(async () => { await chrome.storage.local.remove("codePreviewCacheV1"); const { settings = {} } = await chrome.storage.local.get({ settings: {} }); await chrome.storage.local.set({ settings: { ...settings, externalSignalLookups: false } }); });
  await p.reload();
  await link(0).waitFor({ timeout: 20000 });
  await p.waitForTimeout(600);
  await link(0).hover();
  await showing(/transformers/);
  check("with lookups off the card shows only the name, and asks nothing", /transformers/.test(await shown()) && !/stars|Loading/.test(await shown()) && (await asked()).length === before);
  check("no errors on the page", errors.length === 0, errors.join("; "));
} catch (e) {
  check("ran to the end", false, String(e?.stack || e).slice(0, 400));
} finally {
  // Closing can hang in headless Edge after a link opened a tab; the browser goes with this process either way.
  await Promise.race([ctx.close().catch(() => {}), new Promise((r) => setTimeout(r, 5000))]);
  fs.rmSync(profileDir, { recursive: true, force: true, maxRetries: 3 });
}
const failed = results.filter((ok) => !ok).length;
console.log(`${results.length - failed}/${results.length} passed`);
process.exit(failed ? 1 : 0);
