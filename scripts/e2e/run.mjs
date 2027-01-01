#!/usr/bin/env node
// Offline end-to-end check of the built extension in Microsoft Edge (branded Chrome no longer loads unpacked
// extensions from the command line). Every Google Scholar URL is answered from tests/e2e/fixtures and counted, and
// every other page request is blocked, so nothing reaches Google. Run: node scripts/e2e/run.mjs
//   EDGE_PATH=/path/to/Microsoft\ Edge   (default: the copy on the Extreme SSD)
import { chromium } from "playwright";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
// EXT_DIR: which unpacked build to load (default: the repo root, the Chrome build). For the Edge package:
//   EXT_DIR=output/variants/edge node scripts/e2e/run.mjs
const EXT = path.resolve(ROOT, process.env.EXT_DIR || ".");
const EDGE = process.env.EDGE_PATH || "/Volumes/Extreme SSD/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge";
const FX = (n) => fs.readFileSync(path.join(ROOT, "tests/e2e/fixtures", n), "utf8");
// Page 2 of the same search, numbered as Scholar numbers it: data-rp counts from the top of the whole search (10-19),
// as in saved real page-2 HTML. Row 4 is a paper only page 2 has.
const PAGE2 = FX("scholar-results.html").replace(/fx(\d)/g, "fy$1").replace(/data-rp="(\d)"/g, 'data-rp="1$1"')
  .replace(/(<h3 class="gs_rt"[^>]*><a [^>]*>)([^<]+)/g, (m, a, t) => `${a}Page two: ${t}`)
  .replace(/(<a id="fy3"[^>]*>)[^<]+/, "$1Working memory results that only page two has");
const results = [];
// The first ranking badge of the first fixture row is a SCImago quartile.
const SCIMAGO = "https://www.scimagojr.com/journalrank.php";
const SOURCE_TEXT = "Check at the source: open the SCImago list page";
const check = (name, ok, detail = "") => { results.push({ name, ok, detail }); console.log(`${ok ? "PASS" : "FAIL"}  ${name}${detail ? "  (" + detail + ")" : ""}`); };

const profileDir = fs.mkdtempSync(path.join(os.tmpdir(), "sub-e2e-"));
const ctx = await chromium.launchPersistentContext(profileDir, {
  executablePath: EDGE, headless: false,
  args: [`--disable-extensions-except=${EXT}`, `--load-extension=${EXT}`, "--headless=new", "--no-first-run"],
  viewport: { width: 1400, height: 900 },
});
const scholarHits = [];
await ctx.route("**/*", (route) => {
  const u = new URL(route.request().url());
  if (/^scholar\.google\./.test(u.hostname)) {
    scholarHits.push(u.pathname + u.search);
    if (u.pathname === "/scholar" && !u.searchParams.has("start")) {
      // hl=de: the same page with German link text, as Scholar shows it to a German-language user.
      const body = u.searchParams.get("hl") === "de"
        ? FX("scholar-results.html").replace(/>Cited by (\d+)</g, ">Zitiert von: $1<").replace(/>Related articles</g, ">Ähnliche Artikel<").replace(/>All (\d+) versions</g, ">Alle $1 Versionen<")
        : FX("scholar-results.html");
      return route.fulfill({ status: 200, contentType: "text/html", body });
    }
    if (u.pathname === "/scholar" && u.searchParams.get("start") === "10" && u.searchParams.get("q") === "sleep deprivation working memory") {
      return route.fulfill({ status: 200, contentType: "text/html", body: PAGE2 });
    }
    if (u.pathname === "/citations" && u.searchParams.get("view_op") === "view_citation") {
      // A real "View article" page. retracted=1 points its title at the DOI of a paper The Lancet retracted.
      let body = FX("scholar-article.html");
      if (u.searchParams.get("retracted") === "1") body = body.replace("https://ieeexplore.ieee.org/abstract/document/9121981/", "https://doi.org/10.1016/S0140-6736(97)11096-0");
      return route.fulfill({ status: 200, contentType: "text/html", body });
    }
    if (u.pathname === "/citations" && u.searchParams.get("user") === "FIXTURE" && !u.searchParams.has("cstart")) return route.fulfill({ status: 200, contentType: "text/html", body: FX("scholar-profile.html") });
    return route.fulfill({ status: 204, body: "" });
  }
  if (u.protocol === "chrome-extension:" || u.protocol === "data:") return route.continue();
  // Crossref never answers: Copy Bib must give up on it and finish, not sit on "…".
  if (u.hostname === "api.crossref.org" && u.pathname.endsWith("/transform/application/x-bibtex")) return;
  return route.abort();
});
const sw = ctx.serviceWorkers()[0] || await ctx.waitForEvent("serviceworker", { timeout: 20000 });
const extId = new URL(sw.url()).host;
// Errors from the extension: uncaught exceptions on any page, and console errors that mention the extension or its
// [SU] log prefix (Scholar's own fixture pages log nothing). Blocked third-party requests are expected and ignored.
const errors = [];
const watch = (page, label) => {
  page.on("pageerror", (e) => errors.push(`${label}: uncaught ${e.message}`));
  page.on("console", (m) => {
    if (m.type() !== "error") return;
    const t = m.text();
    if (/net::ERR_FAILED|ERR_BLOCKED|Failed to load resource/i.test(t)) return;
    errors.push(`${label}: console ${t.slice(0, 200)}`);
  });
};
ctx.on("page", (pg) => watch(pg, "page"));

try {
  // 1. Results page: badges render.
  const p = await ctx.newPage();
  const t0 = Date.now();
  await p.goto("https://scholar.google.com/scholar?hl=en&q=sleep+deprivation+working+memory");
  await p.waitForSelector(".su-badge", { timeout: 20000 }).catch(() => {});
  const firstBadgeMs = Date.now() - t0;
  await p.waitForTimeout(2500);
  const badges = await p.locator(".su-badge").count();
  const enVelocity = await p.locator(".su-velocity").count();
  const rowsWithQuality = await p.evaluate(() => [...document.querySelectorAll(".gs_r.gs_or")].filter((r) => r.querySelector(".su-quartile, .su-ft50, .su-utd24, .su-abdc, .su-h5")).length);
  const doiBtns = await p.evaluate(() => [...document.querySelectorAll('button[data-act="copydoi"]')].map((b) => b.dataset.doi));
  await p.context().grantPermissions(["clipboard-read", "clipboard-write"], { origin: "https://scholar.google.com" }).catch(() => {});
  await p.locator("button", { hasText: /^Filter/ }).first().click().catch(() => {});
  await p.locator("button.su-copy-dois").first().click().catch(() => {});
  await p.waitForTimeout(500);
  const copyLabel = (await p.locator("button.su-copy-dois").first().textContent().catch(() => "")) || "";
  const clip = await p.evaluate(() => navigator.clipboard.readText().catch(() => "")).catch(() => "");
  check("Copy DOIs copies the page's DOIs", /Copied 1 DOI/.test(copyLabel) && clip.trim() === "10.1038/nature14539", `"${copyLabel.trim()}" clipboard "${clip.trim()}"`);
  check("DOI button appears only where the result shows a DOI", doiBtns.length === 1 && doiBtns[0] === "10.1038/nature14539", JSON.stringify(doiBtns));
  check("results page shows badges", badges > 0, `${badges} badges, ${rowsWithQuality}/10 rows with a ranking badge, first after ${firstBadgeMs} ms`);
  // Quartiles come from storage (written by the service worker) and impact factors from a bundled file, so each is
  // counted on its own. A row shows two badges at most, so a ranking behind the +N button counts too.
  const rankRows = (pg) => pg.evaluate(() => {
    const rows = [...document.querySelectorAll(".gs_r.gs_or")];
    const has = (r, kind) => !!r.querySelector(`.su-${kind}`) || (r.querySelector(".su-badge-more")?.dataset.kinds || "").split(" ").includes(kind);
    return { rows: rows.length, q: rows.filter((r) => has(r, "quartile")).length, if: rows.filter((r) => has(r, "if")).length };
  });
  const allRanked = (c) => c.rows === 10 && c.q === 10 && c.if === 10;
  const coldRank = await rankRows(p);
  check("first page after a browser start shows Q1-Q4 and IF on every row", allRanked(coldRank), JSON.stringify(coldRank));
  // Scholar's own filters (dates, sort by date, reviews, no citations) reload the page with extra parameters.
  const filtered = await Promise.all(["as_ylo=2025", "as_ylo=2020&as_yhi=2024", "scisbd=1", "as_rr=1", "as_vis=1"].map(async (param) => {
    const f = await ctx.newPage();
    await f.goto(`https://scholar.google.com/scholar?hl=en&q=sleep+deprivation+working+memory&${param}`);
    await f.waitForFunction(() => document.querySelectorAll(".gs_r.gs_or .su-quartile").length >= 10, null, { timeout: 15000 }).catch(() => {});
    const counts = await rankRows(f);
    if (param === "as_ylo=2025") {
      // The same results put in place without a page load must be badged again.
      await f.evaluate((html) => {
        const fresh = new DOMParser().parseFromString(html, "text/html").querySelector("#gs_res_ccl_mid");
        document.querySelector("#gs_res_ccl_mid").replaceWith(document.importNode(fresh, true));
      }, FX("scholar-results.html"));
      await f.waitForFunction(() => document.querySelectorAll(".gs_r.gs_or .su-quartile").length >= 10, null, { timeout: 15000 }).catch(() => {});
      counts.swapped = await rankRows(f);
    }
    await f.close();
    return { param, ...counts };
  }));
  check("Scholar's filters keep Q1-Q4 and IF on every row", filtered.every((c) => allRanked(c) && (!c.swapped || allRanked(c.swapped))), JSON.stringify(filtered.filter((c) => !allRanked(c)).map((c) => c.param)));
  // The first page also pays for the extension's cold start (worker boot, data files), which on a busy CI runner can
  // pass 5 s; the budget applies to a second page load, as users see on every page after the first.
  console.log(`info  cold first badge after ${firstBadgeMs} ms`);
  const p2 = await ctx.newPage();
  const t1 = Date.now();
  await p2.goto("https://scholar.google.com/scholar?hl=en&q=sleep+deprivation+working+memory&warm=1");
  await p2.waitForSelector(".su-badge", { timeout: 20000 }).catch(() => {});
  const warmBadgeMs = Date.now() - t1;
  await p2.close();
  check("first badge within 5 s on a warm page load", warmBadgeMs < 5000, `${warmBadgeMs} ms`);
  const extraOnResults = scholarHits.filter((h) => !h.startsWith("/scholar?hl=en&q=")).length;
  check("results page sends no extra Scholar requests", extraOnResults === 0, `${extraOnResults} extra: ${scholarHits.slice(1).join(", ")}`);
  // A user click may ask Scholar for the cite page, so this runs after the no-extra-requests check above.
  const bibBtn = p.locator('.gs_r:has(button[data-act="copydoi"]) button[data-act="copybib"]').first();
  const bibT0 = Date.now();
  await bibBtn.click().catch(() => {});
  await p.waitForFunction(() => {
    const btn = document.querySelector('.gs_r button[data-act="copydoi"]')?.closest(".gs_r")?.querySelector('button[data-act="copybib"]');
    return btn && btn.textContent !== "…";
  }, null, { timeout: 25000 }).catch(() => {});
  const bibLabel = ((await bibBtn.textContent().catch(() => "")) || "").trim();
  const bibMs = Date.now() - bibT0;
  check("Copy Bib finishes when Crossref never answers", bibLabel !== "…" && bibMs < 20000, `"${bibLabel}" after ${(bibMs / 1000).toFixed(1)} s`);
  check("Copy Bib says Copied (or Failed) in place and to screen readers", /^(Copied|Failed)$/.test(bibLabel) && await p.evaluate(() => { const r = document.getElementById("su-live-region"); return !!r && r.getAttribute("aria-live") === "polite"; }), `"${bibLabel}"`);
  // Results row layout (1.6): one action column per row in the same place, at most two ranking badges plus "+N",
  // figures as plain text, Code and Quick read as footer links, the Tools menu.
  const rowShape = await p.evaluate(() => [...document.querySelectorAll(".gs_r.gs_or")].map((r) => {
    const g = r.querySelector(":scope > .su-search-action-grid");
    const ranking = [...r.querySelectorAll(".su-quality > .su-badge:not(.su-badge-more):not(.su-preprint):not(.su-findings):not(.su-retraction-neutral)")];
    return {
      x: g ? Math.round(g.getBoundingClientRect().left) : null,
      buttons: g ? [...g.querySelectorAll("button[data-act], .su-abstract-toggle, .su-action-more")].filter((b) => b.offsetParent).map((b) => b.dataset.act || (b.classList.contains("su-action-more") ? "more" : "abstract")).join(",") : "",
      inline: ranking.length,
      more: r.querySelector(".su-badge-more")?.textContent || "",
      titles: ranking.every((b) => /: /.test(b.title)) && (!ranking.length || ranking.some((b) => /\d{4}/.test(b.title))),
      metricBoxes: [...(g?.querySelectorAll(".su-row-metrics > *") || [])].filter((m) => parseFloat(getComputedStyle(m).borderTopWidth) > 0).length,
      codeInTitle: !!r.querySelector(".gs_rt .su-artifact-badge"),
    };
  }));
  check("every row's action column sits at the same x", rowShape.every((r) => r.x != null && r.x === rowShape[0].x), JSON.stringify(rowShape.map((r) => r.x)));
  check("rows show PDF, Copy Bib, Abstract and More, in that order", rowShape.every((r) => r.buttons === "openpdf,copybib,abstract,more"), rowShape[0].buttons);
  check("rows show at most two ranking badges inline, with source and year on hover, and +N for the rest", rowShape.every((r) => r.inline <= 2 && r.titles) && rowShape.some((r) => /^\+\d+$/.test(r.more)), JSON.stringify(rowShape.map((r) => `${r.inline}${r.more}`)));
  check("citations a year are plain text, not boxes", rowShape.every((r) => r.metricBoxes === 0), JSON.stringify(rowShape.map((r) => r.metricBoxes)));
  const footerLinks = await p.evaluate(() => ({ code: [...document.querySelectorAll(".gs_fl .su-row-links .su-artifact-badge")].map((a) => a.href), quick: document.querySelectorAll(".gs_fl .su-row-links .su-quickread-link").length, scholarChipShown: [...document.querySelectorAll(".gs_or_aia")].some((a) => a.offsetParent) }));
  check("Code and Quick read are footer links, never title pills or a floating chip", rowShape.every((r) => !r.codeInTitle) && footerLinks.quick > 0 && !footerLinks.scholarChipShown, JSON.stringify(footerLinks));
  // One fixture row links to a repository. The badges' own "Report it on GitHub" links once gave every row a Code link.
  check("only the row that has code shows a Code link, and it goes to that repository", footerLinks.code.length === 1 && footerLinks.code[0] === "https://github.com/example/fixture-repo", JSON.stringify(footerLinks.code));
  const more = p.locator(".gs_r .su-badge-more").first();
  await more.focus();
  await p.keyboard.press("Enter");
  await p.waitForTimeout(300);
  const pop = await p.evaluate(() => { const el = document.getElementById("su-rankings-popover"); return el && !el.hidden ? [...el.querySelectorAll(".su-rankings-popover-source")].map((s) => s.textContent) : null; });
  check("the impact factor in the +N list names its data year", !!pop?.some((s) => /Journal Impact Factor.*\b20\d{2}\b/.test(s)), JSON.stringify(pop));
  await p.keyboard.press("Escape");
  await p.waitForTimeout(200);
  const popAfter = await p.evaluate(() => ({ hidden: document.getElementById("su-rankings-popover")?.hidden, focus: document.activeElement?.classList.contains("su-badge-more"), expanded: document.activeElement?.getAttribute("aria-expanded") }));
  check("+N opens every ranking with its source (and year where the list has one); Esc closes it and returns focus", !!pop && pop.length > 0 && pop.every((t) => /: /.test(t)) && pop.some((t) => /\d{4}/.test(t)) && popAfter.hidden && popAfter.focus && popAfter.expanded === "false", JSON.stringify({ pop, popAfter }));
  // The same two choices on each "+N" row, by keyboard, in a tall window and a short one.
  for (const height of [900, 420]) {
    await p.setViewportSize({ width: 1400, height });
    await more.evaluate((b) => b.scrollIntoView({ block: "center" }));
    await p.waitForTimeout(300);
    await more.focus();
    const scrollBefore = await p.evaluate(() => scrollY);
    await p.keyboard.press("Enter");
    const requests = [];
    const seen = (r) => requests.push(r.url());
    ctx.on("request", seen);
    const active = () => p.evaluate(() => { const a = document.activeElement; return { text: a?.textContent, name: a?.getAttribute("aria-label") || "", inPanel: !!a?.closest("#su-rankings-popover") }; });
    const tabTo = async (text) => { for (let i = 0; i < 30; i++) { await p.keyboard.press("Tab"); const a = await active(); if (a.text === text || !a.inPanel) return a; } return {}; };
    const toggle = await tabTo("Wrong or different?");
    await p.keyboard.press("Enter");
    const differs = await tabTo("Rank looks different elsewhere");
    await p.keyboard.press("Enter");
    await p.waitForTimeout(300);
    const open = await p.evaluate(() => {
      const panel = document.getElementById("su-rankings-popover");
      const note = document.getElementById(document.activeElement?.getAttribute("aria-controls") || "");
      const box = panel.getBoundingClientRect();
      const first = note?.querySelector("p")?.getBoundingClientRect();
      const report = panel.querySelector(".su-row-choices-body:not([hidden]) .su-badge-report a");
      return {
        shown: !panel.hidden && !!note && !note.hidden && first.height > 0,
        inView: !!first && first.top >= box.top && first.bottom <= box.bottom,
        github: !!note?.querySelector('a[href*="github"]') || /github/i.test(note?.textContent || ""),
        inside: box.top >= 0 && box.left >= 0 && box.bottom <= innerHeight && box.right <= innerWidth,
        box: [box.top, box.bottom, innerHeight, box.left, box.right, innerWidth].map(Math.round),
        issue: report ? new URL(report.href).searchParams.get("body") : "",
        href: report?.href || "",
        scrollY,
      };
    });
    ctx.off("request", seen);
    await p.keyboard.press("Escape");
    const closed = await p.evaluate(() => document.getElementById("su-rankings-popover").hidden && document.activeElement?.classList.contains("su-badge-more") && document.activeElement.getAttribute("aria-expanded") === "false");
    check(`"+N" rows: keyboard reaches "Rank looks different elsewhere" inside a ${height}px window; the note has no GitHub link, nothing is requested; Esc returns to +N`,
      /: .+, /.test(toggle.name || "") && !!differs.name && open.shown && open.inView && !open.github && open.inside && open.scrollY === scrollBefore && !requests.length && closed === true,
      JSON.stringify({ toggle, differs, open: { ...open, issue: undefined, href: undefined }, requests, closed, scrollBefore }));
    check(`"+N" row's "Wrong journal matched?" carries the venue, list, edition and version, and no page URL or query (${height}px)`,
      /Scholar shows: (?!Not available)./.test(open.issue) && /Matched in the list: (?!Not available)./.test(open.issue) && /Edition: (?!Not available)./.test(open.issue) && /Extension version: \d/.test(open.issue) && !/scholar\.google|sleep\+deprivation|sleep deprivation working/i.test(decodeURIComponent(open.href)),
      open.issue.replace(/\n+/g, " | "));
    // The source link, on the rows of a list with a page (Norwegian Register) and one without (ERA), by keyboard.
    const inNote = [];
    ctx.on("request", seen);
    requests.length = 0;
    for (const list of ["Norwegian Register", "(ERA)"]) {
      await more.focus();
      await p.keyboard.press("Enter");
      const row = p.locator("#su-rankings-popover li", { hasText: list });
      await row.locator(".su-row-choices-toggle").focus();
      await p.keyboard.press("Enter");
      await row.locator(".su-badge-differs-toggle").focus();
      // The note stays open from an earlier pass: open it only if it is shut.
      if (await p.evaluate(() => document.activeElement?.getAttribute("aria-expanded") !== "true")) await p.keyboard.press("Enter");
      await p.keyboard.press("Tab");
      await p.waitForTimeout(500);
      inNote.push(await p.evaluate(() => { const a = document.activeElement; return { text: a?.textContent, href: a?.getAttribute("href"), name: a?.getAttribute("aria-label") || "", target: a?.getAttribute("target"), rel: a?.getAttribute("rel"), ring: getComputedStyle(a).outlineStyle }; }));
      await p.keyboard.press("Escape");
    }
    ctx.off("request", seen);
    const [link, none] = inNote;
    const linkText = "Check at the source: open the Norwegian Register list page";
    check(`"+N" row's note has a "Check at the source" link, next in the keyboard order, only where the list has a page, with nothing requested (${height}px)`,
      link.href === "https://kanalregister.hkdir.no/" && link.text === linkText && link.name.startsWith(`${linkText}: `) && link.target === "_blank" && link.rel === "noopener noreferrer" && link.ring !== "none"
        && !none.href && none.text === "Open Options" && !requests.length,
      JSON.stringify({ inNote, requests }));
  }
  // Tab past either end closes the panel and moves on from the +N button.
  for (const [key, times] of [["Shift+Tab", 1], ["Tab", 40]]) {
    await more.focus();
    await p.keyboard.press("Enter");
    let hidden = false;
    for (let i = 0; i < times && !hidden; i++) {
      await p.keyboard.press(key);
      hidden = await p.evaluate(() => document.getElementById("su-rankings-popover").hidden);
    }
    const left = await p.evaluate(() => { const a = document.activeElement; const m = document.querySelector(".gs_r .su-badge-more"); return a === m || a === document.body ? "" : m.compareDocumentPosition(a) & Node.DOCUMENT_POSITION_FOLLOWING ? "after" : "before"; });
    check(`${key} past the end of the "+N" panel closes it and moves focus on from the button`, hidden && left === (key === "Tab" ? "after" : "before"), JSON.stringify({ hidden, left }));
  }
  // The last row (the impact factor) in a short window: the panel has to scroll inside, and doing so must not close it.
  {
    await p.setViewportSize({ width: 1400, height: 420 });
    await more.evaluate((b) => b.scrollIntoView({ block: "center" }));
    await p.waitForTimeout(300);
    await more.focus();
    await p.keyboard.press("Enter");
    const scrollBefore = await p.evaluate(() => scrollY);
    const row = p.locator("#su-rankings-popover li").last();
    await row.locator(".su-row-choices-toggle").focus();
    await p.keyboard.press("Enter");
    await row.locator(".su-badge-differs-toggle").focus();
    await p.keyboard.press("Enter");
    await p.waitForTimeout(200);
    const state = () => p.evaluate(() => {
      const panel = document.getElementById("su-rankings-popover");
      const box = panel.getBoundingClientRect();
      const li = panel.querySelector("li:last-child");
      const within = (el) => { const r = el.getBoundingClientRect(); return r.height > 0 && r.top >= box.top && r.bottom <= box.bottom; };
      return {
        open: !panel.hidden, row: li.querySelector(".su-rankings-popover-source").textContent,
        scrolled: panel.scrollTop, inside: box.top >= 0 && box.bottom <= innerHeight, scrollY,
        toggle: within(li.querySelector(".su-badge-differs-toggle")), end: within(li.querySelector(".su-badge-differs-note button")),
        focus: document.activeElement?.textContent,
      };
    });
    const opened = await state();
    const box = await p.locator("#su-rankings-popover").boundingBox();
    await p.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
    // A wheel event can be lost or land late on a slow runner: send it until the panel has moved.
    for (let i = 0; i < 5; i++) {
      await p.mouse.wheel(0, -2000);
      const moved = await p.waitForFunction((from) => document.getElementById("su-rankings-popover").scrollTop < from, opened.scrolled, { timeout: 2000 }).then(() => true, () => false);
      if (moved) break;
    }
    await p.waitForTimeout(300);
    const wheeled = await state();
    await p.keyboard.press("Tab");
    await p.waitForTimeout(300);
    const tabbed = await state();
    check('"+N" last row at 420px: the panel scrolls inside to show the note, and wheel and Tab keep it open',
      /Impact Factor/.test(opened.row) && opened.open && opened.inside && opened.scrolled > 0 && opened.toggle && opened.end && opened.scrollY === scrollBefore
        && wheeled.open && wheeled.scrolled < opened.scrolled && tabbed.open && tabbed.focus === "Open Options" && tabbed.end && tabbed.scrollY === scrollBefore,
      JSON.stringify({ opened, wheeled, tabbed, scrollBefore }));
    await p.keyboard.press("Escape");
    // Leave the pointer off the result titles, so no hover affects the checks that follow.
    await p.mouse.move(1, 1);
    await p.setViewportSize({ width: 1400, height: 900 });
  }
  // The badge popover's two choices, by keyboard, in a short window too: the note explains in place, with no GitHub link
  // and no request, and the grown popover stays inside the window.
  for (const height of [900, 420]) {
    await p.setViewportSize({ width: 1400, height });
    const ranked = p.locator(".gs_r .su-quality > .su-badge[aria-controls]:not(.su-badge-more)").first();
    await ranked.evaluate((b) => { b.scrollIntoView({ block: "center" }); b.focus(); });
    await p.keyboard.press("Enter");
    await p.keyboard.press("Tab");
    await p.keyboard.press("Tab");
    const tabbed = await p.evaluate(() => document.activeElement?.textContent);
    const requests = [];
    const seen = (r) => requests.push(r.url());
    ctx.on("request", seen);
    // The note stays open when the popover closes: the second pass shuts it first, so both passes open it.
    if (await p.evaluate(() => document.activeElement?.getAttribute("aria-expanded") === "true")) await p.keyboard.press("Enter");
    await p.keyboard.press("Enter");
    await p.waitForTimeout(400);
    const open = await p.evaluate(() => {
      const b = document.activeElement;
      const note = document.getElementById(b?.getAttribute("aria-controls") || "");
      const box = b?.closest(".su-badge-tooltip")?.getBoundingClientRect();
      return note && box ? {
        expanded: b.getAttribute("aria-expanded"),
        shown: !note.hidden && note.getBoundingClientRect().height > 0,
        inView: (() => { const r = note.querySelector("p").getBoundingClientRect(); return !!box && r.top >= box.top && r.bottom <= box.bottom; })(),
        github: !!note.querySelector('a[href*="github"]') || /github/i.test(note.textContent),
        inside: box.top >= 0 && box.left >= 0 && box.bottom <= innerHeight && box.right <= innerWidth,
        box: [box.top, box.bottom, innerHeight, box.left, box.right, innerWidth].map(Math.round),
      } : null;
    });
    await p.keyboard.press("Tab");
    const source = await p.evaluate(() => { const a = document.activeElement; return a?.matches(".su-badge-tooltip a.su-badge-differs-source") ? { href: a.getAttribute("href"), text: a.textContent, target: a.target, rel: a.rel, ring: getComputedStyle(a).outlineStyle } : null; });
    await p.waitForTimeout(500);
    ctx.off("request", seen);
    check(`The popover's note has a "Check at the source" link to the list's page, next in the keyboard order, with nothing requested (${height}px)`,
      source?.href === SCIMAGO && source.text === SOURCE_TEXT && source.target === "_blank" && source.rel === "noopener noreferrer" && source.ring !== "none" && !requests.length,
      JSON.stringify({ source, requests }));
    if (height === 900) {
      // Activating it opens the page in a new tab. The request is aborted by the route above, so nothing leaves.
      const asked = ctx.waitForEvent("request", { predicate: (r) => r.url() === SCIMAGO, timeout: 5000 }).then((r) => r.url(), () => "");
      const tab = ctx.waitForEvent("page", { timeout: 5000 }).catch(() => null);
      await p.keyboard.press("Enter");
      check("Enter on the popover's source link opens that page in a new tab", (await asked) === SCIMAGO, await asked);
      await (await tab)?.close().catch(() => {});
      await p.bringToFront();
      const opened = ctx.waitForEvent("page", { timeout: 5000 }).catch(() => null);
      await p.locator(".su-badge-tooltip .su-badge-differs-options:visible").first().focus();
      await p.keyboard.press("Enter");
      const options = await opened;
      await options?.waitForLoadState().catch(() => {});
      const url = options?.url() || "";
      check("Open Options in the popover's note opens the Options page", /options\.html/.test(url), url);
      await options?.close().catch(() => {});
      await p.bringToFront();
      await p.locator(".gs_r .su-quality > .su-badge[aria-controls]:not(.su-badge-more)").first().evaluate((b) => b.focus());
    }
    await p.keyboard.press("Escape");
    const closed = await p.evaluate(() => document.activeElement?.matches(".su-badge") && document.activeElement.getAttribute("aria-expanded") === "false");
    check(`"Rank looks different elsewhere" opens by keyboard inside a ${height}px window, with no GitHub link or request; Esc returns to the badge`,
      tabbed === "Rank looks different elsewhere" && open?.expanded === "true" && open.shown && open.inView && !open.github && open.inside && !requests.length && closed === true,
      JSON.stringify({ tabbed, open, requests, closed }));
  }
  await p.setViewportSize({ width: 1400, height: 900 });
  await p.locator("button.su-tools-toggle").click().catch(() => {});
  const toolsItems = await p.evaluate(() => [...document.querySelectorAll(".su-tools-menu button")].filter((b) => !b.hidden).map((b) => b.textContent.trim()));
  await p.keyboard.press("Escape");
  const toolsAfter = await p.evaluate(() => ({ hidden: document.querySelector(".su-tools-menu")?.hidden, focus: document.activeElement?.classList.contains("su-tools-toggle") }));
  const toolbar = await p.evaluate(() => [...document.querySelectorAll(".su-filter-trigger-row > button, .su-filter-trigger-row > .su-tools > button")].filter((b) => !b.hidden).map((b) => b.textContent.trim().replace(/\s+/g, " ")));
  check("toolbar leads with Filter and Review workspace; Related and Coverage check sit in Tools; Esc closes Tools", /^Filter/.test(toolbar[0]) && /^Review workspace/.test(toolbar[1]) && toolItemsOk(toolsItems) && toolsAfter.hidden && toolsAfter.focus, JSON.stringify({ toolbar, toolsItems, toolsAfter }));
  // Review workspace shows how far the review has got, read from local storage only.
  await sw.evaluate(() => chrome.storage.local.set({ reviewProjects: { fxreview: { id: "fxreview", name: "Fixture review", papers: { a: { title: "A" }, b: { title: "B" }, c: { title: "C" } }, decisions: { a: { status: "include", votes: [{ reviewerId: "you", status: "include", at: Date.now() }] } } } } }));
  const rv = await ctx.newPage();
  await rv.goto("https://scholar.google.com/scholar?hl=en&q=sleep+deprivation+working+memory");
  await rv.waitForSelector("button.su-review-workspace", { timeout: 20000 }).catch(() => {});
  await rv.waitForTimeout(800);
  const rvLabel = ((await rv.locator("button.su-review-workspace").first().textContent().catch(() => "")) || "").trim();
  await rv.close();
  await sw.evaluate(() => chrome.storage.local.remove("reviewProjects"));
  check("Review workspace shows the review's progress", rvLabel === "Review workspace (1/3)", `"${rvLabel}"`);
  function toolItemsOk(items) { return items.includes("Related (OpenAlex)") && items.some((t) => /^Coverage check/.test(t)); }
  // Opened marker: a click on a title link is remembered, shown as text, and stored locally. Navigation is cancelled so the page stays.
  await p.evaluate(() => document.addEventListener("click", (e) => { if (e.target.closest("a")) e.preventDefault(); }));
  const seenBefore = await p.evaluate(() => document.querySelectorAll(".su-seen-chip").length);
  const seenHitsBefore = scholarHits.length;
  await p.locator("#fx0").click();
  await p.waitForSelector(".gs_r .su-seen-opened", { timeout: 5000 }).catch(() => {});
  await p.waitForTimeout(1200);
  const openedChip = await p.evaluate(() => { const c = document.querySelector(".su-seen-opened"); return c ? { text: c.textContent, title: c.title } : null; });
  const seenStored = await sw.evaluate(async () => Object.values((await chrome.storage.local.get("seenPapers")).seenPapers || {}));
  check("clicking a result's title shows an Opened marker and stores the visit locally", seenBefore === 0 && openedChip?.text === "Opened" && /^Opened \d{4}-\d{2}-\d{2}/.test(openedChip.title) && seenStored.length === 1 && seenStored[0].opens === 1, JSON.stringify({ openedChip, stored: seenStored.length }));
  check("recording an opened result sends no request to Scholar", scholarHits.length === seenHitsBefore, `${scholarHits.length - seenHitsBefore} extra`);
  // The extension hides Scholar's [PDF] link and shows its own PDF button: a click on that button counts as opened too.
  // The button opens the file in a new tab, which the route blocks; close it so the page under test stays in front.
  const pdfPopup = ctx.waitForEvent("page", { timeout: 5000 }).catch(() => null);
  await p.locator(".gs_r").nth(2).locator('button[data-act="openpdf"]').click();
  (await pdfPopup)?.close().catch(() => {});
  await p.waitForTimeout(1200);
  const pdfChip = await p.locator(".gs_r").nth(2).locator(".su-seen-opened").count();
  const seenAfterPdf = await sw.evaluate(async () => Object.keys((await chrome.storage.local.get("seenPapers")).seenPapers || {}).length);
  check("clicking the extension's PDF button marks the result Opened too", pdfChip === 1 && seenAfterPdf === 2, `${pdfChip} marker, ${seenAfterPdf} stored`);
  await sw.evaluate(() => chrome.storage.local.remove("seenPapers"));
  await p.close();

  // Your own SJR quartile: set and undone by keyboard from the note, applied at once in every tab, nothing requested.
  {
    const url = "https://scholar.google.com/scholar?hl=en&q=sleep+deprivation+working+memory";
    // Lookups answer here, as they would online, so they are cached and a redraw has no reason to ask again.
    const openAlex = (route) => {
      const u = new URL(route.request().url());
      const title = u.searchParams.get("search") || "A work";
      const year = Number((u.searchParams.get("filter") || "").match(/\d{4}/)?.[0]) || 2020;
      const id = `W${[...title + u.pathname].reduce((h, c) => (h * 31 + c.charCodeAt(0)) >>> 0, 7)}`;
      const work = { id: `https://openalex.org/${id}`, display_name: title, publication_year: year, authorships: [], counts_by_year: [{ year, cited_by_count: 1 }], cited_by_count: 1, primary_location: { source: { id: "https://openalex.org/S1", display_name: "A source" } } };
      return route.fulfill({ status: 200, contentType: "application/json", headers: { "access-control-allow-origin": "*" }, body: JSON.stringify(u.pathname === "/works" ? { results: [work] } : work) });
    };
    await ctx.route("https://api.openalex.org/**", openAlex);
    const other = await ctx.newPage();
    await other.goto(url);
    await other.waitForSelector(".gs_r .su-quartile", { timeout: 20000 });
    const u = await ctx.newPage();
    await u.goto(url);
    await u.waitForSelector(".gs_r .su-quartile", { timeout: 20000 });
    await u.waitForTimeout(2500);
    const optionsPage = await ctx.newPage();
    await optionsPage.goto(`chrome-extension://${extId}/src/options/options.html`);
    await optionsPage.waitForSelector("#qualityQuartiles", { state: "attached", timeout: 10000 });
    await optionsPage.waitForTimeout(1500);
    await u.bringToFront();
    const row = u.locator(".gs_r.gs_or").first();
    const badge = row.locator(".su-quality > .su-quartile");
    const listQ = await badge.evaluate((b) => b.firstChild.textContent);
    const otherQ = listQ === "Q4" ? "Q3" : "Q4";
    const stored = () => sw.evaluate(async () => (await chrome.storage.local.get("settings")).settings?.qualityQuartiles || "");
    const otherBadges = () => row.evaluate((r) => [...r.querySelectorAll(".su-quality > .su-badge:not(.su-quartile)")].map((b) => b.firstChild?.textContent).join("|"));
    const badgesBefore = await otherBadges();
    const requests = [];
    const seen = (r) => { if (!r.url().startsWith("chrome-extension:")) requests.push(r.url()); };
    ctx.on("request", seen);
    const hitsBefore = scholarHits.length;
    const tabTo = async (match) => {
      for (let i = 0; i < 25; i++) {
        await u.keyboard.press("Tab");
        if (await u.evaluate(match.fn, match.arg)) return true;
      }
      return false;
    };
    const read = () => u.evaluate(() => {
      const r = document.querySelector(".gs_r.gs_or");
      const b = r.querySelector(".su-quality > .su-quartile");
      const tip = b?.querySelector(".su-badge-tooltip");
      const a = document.activeElement;
      return {
        text: b?.firstChild?.textContent, mark: b ? getComputedStyle(b, "::after").content : "",
        open: b?.getAttribute("aria-expanded"), status: tip?.querySelector(".su-quartile-fix-status")?.textContent || "",
        focus: a?.textContent, inNote: !!a?.closest(".su-badge-tooltip"), shown: !!a && a.getBoundingClientRect().height > 0,
        report: decodeURIComponent(tip?.querySelector(".su-badge-report a")?.href || ""),
      };
    });
    await badge.evaluate((b) => { b.scrollIntoView({ block: "center" }); b.focus(); });
    await u.keyboard.press("Enter");
    await tabTo({ fn: () => document.activeElement?.textContent === "Rank looks different elsewhere" });
    await u.keyboard.press("Enter");
    await tabTo({ fn: (q) => document.activeElement?.getAttribute("data-q") === q, arg: otherQ });
    await u.keyboard.press("Enter");
    await u.waitForFunction(() => document.activeElement?.classList.contains("su-quartile-fix-undo"), null, { timeout: 15000 }).catch(() => {});
    await u.waitForTimeout(800);
    const set = await read();
    const setText = await stored();
    check("your own quartile: set by keyboard, marked, note reopened with focus on Undo",
      set.text === otherQ && /yours/.test(set.mark) && set.open === "true" && set.inNote && set.shown && set.focus === `Undo: use SJR's ${listQ}`
        && set.status === `Your correction: ${otherQ}. SJR 2025 lists ${listQ}. Saved in this browser only.` && setText.endsWith(`,${otherQ}`),
      JSON.stringify({ ...set, report: undefined, setText }));
    check("the report link keeps the list's rank, and the venue's other badges are unchanged",
      set.report.includes(listQ) && !set.report.includes(otherQ) && await otherBadges() === badgesBefore, set.report.replace(/\n+/g, " | "));
    await other.waitForFunction((q) => document.querySelector(".gs_r .su-quality > .su-quartile.su-badge-corrected")?.firstChild?.textContent === q, otherQ, { timeout: 10000 }).catch(() => {});
    const otherTab = await other.locator(".gs_r.gs_or").first().locator(".su-quality > .su-quartile.su-badge-corrected").count();
    const boxAfter = await optionsPage.locator("#qualityQuartiles").inputValue();
    check("the correction shows in another Scholar tab and in an open Options page", otherTab === 1 && boxAfter === setText, JSON.stringify({ otherTab, boxAfter }));
    await u.keyboard.press("Enter");
    await u.waitForFunction(() => document.activeElement?.getAttribute("aria-pressed") === "true", null, { timeout: 15000 }).catch(() => {});
    await u.waitForTimeout(800);
    const undone = await read();
    const undoneText = await stored();
    check("your own quartile: one keystroke undoes it, with focus on the list's value",
      undone.text === listQ && undone.mark === "none" && undone.open === "true" && undone.inNote && undone.shown && undone.focus === listQ && undoneText === "",
      JSON.stringify({ ...undone, report: undefined, undoneText }));
    ctx.off("request", seen);
    check("setting and undoing a quartile requests nothing", !requests.length && scholarHits.length === hitsBefore, JSON.stringify([...new Set(requests)].slice(0, 5)));
    // Options with unsaved edits: a correction made meanwhile survives the save.
    await optionsPage.bringToFront();
    await optionsPage.evaluate(() => { const box = document.getElementById("qualityQuartiles"); box.value = "Journal Typed In Options,Q2"; box.dispatchEvent(new Event("input", { bubbles: true })); });
    await u.bringToFront();
    // Switching tabs may have closed the popover: open it and its note again.
    await badge.evaluate((b) => { b.blur(); b.focus(); });
    if (await badge.getAttribute("aria-expanded") !== "true") await u.keyboard.press("Enter");
    if (await badge.locator(".su-badge-differs-toggle").getAttribute("aria-expanded") !== "true") await badge.locator(".su-badge-differs-toggle").click();
    await badge.locator(`button[data-q="${otherQ}"]`).focus();
    await u.keyboard.press("Enter");
    await u.waitForFunction(() => document.activeElement?.classList.contains("su-quartile-fix-undo"), null, { timeout: 15000 }).catch(() => {});
    const row1 = await stored();
    await optionsPage.bringToFront();
    await optionsPage.click("#saveTop");
    await optionsPage.waitForTimeout(1000);
    const merged = await stored();
    check("Options saved over a correction made meanwhile keeps both", merged === `Journal Typed In Options,Q2\n${row1}` && await optionsPage.locator("#qualityQuartiles").inputValue() === merged, JSON.stringify(merged));
    await optionsPage.close();
    await other.close();
    // The same from a "+N" row, for a reader whose rows lead with other lists.
    await sw.evaluate(async () => { const { settings } = await chrome.storage.local.get("settings"); await chrome.storage.local.set({ settings: { ...settings, qualityQuartiles: "", primaryRankings: ["if"] } }); });
    await u.bringToFront();
    await u.waitForFunction(() => (document.querySelector(".gs_r .su-badge-more")?.dataset.kinds || "").split(" ").includes("quartile"), null, { timeout: 15000 }).catch(() => {});
    const inPanel = () => u.evaluate(() => {
      const a = document.activeElement;
      const li = a?.closest("#su-rankings-popover li");
      const tag = li?.querySelector(".su-quartile");
      return { text: tag?.textContent, corrected: !!tag?.classList.contains("su-badge-corrected"), focus: a?.textContent, shown: !!a && a.getBoundingClientRect().height > 0 };
    });
    await row.locator(".su-badge-more").evaluate((b) => { b.scrollIntoView({ block: "center" }); b.focus(); });
    await u.keyboard.press("Enter");
    const li = u.locator("#su-rankings-popover li", { has: u.locator(".su-quartile") });
    await li.locator(".su-row-choices-toggle").focus();
    await u.keyboard.press("Enter");
    await li.locator(".su-badge-differs-toggle").focus();
    await u.keyboard.press("Enter");
    await li.locator(`button[data-q="${otherQ}"]`).focus();
    await u.keyboard.press("Enter");
    await u.waitForFunction(() => document.activeElement?.classList.contains("su-quartile-fix-undo"), null, { timeout: 15000 }).catch(() => {});
    const panelSet = await inPanel();
    await u.keyboard.press("Enter");
    await u.waitForFunction(() => document.activeElement?.getAttribute("aria-pressed") === "true", null, { timeout: 15000 }).catch(() => {});
    const panelUndone = await inPanel();
    check('your own quartile from a "+N" row: set and undone by keyboard, the panel reopened with focus in it',
      panelSet.text === otherQ && panelSet.corrected && panelSet.shown && panelSet.focus === `Undo: use SJR's ${listQ}`
        && panelUndone.text === listQ && !panelUndone.corrected && panelUndone.shown && panelUndone.focus === listQ && await stored() === "",
      JSON.stringify({ panelSet, panelUndone }));
    await u.keyboard.press("Escape");
    await sw.evaluate(async () => { const { settings } = await chrome.storage.local.get("settings"); delete settings.primaryRankings; await chrome.storage.local.set({ settings }); });
    await u.close();
    await ctx.unroute("https://api.openalex.org/**", openAlex);
  }

  // 1b. Your own journal list and the Quick read filter.
  await sw.evaluate(() => chrome.storage.local.set({ customVenueList: { name: "Fixture list", uploadedAt: new Date().toISOString(), entries: [["Sleep", "A"], ["Nature", "B"]] } }));
  const q = await ctx.newPage();
  await q.goto("https://scholar.google.com/scholar?hl=en&q=sleep+deprivation+working+memory");
  await q.waitForSelector(".su-badge", { timeout: 20000 }).catch(() => {});
  await q.waitForTimeout(2000);
  // A row shows two preferred lists inline; "Your own list" is not one of them by default, so its badge may sit behind "+N".
  const custom = await q.locator(".gs_r .su-quality .su-custom, .gs_r .su-badge-more[data-kinds~='custom']").count();
  check("custom journal list adds its badges", custom >= 2, `${custom} custom badges (inline or behind +N)`);
  const filterBtn = q.locator("button", { hasText: /^Filter/ }).first();
  await filterBtn.click().catch(() => {});
  await q.waitForTimeout(500);
  const qr = q.locator('input[title^="Only results that have Scholar\'s Quick read"]').first();
  await qr.check().catch(() => {});
  await q.waitForTimeout(1200);
  const visibleRows = await q.evaluate(() => [...document.querySelectorAll(".gs_r.gs_or")].filter((r) => r.offsetParent !== null && !r.classList.contains("su-filtered-out")).length);
  check("Quick read filter keeps only the 3 rows with Quick read", visibleRows === 3, `${visibleRows} visible`);
  await sw.evaluate(() => chrome.storage.local.remove("customVenueList"));
  await q.close();

  // 1b2. Coverage check (free): an active check marks known papers, records where they were found, and asks Scholar for nothing.
  await sw.evaluate(() => chrome.storage.local.remove("coverageChecks"));
  const covHitsBefore = scholarHits.length;
  const cv = await ctx.newPage();
  await cv.goto("https://scholar.google.com/scholar?hl=en&q=sleep+deprivation+working+memory");
  await cv.waitForSelector("button.su-coverage-open", { timeout: 20000, state: "attached" }).catch(() => {});
  await cv.locator("button.su-tools-toggle").click().catch(() => {}); await cv.locator("button.su-coverage-open").click().catch(() => {});
  await cv.locator("#su-coverage-list").fill("10.1038/nature14539\nDecision support systems in practice\nWorking memory results that only page two has\n").catch(() => {});
  await cv.locator("#su-coverage button", { hasText: /^Start check/ }).click().catch(() => {});
  await cv.waitForSelector(".su-coverage-headline", { timeout: 10000 }).catch(() => {});
  await cv.waitForTimeout(500);
  const covHead = ((await cv.locator(".su-coverage-headline").first().textContent().catch(() => "")) || "").trim();
  const covBadges = await cv.locator(".su-known-badge").count();
  const covRows = await cv.evaluate(() => [...document.querySelectorAll(".su-coverage-table tbody tr")].map((tr) => [...tr.cells].map((c) => c.textContent.trim().slice(0, 60))));
  check("coverage check finds 2 of 3 known papers on page 1 and says what it covers", covHead === "Found 2 of 3 on the pages you opened (page 1).", covHead);
  check("coverage check marks the found papers with a Known badge", covBadges === 2, `${covBadges} badges`);
  check("coverage check table shows status, query, page and rank", covRows.length === 3 && covRows[0][1] === "Found" && /page 1, rank 5/.test(covRows[0][2]) && covRows[2][1] === "Not found yet", JSON.stringify(covRows));
  const covStored = await sw.evaluate(async () => { const { coverageChecks } = await chrome.storage.local.get("coverageChecks"); return coverageChecks; });
  check("coverage check keeps the list and the hits in local storage", covStored?.checks?.length === 1 && covStored.checks[0].hits.length === 2 && covStored.activeId === covStored.checks[0].id, JSON.stringify(covStored).slice(0, 160));
  // Sorting the page by citations moves the rows; the ranks already recorded must not change.
  const covOrderBefore = await cv.evaluate(() => [...document.querySelectorAll(".gs_r.gs_or .gs_rt")].map((h) => h.textContent.trim().slice(0, 12)).join("|"));
  await cv.locator("button", { hasText: /^Filter/ }).first().click().catch(() => {});
  await cv.locator("select.su-filter-sort-citations").selectOption("low").catch(() => {});
  await cv.waitForTimeout(1500);
  const covAfterSort = await sw.evaluate(async () => { const { coverageChecks } = await chrome.storage.local.get("coverageChecks"); return coverageChecks?.checks?.[0]?.hits?.map((h) => h.rank).sort((a, b) => a - b); });
  const covOrderAfter = await cv.evaluate(() => [...document.querySelectorAll(".gs_r.gs_or .gs_rt")].map((h) => h.textContent.trim().slice(0, 12)).join("|"));
  const covBadgesAfterSort = await cv.locator(".su-known-badge").count();
  const covTitlesClean = await cv.evaluate(() => ![...document.querySelectorAll(".gs_rt")].some((h) => /Known|Possible match/.test(h.textContent)));
  check("coverage check keeps its ranks and badges when the page is sorted, and leaves titles alone", covOrderBefore !== covOrderAfter && JSON.stringify(covAfterSort) === "[5,8]" && covBadgesAfterSort === 2 && covTitlesClean, `${JSON.stringify(covAfterSort)}, ${covBadgesAfterSort} badges, titles clean ${covTitlesClean}, rows moved ${covOrderBefore !== covOrderAfter}`);
  check("coverage check sends no extra Scholar requests", scholarHits.slice(covHitsBefore).filter((h) => !h.startsWith("/scholar?hl=en&q=")).length === 0, scholarHits.slice(covHitsBefore).join(", "));
  // Page 2: Scholar's data-rp already counts from the top of the search, so the page-2 paper is rank 14 on page 2.
  await cv.goto("https://scholar.google.com/scholar?hl=en&q=sleep+deprivation+working+memory&start=10");
  await cv.waitForSelector(".su-known-badge", { timeout: 15000 }).catch(() => {});
  await cv.locator("button.su-tools-toggle").click().catch(() => {}); await cv.locator("button.su-coverage-open").click().catch(() => {});
  await cv.waitForSelector(".su-coverage-headline", { timeout: 10000 }).catch(() => {});
  const covHead2 = ((await cv.locator(".su-coverage-headline").first().textContent().catch(() => "")) || "").trim();
  const covHit2 = await sw.evaluate(async () => { const { coverageChecks } = await chrome.storage.local.get("coverageChecks"); return (coverageChecks?.checks?.[0]?.hits || []).filter((h) => h.page === 2).map((h) => [h.page, h.rank]); });
  check("coverage check on page 2 ranks the page-2 paper 14 and says page 2", covHead2 === "Found 3 of 3 on the pages you opened (pages 1-2)." && JSON.stringify(covHit2) === "[[2,14]]", `${covHead2} ${JSON.stringify(covHit2)}`);
  await sw.evaluate(() => chrome.storage.local.remove("coverageChecks"));
  await cv.close();

  // 1c. Pro review workspace: import a PubMed and a Scopus file and check the search log and duplicate matching.
  // Pro comes from ExtensionPay's own offline cache (an active trial), which the worker trusts when it cannot reach
  // ExtensionPay; every non-Scholar request is blocked here, so it always takes that path.
  await sw.evaluate(async () => {
    const user = { paid: false, paidAt: null, installedAt: new Date(Date.now() - 864e5).toISOString(), trialStartedAt: new Date().toISOString(), subscriptionStatus: null };
    // A key makes ExtPay try the network (blocked here, so it fails over to the cache); without one it reports a free user.
    await chrome.storage.sync.set({ extensionpay_user: user, extensionpay_api_key: "e2e-offline-key" });
    await chrome.storage.local.set({ extensionpay_user: user, suExtpayOkAt: Date.now() });
  });
  const w = await ctx.newPage();
  w.on("dialog", (d) => d.accept(d.type() === "prompt" ? "E2E review" : undefined));
  await w.goto("https://scholar.google.com/scholar?hl=en&q=sleep+deprivation+working+memory");
  await w.waitForSelector(".su-badge", { timeout: 20000 }).catch(() => {});
  await w.locator("button", { hasText: /^Review workspace$/ }).first().click();
  await w.waitForSelector('[data-review-new="1"]', { timeout: 10000 }).catch(async () => {
    const seen = await w.evaluate(() => [...document.querySelectorAll('[class*="su-pro-prompt"], [class*="su-review"], [role="dialog"]')].filter((e) => e.offsetParent !== null).map((e) => (e.className + ": " + e.textContent.trim().slice(0, 120))).slice(0, 4));
    const ent = await sw.evaluate(async () => { try { const r = await new Promise((res) => chrome.runtime.sendMessage({ action: "getEntitlementStatus" }, res)); return r; } catch (e) { return String(e); } });
    console.log("DEBUG visible:", JSON.stringify(seen), "| entitlement:", JSON.stringify(ent));
    throw new Error("workspace did not open");
  });
  const projectsBefore = await w.locator("#su-review-project-select option").count();
  await w.click('[data-review-new="1"]');
  // wait until the new project exists before importing into it
  await w.waitForFunction((n) => document.querySelectorAll("#su-review-project-select option").length > n, projectsBefore, { timeout: 10000 }).catch(() => {});
  await w.click('[data-review-tab="import"]');
  const logRows = () => w.evaluate(() => document.querySelectorAll(".su-review-import tbody tr").length);
  const doImport = async (db, query, file) => {
    await w.waitForSelector("#su-review-ref-file", { timeout: 10000 });
    const before = await logRows();
    await w.fill("#su-review-imp-db", db);
    await w.fill("#su-review-imp-query", query);
    await w.setInputFiles("#su-review-ref-file", path.join(ROOT, "tests/e2e/fixtures", file));
    await w.click('[data-review-run-import="1"]');
    // wait for this import's search-log row instead of a fixed pause (a slow run used to overwrite the first import)
    await w.waitForFunction((n) => document.querySelectorAll(".su-review-import tbody tr").length > n, before, { timeout: 15000 }).catch(() => {});
  };
  await doImport("PubMed", "test AND synthetic", "pubmed-sample.nbib");
  await doImport("Scopus", "TITLE-ABS(test)", "scopus-sample.ris");
  const log = await w.evaluate(() => [...document.querySelectorAll(".su-review-import tbody tr")].map((tr) => [...tr.children].map((td) => td.textContent.trim())));
  const row = (db) => log.find((r) => r[0] === db) || [];
  check("review workspace logs both imports", log.length === 2, JSON.stringify(log.map((r) => [r[0], r[4], r[5], r[6]])));
  check("PubMed import adds 3 new records", row("PubMed")[4] === "3" && row("PubMed")[5] === "3" && row("PubMed")[6] === "0");
  check("Scopus import matches 1 duplicate by DOI and adds 2", row("Scopus")[4] === "3" && row("Scopus")[5] === "2" && row("Scopus")[6] === "1");
  // Add page results also records the Scholar search itself.
  const rowsBefore = await logRows();
  await w.click('[data-review-add-page="1"]');
  await w.waitForFunction((n) => document.querySelectorAll(".su-review-import tbody tr").length > n, rowsBefore, { timeout: 10000 }).catch(() => {});
  const log2 = await w.evaluate(() => [...document.querySelectorAll(".su-review-import tbody tr")].map((tr) => [...tr.children].map((td) => td.textContent.trim())));
  const gs = log2.find((r) => r[0] === "Google Scholar") || [];
  check("Add page results logs the Scholar search", gs[2] === "sleep deprivation working memory" && gs[4] === "10", JSON.stringify(gs));
  await w.close();

  // 2. Author profile with default settings: no automatic "Show more".
  scholarHits.length = 0;
  const a = await ctx.newPage();
  await a.goto("https://scholar.google.com/citations?user=FIXTURE&hl=en");
  await a.waitForTimeout(7000);
  const extraOnProfile = scholarHits.filter((h) => h.includes("cstart=")).length;
  check("profile visit (default) sends no extra Scholar requests", extraOnProfile === 0, `${extraOnProfile} extra: ${scholarHits.filter((h) => h.includes("cstart=")).join(", ")}`);
  const partial = await a.evaluate(() => !!document.querySelector(".su-author-partial-note") && !!document.querySelector("[data-load-all-publications]"));
  check("profile shows partial-stats note and Load all", partial);
  // Look up lineage searches the bundled 900,000-name genealogy list. It used to index every name first (about
  // 3.5 s, long enough that the "Looking up" status never painted); now it normalizes only names with the surname.
  const lineageStart = Date.now();
  await a.click("[data-lineage-lookup]").catch(() => {});
  const sawLoading = await a.waitForSelector(".su-lineage-card [role=status]", { timeout: 2000 }).then(() => true, () => false);
  const lineageText = await a.waitForFunction(() => {
    const t = document.querySelector(".su-lineage-card")?.textContent || "";
    return /No advisor–student record|View lineage/.test(t) ? t : null;
  }, null, { timeout: 20000 }).then((h) => h.jsonValue(), () => "");
  const lineageMs = Date.now() - lineageStart;
  check("Look up lineage answers within 1.5 s and shows its status first", !!lineageText && lineageMs < 1500 && sawLoading,
    `${(lineageMs / 1000).toFixed(1)} s, status shown: ${sawLoading}, "${String(lineageText).replace(/\s+/g, " ").trim().slice(0, 60)}"`);
  // During a Scholar cooldown, Load all asks Scholar for nothing.
  // Same value noteScholarBlock() writes: blocked now, wait 15 min.
  await sw.evaluate(() => chrome.storage.local.set({ scholarCooldownUntil: Date.now() + 15 * 60 * 1000 }));
  scholarHits.length = 0;
  await a.click("[data-load-all-publications]").catch(() => {});
  await a.waitForTimeout(2500);
  const duringCooldown = scholarHits.filter((h) => h.includes("cstart=")).length;
  const msg = await a.locator("[data-load-all-publications]").first().textContent().catch(() => "");
  check("Load all waits out a Scholar cooldown", duringCooldown === 0 && /Try again in/.test(msg || ""), `${duringCooldown} requests, "${(msg || "").trim()}"`);
  // The CAPTCHA message says "complete it, then try again": a normal Scholar page loaded after the block ends the wait.
  await a.reload();
  await a.waitForSelector("[data-load-all-publications]", { timeout: 20000 }).catch(() => {});
  scholarHits.length = 0;
  await a.click("[data-load-all-publications]").catch(() => {});
  await a.waitForTimeout(2500);
  const afterReload = scholarHits.filter((h) => h.includes("cstart=")).length;
  const leftKey = await sw.evaluate(async () => (await chrome.storage.local.get("scholarCooldownUntil")).scholarCooldownUntil || 0);
  check("a normal page loaded after the block ends the cooldown", afterReload > 0 && !leftKey, `${afterReload} requests, cooldown key ${leftKey ? "still set" : "cleared"}`);
  await sw.evaluate(() => chrome.storage.local.remove("scholarCooldownUntil"));
  await a.close();

  // 3. Opt-in switch brings the automatic loading back.
  await sw.evaluate(async () => { const { settings } = await chrome.storage.local.get("settings"); await chrome.storage.local.set({ settings: { ...(settings || {}), autoLoadAuthorPapers: true } }); });
  scholarHits.length = 0;
  const b = await ctx.newPage();
  await b.goto("https://scholar.google.com/citations?user=FIXTURE&hl=en");
  await b.waitForTimeout(7000);
  const extraOptIn = scholarHits.filter((h) => h.includes("cstart=")).length;
  check("with the switch on, the profile loads more automatically", extraOptIn > 0, `${extraOptIn} extra`);
  await b.close();
  // 3a. A country domain from the manifest list gets the same badges (the listing names 39 of them).
  const de = await ctx.newPage();
  await de.goto("https://scholar.google.de/scholar?hl=de&q=sleep+deprivation+working+memory");
  await de.waitForSelector(".su-badge", { timeout: 15000 }).catch(() => {});
  const deBadges = await de.locator(".su-badge").count();
  check("country domain (scholar.google.de) shows badges", deBadges > 0, `${deBadges} badges`);
  // Citation counts come from the "Cited by" link's address, so German link text gives the same velocity badges.
  await de.waitForTimeout(1500);
  const deVelocity = await de.locator(".su-velocity").count();
  check("German interface: citation velocity matches the English page", deVelocity > 0 && deVelocity === enVelocity, `${deVelocity} German, ${enVelocity} English`);
  await de.close();
  // 3c. "View article" page: venue badges, actions, chart numbers, author position, all without a Scholar request.
  scholarHits.length = 0;
  const art = await ctx.newPage();
  await art.context().grantPermissions(["clipboard-read", "clipboard-write"], { origin: "https://scholar.google.com" }).catch(() => {});
  await art.goto("https://scholar.google.com/citations?view_op=view_citation&hl=en&user=eEcALuEAAAAJ&citation_for_view=eEcALuEAAAAJ:0EnyYjriUFMC");
  await art.waitForSelector(".su-article-actions", { timeout: 15000 }).catch(() => {});
  await art.waitForTimeout(1500);
  const artInfo = await art.evaluate(() => ({
    venueBadges: document.querySelectorAll("#gsc_oci_table .su-quality .su-badge").length,
    buttons: [...document.querySelectorAll(".su-article-actions button")].map((b) => b.textContent),
    cites: document.querySelector(".su-article-cites")?.textContent || "",
    pos: document.querySelector(".su-article-author-pos")?.textContent || "",
    profileStats: !!document.querySelector(".su-author-stats, #su-author-stats"),
  }));
  check("article page: journal badges on the venue line", artInfo.venueBadges > 0, `${artInfo.venueBadges} badges`);
  check("article page: Save, Copy BibTeX and Copy RIS; no DOI button when the page shows no DOI", JSON.stringify(artInfo.buttons) === JSON.stringify(["Save to library", "Copy BibTeX", "Copy RIS"]), JSON.stringify(artInfo.buttons));
  // The fixture has 313 citations since 2020, so the yearly average falls each New Year.
  const perYear = Math.round(313 / (new Date().getFullYear() - 2020));
  check("article page: numbers from the citation chart", artInfo.cites.includes(`${perYear} citations a year on average`) && /peak 73 in 2025/.test(artInfo.cites), artInfo.cites);
  check("article page: where the profile's owner sits among the authors", artInfo.pos === "Sagar Samtani is author 2 of 4.", artInfo.pos);
  await art.locator(".su-article-actions button", { hasText: "Copy BibTeX" }).click();
  await art.waitForTimeout(300);
  const artBib = await art.evaluate(() => navigator.clipboard.readText().catch(() => ""));
  check("article page: BibTeX carries every author, volume, number and pages", /author=\{Yunji Liang and Sagar Samtani and Bin Guo and Zhiwen Yu\}/.test(artBib) && /volume=\{7\}/.test(artBib) && /number=\{9\}/.test(artBib) && /pages=\{9128--9143\}/.test(artBib), artBib.split("\n")[0]);
  await art.locator(".su-article-actions button", { hasText: "Save to library" }).click();
  await art.waitForTimeout(800);
  const savedArt = await sw.evaluate(async () => (await chrome.storage.local.get("savedPapers")).savedPapers?.["cid:2392274550987972984"] || null);
  check("article page: Save stores the full record under the paper's cluster key", savedArt?.volume === "7" && savedArt?.pages === "9128-9143" && /Bin Guo/.test(savedArt?.authorsVenue || ""), savedArt ? savedArt.authorsVenue : "not saved");
  check("article page: no Scholar request beyond the page itself", scholarHits.length === 1, `${scholarHits.length} requests`);
  await art.close();
  const artR = await ctx.newPage();
  await artR.goto("https://scholar.google.com/citations?view_op=view_citation&hl=en&user=eEcALuEAAAAJ&citation_for_view=eEcALuEAAAAJ:0EnyYjriUFMC&retracted=1");
  await artR.waitForSelector(".su-article-actions", { timeout: 15000 }).catch(() => {});
  const artR2 = await artR.evaluate(() => ({ doi: document.querySelector('.su-article-actions button[data-act="copydoi"]')?.dataset.doi || "", flag: !!document.querySelector(".su-article-actions .su-retraction-neutral") }));
  check("article page: DOI from the title link, checked against the bundled retraction list", artR2.doi === "10.1016/S0140-6736(97)11096-0" && artR2.flag, JSON.stringify(artR2));
  await artR.close();
  // 3b. Options: the two Scholar-request switches save and survive a reload.
  await sw.evaluate(async () => { const { settings } = await chrome.storage.local.get("settings"); await chrome.storage.local.set({ settings: { ...(settings || {}), autoLoadAuthorPapers: false, emergingSampleScholarPages: false } }); });
  const o = await ctx.newPage();
  await o.goto(`chrome-extension://${extId}/src/options/options.html`);
  await o.waitForSelector("#autoLoadAuthorPapers", { state: "attached", timeout: 10000 });
  await o.evaluate(() => { for (const id of ["autoLoadAuthorPapers", "emergingSampleScholarPages"]) { const el = document.getElementById(id); el.checked = true; el.dispatchEvent(new Event("change", { bubbles: true })); } });
  await o.click("#saveTop");
  await o.waitForTimeout(800);
  const stored = await sw.evaluate(async () => { const { settings } = await chrome.storage.local.get("settings"); return { a: settings?.autoLoadAuthorPapers, e: settings?.emergingSampleScholarPages, n: Object.keys(settings || {}).length }; });
  await o.reload();
  await o.waitForSelector("#autoLoadAuthorPapers", { state: "attached", timeout: 10000 });
  await o.waitForTimeout(500);
  const shown = await o.evaluate(() => [document.getElementById("autoLoadAuthorPapers").checked, document.getElementById("emergingSampleScholarPages").checked]);
  check("Options saves both Scholar-request switches and shows them after reload", stored.a === true && stored.e === true && shown[0] && shown[1], `stored ${JSON.stringify(stored)}, shown ${JSON.stringify(shown)}`);
  // Options says where each built-in badge comes from, with entry counts read from the bundled files.
  await o.evaluate(() => { const d = document.getElementById("badgeSources"); d.open = true; });
  await o.waitForFunction(() => [...document.querySelectorAll("#badgeSourcesTable td.num")].length >= 15 && ![...document.querySelectorAll("#badgeSourcesTable td.num")].some((td) => td.textContent === "…"), null, { timeout: 15000 }).catch(() => {});
  const sources = await o.evaluate(() => [...document.querySelectorAll("#badgeSourcesTable tbody tr")].map((tr) => [...tr.cells].map((c) => c.textContent.trim())));
  // Columns: Badge, List, Edition, Source, Entries.
  const entries = (r) => r[4];
  const badCounts = sources.filter((r) => r.length !== 5 || !(Number(String(entries(r)).replace(/\D/g, "")) > 0));
  const missingEdSrc = sources.filter((r) => !r[2] || !r[3]);
  check("Options lists where each badge comes from, with edition, source and entry counts", sources.length === 15 && badCounts.length === 0 && missingEdSrc.length === 0, sources.map((r) => `${r[0]} ${entries(r)}`).join("; "));
  await o.close();

  // Importing an SJR export says which year is in use and how it differs from the built-in list, also after a reload.
  // One journal differs, one is the same and one is invented. The reader's own row for the unchanged one must not count.
  await sw.evaluate(async () => { const { settings } = await chrome.storage.local.get("settings"); await chrome.storage.local.set({ settings: { ...(settings || {}), qualityQuartiles: "Management Science,Q4" } }); });
  const s = await ctx.newPage();
  await s.goto(`chrome-extension://${extId}/src/options/options.html`);
  const summary = () => s.locator("#scimagoMeta").textContent();
  const summaryMatches = async (re) => {
    await s.waitForFunction((src) => new RegExp(src).test(document.getElementById("scimagoMeta").textContent), re.source, { timeout: 15000 }).catch(() => {});
    return re.test(await summary());
  };
  const sjrFile = (name, header) => ({ name, mimeType: "text/csv", buffer: Buffer.from(`Title;SJR Best Quartile${header}\nMIS Quarterly: Management Information Systems;Q4\nManagement Science;Q1\nInvented Journal Of Testing;Q1\n`) });
  // First with the built-in file unreadable: the import still succeeds and no count is stated.
  await s.evaluate(() => { const real = window.fetch; window.fetch = (u, ...rest) => (/scimago_2025/.test(String(u)) ? Promise.reject(new Error("unreadable")) : real(u, ...rest)); });
  await s.setInputFiles("#importScimagoFile", sjrFile("journals.csv", ""));
  const unread = await summaryMatches(/year not recorded\. It could not be compared/);
  check("Options imports an SJR file and states no count when the built-in list cannot be read", unread && !/different quartile/.test(await summary()), await summary());
  await s.reload();
  await s.setInputFiles("#importScimagoFile", sjrFile("journals.csv", ";Total Docs. (2023)"));
  const expected = /your imported SCImago file, 2023\. Compared with the built-in 2025 list, 1 journal has a different quartile, 1 is new and [0-9,]+ built-in journals are not in this list\./;
  check("Options says the year in use and how many journals differ from the built-in list", await summaryMatches(expected), await summary());
  await s.reload();
  check("Options still says it after a reload", await summaryMatches(expected), await summary());
  // Many of SCImago's "xls" downloads are HTML tables.
  const table = [["Title", "SJR Best Quartile", "Total Docs. (2022)"], ["MIS Quarterly: Management Information Systems", "Q4", "3"]]
    .map((cells, i) => `<tr>${cells.map((c) => (i ? `<td>${c}</td>` : `<th>${c}</th>`)).join("")}</tr>`).join("");
  await s.setInputFiles("#importScimagoFile", { name: "journals.xls", mimeType: "application/vnd.ms-excel", buffer: Buffer.from(`<table>${table}</table>`) });
  check("Options reads an HTML-table SJR export and its year", await summaryMatches(/imported SCImago file, 2022\..* 1 journal has a different quartile, 0 are new /), await summary());
  await s.click("#clearScimagoQuartiles");
  check("Options says no SJR list is loaded after Clear", await summaryMatches(/^No SJR list is loaded\./), await summary());
  await s.close();

  // The popup's backup button writes the whole library, not only the papers.
  const pu = await ctx.newPage();
  await pu.goto(`chrome-extension://${extId}/src/popup/popup.html`);
  await pu.evaluate(async () => {
    const { savedPapers = {}, libraryState = {} } = await chrome.storage.local.get(["savedPapers", "libraryState"]);
    await chrome.storage.local.set({
      savedPapers: { ...savedPapers, e2eBackup: { key: "e2eBackup", title: "Invented backup paper", collections: ["col_e2e"] } },
      libraryState: { ...libraryState, collections: [...(libraryState.collections || []), { id: "col_e2e", name: "Invented collection" }] }
    });
  });
  const [download] = await Promise.all([pu.waitForEvent("download", { timeout: 10000 }), pu.click("#exportJson")]);
  const backup = JSON.parse(fs.readFileSync(await download.path(), "utf8"));
  await pu.waitForFunction(() => document.getElementById("hint").textContent, null, { timeout: 5000 }).catch(() => {});
  const exported = await pu.evaluate(() => {
    const hint = document.getElementById("hint");
    return { text: hint.textContent, fits: hint.scrollWidth <= hint.clientWidth && document.body.scrollWidth <= document.body.clientWidth };
  });
  check("popup backup holds collections with the papers", /^scholar-utility-belt-\d+\.json$/.test(download.suggestedFilename()) && backup.savedPapers.e2eBackup?.collections[0] === "col_e2e" && !!backup.libraryState?.collections.some((c) => c.id === "col_e2e") && !("settings" in backup), JSON.stringify(Object.keys(backup)));
  check("popup says what the backup holds and leaves out, inside its width", /holds only saved papers, notes, tags, collections, saved searches and watched folders\./.test(exported.text) && /The rest stays in this browser, including review projects, reading queue, hidden items, watch lists, Search translator saves, settings and SJR choices\./.test(exported.text) && exported.fits, exported.text);
  await pu.close();
  const lib = await ctx.newPage();
  await lib.goto(`chrome-extension://${extId}/src/library/library.html`);
  await lib.waitForTimeout(1000);
  const [libFile] = await Promise.all([lib.waitForEvent("download", { timeout: 10000 }), lib.click("#exportLibrary")]);
  const libBackup = JSON.parse(fs.readFileSync(await libFile.path(), "utf8"));
  await lib.waitForFunction(() => document.getElementById("importStatus").textContent, null, { timeout: 5000 }).catch(() => {});
  const libNote = await lib.textContent("#importStatus");
  check("Library export writes the same backup and note as the popup", libFile.suggestedFilename() === "library-export.json" && JSON.stringify(libBackup.savedPapers) === JSON.stringify(backup.savedPapers) && JSON.stringify(libBackup.libraryState) === JSON.stringify(backup.libraryState) && libNote === exported.text, libNote);
  await lib.close();

  // 4. The extension's own pages load without errors.
  for (const pg of ["src/options/options.html", "src/library/library.html", "src/popup/popup.html"]) {
    const x = await ctx.newPage();
    await x.goto(`chrome-extension://${extId}/${pg}`);
    await x.waitForTimeout(1500);
    await x.close();
  }
  check("no uncaught exceptions or console errors from the extension", errors.length === 0, errors.slice(0, 6).join(" | "));
} finally {
  await ctx.close();
  fs.rmSync(profileDir, { recursive: true, force: true });
}
const failed = results.filter((r) => !r.ok).length;
console.log(`\n${results.length - failed}/${results.length} passed`);
process.exit(failed ? 1 : 0);
