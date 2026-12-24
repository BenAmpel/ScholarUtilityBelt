#!/usr/bin/env node
// "Top 10% cited" labels on a profile, in Microsoft Edge, with OpenAlex answered from here: off by default, on and off
// from View Settings, only on the papers that qualify, and unavailable when no author matches. Nothing reaches Google or
// OpenAlex. Run: node scripts/e2e/top10.mjs   (SHOTS=/some/dir saves light and dark screenshots)
import { chromium } from "playwright";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
const EXT = path.resolve(ROOT, process.env.EXT_DIR || ".");
const EDGE = process.env.EDGE_PATH || "/Volumes/Extreme SSD/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge";
const profile = fs.readFileSync(path.join(ROOT, "tests/e2e/fixtures/scholar-profile.html"), "utf8");
let failed = 0;
const check = (name, ok, detail = "") => { if (!ok) failed += 1; console.log(`${ok ? "PASS" : "FAIL"}  ${name}${detail ? "  (" + detail + ")" : ""}`); };

const work = (title, year, top10, extra = {}) => ({
  display_name: title, publication_year: year, type: "article",
  authorships: [{ author: { display_name: "Fixture Author" } }],
  citation_normalized_percentile: { value: top10 ? 0.97 : 0.4, is_in_top_1_percent: false, is_in_top_10_percent: top10 }, ...extra
});
const WORKS = [
  work("Deep learning 4", 2015, true),
  work("ImageNet classification with deep convolutional neural networks 5", 2017, true),
  work("Functional imaging of working memory after 24 hr of total sleep deprivation 1", 2004, false),
  work("Decreased cortical response to verbal working memory following sleep deprivation 2", 2005, true, { type: "book" }),
  work("A paper from the next page", 2012, true), // only on the profile after "Show more"
  work("Decision support systems in practice 7", 2002, true) // ten years off the profile's 2012: another paper
];
const EXPECTED = ["Deep learning 4", "ImageNet classification with deep convolutional neural networks 5"];

const ctx = await chromium.launchPersistentContext(fs.mkdtempSync(path.join(os.tmpdir(), "sub-top10-")), {
  executablePath: EDGE, headless: false,
  args: [`--disable-extensions-except=${EXT}`, `--load-extension=${EXT}`, "--headless=new", "--no-first-run"],
  viewport: { width: 1400, height: 900 }
});
const json = (body) => ({ status: 200, contentType: "application/json", headers: { "access-control-allow-origin": "*" }, body: JSON.stringify(body) });
let authorSearches = 0;
await ctx.route("**/*", (route) => {
  const u = new URL(route.request().url());
  if (/^scholar\.google\./.test(u.hostname)) {
    if (u.pathname === "/citations" && !u.searchParams.has("cstart") && ["FIXTURE", "NOMATCH"].includes(u.searchParams.get("user"))) {
      const body = u.searchParams.get("user") === "NOMATCH" ? profile.replaceAll("Fixture Author", "Someone Else") : profile;
      return route.fulfill({ status: 200, contentType: "text/html", body });
    }
    return route.fulfill({ status: 204, body: "" });
  }
  if (u.protocol === "chrome-extension:" || u.protocol === "data:") return route.continue();
  if (u.hostname === "api.openalex.org") {
    if (u.pathname === "/authors") {
      if (u.searchParams.get("select") === "id") authorSearches += 1; // the author panel asks /authors as well
      return route.fulfill(json({ results: [{ id: u.searchParams.get("search") === "Fixture Author" ? "https://openalex.org/A1" : "https://openalex.org/A2" }] }));
    }
    if ((u.searchParams.get("filter") || "").includes("author.id:A1")) return route.fulfill(json({ results: WORKS }));
    return route.fulfill(json({ results: [] }));
  }
  return route.abort();
});
if (!ctx.serviceWorkers()[0]) await ctx.waitForEvent("serviceworker", { timeout: 20000 });

const labelled = (p) => p.$$eval(".gsc_a_tr", (rows) => rows.filter((r) => r.querySelector(".su-top-decile-badge")).map((r) => r.querySelector(".gsc_a_at").firstChild.textContent.trim())); // firstChild: "Deep learning 4" also gets a Code badge
const TOGGLE = "[data-top-decile-toggle]";
const open = async (user, scheme = "light") => {
  const p = await ctx.newPage();
  p.on("pageerror", (e) => check("no uncaught error", false, e.message));
  await p.emulateMedia({ colorScheme: scheme });
  await p.goto(`https://scholar.google.com/citations?user=${user}&hl=en`);
  await p.waitForSelector(".su-view-settings-trigger", { timeout: 30000 });
  return p;
};
// The switch is clicked by event, without opening its menu: a real click and the menu's transition both wait for
// animation frames, and a Mac with its screen locked draws none.
const flip = async (p) => { await p.waitForSelector(TOGGLE, { state: "attached" }); await p.locator(TOGGLE).dispatchEvent("click"); };
const stat = '[data-stat-tooltip="top10Share"]';

try {
  let p = await open("FIXTURE");
  await p.waitForSelector(stat, { state: "attached", timeout: 30000 }); // it sits in the closed metrics menu
  const statText = (await p.locator(stat).textContent()).replace(/\s+/g, " ").trim();
  check("the stat uses the three papers that can be judged", /67%/.test(statText), statText.slice(0, 60));
  check("labels are off by default", (await labelled(p)).length === 0);
  check("the switch is there, on offer and unticked", await p.locator(TOGGLE).isEnabled() && !(await p.locator(TOGGLE).isChecked()));
  await flip(p);
  await p.waitForSelector(".su-top-decile-badge", { state: "attached", timeout: 5000 }).catch(() => {});
  check("ticking it labels exactly the qualifying papers", JSON.stringify(await labelled(p)) === JSON.stringify(EXPECTED), (await labelled(p)).join(" | "));
  // "Show more" appends plain rows to the table; do the same with a copy that carries none of our additions.
  await p.evaluate(() => {
    const row = document.createElement("tr");
    row.className = "gsc_a_tr";
    row.innerHTML = '<td class="gsc_a_t"><a class="gsc_a_at" href="/citations?view_op=view_citation&citation_for_view=FIXTURE:next">A paper from the next page</a><div class="gs_gray">F Author</div><div class="gs_gray">A Journal, 2012</div></td><td class="gsc_a_c"><a class="gsc_a_ac" href="#">50</a></td><td class="gsc_a_y"><span class="gsc_a_h">2012</span></td>';
    document.getElementById("gsc_a_b").appendChild(row);
  });
  await p.waitForFunction((n) => document.querySelectorAll(".su-top-decile-badge").length === n, EXPECTED.length + 1, { timeout: 20000, polling: 250 }).catch(() => {});
  check("a row added by Show more gets its label too", (await labelled(p)).includes("A paper from the next page"), (await labelled(p)).join(" | "));
  if (process.env.SHOTS) await p.screenshot({ path: path.join(process.env.SHOTS, "top10-light.png"), timeout: 5000 }).catch(() => console.log("info  no screenshot (screen locked?)"));
  await p.waitForTimeout(9000); // lookups are saved in batches, 8 seconds apart
  await p.close();

  p = await open("FIXTURE", "dark");
  await p.waitForSelector(".su-top-decile-badge", { state: "attached", timeout: 30000 }).catch(() => {});
  check("the choice is kept after a reload", (await labelled(p)).length === EXPECTED.length);
  check("a second visit does not ask OpenAlex again", authorSearches === 1, `${authorSearches} author searches`);
  if (process.env.SHOTS) await p.screenshot({ path: path.join(process.env.SHOTS, "top10-dark.png"), timeout: 5000 }).catch(() => console.log("info  no screenshot (screen locked?)"));
  await flip(p);
  await p.waitForTimeout(500);
  check("unticking it removes every label", (await labelled(p)).length === 0);
  await flip(p);
  await p.waitForTimeout(500);
  await p.close();

  p = await open("NOMATCH");
  await p.waitForSelector(`${TOGGLE}[disabled]`, { state: "attached", timeout: 30000 }).catch(() => {});
  check("with no matching author there are no labels and the switch says so", (await labelled(p)).length === 0 && await p.locator(TOGGLE).isDisabled()
    && /not available here/.test(await p.locator(TOGGLE).locator("..").innerText().catch(() => "") || await p.locator(TOGGLE).locator("..").textContent()));
} catch (e) {
  check("the run finished", false, e.message.split("\n")[0]);
}
await ctx.close();
console.log(failed ? `${failed} failed` : "all passed");
process.exit(failed ? 1 : 0);
