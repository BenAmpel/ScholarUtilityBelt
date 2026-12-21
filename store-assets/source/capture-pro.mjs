// usage: node store-assets/source/capture-pro.mjs <out dir>   (run `node build.js` first)
// Captures the Pro pages for the store screenshots: the plans page with prices, the sample Profile report (made-up
// researcher, no real data) and the popup's Pro card in two states. The extension runs in headless Edge with every
// non-extension request aborted, so nothing reaches Google Scholar, ExtensionPay or Stripe.
import { chromium } from "playwright";
import { fileURLToPath } from "node:url";
import fs from "node:fs"; import os from "node:os"; import path from "node:path";

const EXT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
const EDGE = process.env.EDGE_PATH || "/Volumes/Extreme SSD/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge";
const OUT = process.argv[2];
if (!OUT) { console.error("usage: capture-pro.mjs <out dir>"); process.exit(2); }
fs.mkdirSync(OUT, { recursive: true });
const prof = fs.mkdtempSync(path.join(os.tmpdir(), "sub-pro-"));
const ctx = await chromium.launchPersistentContext(prof, { executablePath: EDGE, headless: false,
  args: [`--disable-extensions-except=${EXT}`, `--load-extension=${EXT}`, "--headless=new", "--no-first-run", "--lang=en-US"],
  viewport: { width: 1160, height: 760 }, deviceScaleFactor: 2, locale: "en-US", colorScheme: "light" });
await ctx.route("**/*", (r) => (/^(chrome-extension|data|blob):/.test(r.request().url()) ? r.continue() : r.abort()));
const sw = ctx.serviceWorkers()[0] || await ctx.waitForEvent("serviceworker", { timeout: 20000 });
const id = new URL(sw.url()).host;
for (const pg of ctx.pages()) if (!pg.url().startsWith("chrome-extension")) await pg.close().catch(() => {});
const url = (p) => `chrome-extension://${id}/${p}`;
const p = await ctx.newPage();

// Plans page, as a new user sees it.
await p.goto(url("src/library/pro.html")); await p.waitForTimeout(1500);
await p.screenshot({ path: path.join(OUT, "pro-plans.png") });

// The sample Profile report: built for a made-up researcher by the page itself.
await p.goto(url("src/library/tenure-packet.html?sample=1")); await p.waitForTimeout(2500);
// Past the sample banner and the settings, to the report itself.
await p.evaluate(() => { const r = document.querySelector(".doc-wrap"); (r || document.body).scrollIntoView(); window.scrollBy(0, -16); });
await p.waitForTimeout(600);
await p.screenshot({ path: path.join(OUT, "pro-sample-report.png") });

// The popup: an early install's "Yours free forever" card, then a new user's Pro card.
await p.setViewportSize({ width: 380, height: 700 });
await p.evaluate(async () => { await chrome.storage.local.set({ grandfathered: true }); });
await p.goto(url("src/popup/popup.html")); await p.waitForTimeout(1200);
await p.screenshot({ path: path.join(OUT, "popup-forever.png"), fullPage: true });
await p.evaluate(async () => { await chrome.storage.local.set({ grandfathered: false }); });
await p.goto(url("src/popup/popup.html")); await p.waitForTimeout(1200);
await p.screenshot({ path: path.join(OUT, "popup-free.png"), fullPage: true });

// A trial reminder (day 11 of 14), for checking the card; ExtPay's cache is faked in this throwaway profile only.
await p.evaluate(async () => {
  const day = 24 * 60 * 60 * 1000;
  await chrome.storage.local.set({ proNoticesSince: Date.now() - 30 * day });
  await chrome.storage.sync.set({ extensionpay_user: { paid: false, paidAt: null, trialStartedAt: new Date(Date.now() - 11 * day).toISOString() } });
});
await p.goto(url("src/popup/popup.html")); await p.waitForTimeout(1200);
await p.screenshot({ path: path.join(OUT, "popup-trial-ending.png"), fullPage: true });

// Checks, not store images: the toolbar label for that reminder, the expiry reminder, and a 1.5.0-era trial
// (started before the marker), which must see no Pro card at all.
const badge = async () => p.evaluate(async () => {
  await new Promise((r) => chrome.runtime.sendMessage({ action: "getEntitlementStatus" }, r));
  await new Promise((r) => setTimeout(r, 300));
  return chrome.action.getBadgeText({});
});
const fake = async (sinceDaysAgo, trialDaysAgo, noticeState = undefined) => p.evaluate(async ([a, b, st]) => {
  const day = 24 * 60 * 60 * 1000;
  await chrome.storage.local.set({ proNoticesSince: Date.now() - a * day, proNotices: st || {} });
  await chrome.storage.sync.set({ extensionpay_user: { paid: false, paidAt: null, trialStartedAt: new Date(Date.now() - b * day).toISOString() } });
}, [sinceDaysAgo, trialDaysAgo, noticeState]);
const checks = {};
checks.endingBadge = await badge();
await fake(30, 15);
checks.endedBadge = await badge();
await p.goto(url("src/popup/popup.html")); await p.waitForTimeout(1200);
checks.endedTitle = await p.locator("#proNotice .pro-title").textContent().catch(() => null);
await p.screenshot({ path: path.join(OUT, "popup-trial-ended.png"), fullPage: true });
await p.goto(url("src/popup/popup.html")); await p.waitForTimeout(1200);
checks.endedShownTwice = !(await p.locator("#proNotice").isHidden());
checks.badgeAfterSeen = await p.evaluate(() => chrome.action.getBadgeText({}));
await fake(1, 5);
await p.goto(url("src/popup/popup.html")); await p.waitForTimeout(1200);
checks.baselineCardHidden = await p.locator("#proCard").isHidden();
checks.baselineNoticeHidden = await p.locator("#proNotice").isHidden();
checks.baselineBadge = await badge();
fs.writeFileSync(path.join(OUT, "checks.json"), JSON.stringify(checks, null, 1));
console.log(JSON.stringify(checks));

await ctx.close();
fs.rmSync(prof, { recursive: true, force: true });
console.log("ok", id);
