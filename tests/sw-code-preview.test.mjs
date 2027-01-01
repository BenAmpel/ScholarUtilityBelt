import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";
import * as SUUrlPolicy from "../src/common/url-policy.js";
import * as SUCodeRepo from "../src/common/code-repo.js";

const swSource = readFileSync(new URL("../src/sw.js", import.meta.url), "utf8");
const OWN = { id: "test", url: "chrome-extension://test/options.html" };
const URL_A = "https://github.com/a/b";
const DAY = 24 * 60 * 60 * 1000;

// Runs sw.js with a fake chrome, a real-enough storage.local and the given host answers.
function load(respond) {
  const handlers = [];
  const store = {};
  const asked = [];
  const clock = { now: 1_800_000_000_000 };
  const event = () => ({ addListener() {}, removeListener() {}, hasListener: () => false });
  const area = () => ({ get: async () => ({}), set: async () => {}, remove: async () => {}, setAccessLevel: async () => {}, onChanged: event() });
  const local = { ...area(), get: async (d) => structuredClone({ ...d, ...Object.fromEntries(Object.entries(store).filter(([k]) => k in d)) }), set: async (o) => { Object.assign(store, structuredClone(o)); } };
  const chrome = new Proxy({
    runtime: new Proxy({ onMessage: { addListener: (f) => handlers.push(f) }, getURL: (p) => `chrome-extension://test/${p}`, getManifest: () => ({ version: "1.0.0" }), id: "test" }, { get: (t, k) => (k in t ? t[k] : event()) }),
    storage: { local, sync: area(), session: area(), onChanged: event() },
  }, { get: (t, k) => (k in t ? t[k] : new Proxy({}, { get: () => event() })) });
  class FakeDate extends Date { static now() { return clock.now; } }
  const sandbox = {
    chrome, console: { log() {}, warn() {}, error() {} }, setTimeout, clearTimeout, URL, Date: FakeDate, Promise, JSON, AbortController, structuredClone,
    fetch: async (url, options) => {
      asked.push({ url, options });
      const { status = 200, body = {}, headers = {} } = respond(url);
      return { ok: status === 200, status, headers: { get: (n) => headers[n] ?? null }, json: async () => body };
    },
    ExtPay: () => ({ startBackground() {}, getUser: async () => ({ paid: false }), onPaid: event(), onTrialStarted: event() }),
    SUEntitlement: {}, SUUrlPolicy, SUCodeRepo,
  };
  sandbox.self = sandbox;
  sandbox.globalThis = sandbox;
  vm.runInNewContext(swSource, sandbox);
  const send = (msg, sender = OWN) => new Promise((resolve) => { for (const h of handlers) h(msg, sender, (v) => resolve(JSON.parse(JSON.stringify(v)))); });
  return { asked, clock, ask: (part = "facts", url = URL_A, sender) => send({ action: "codePreview", url, part }, sender) };
}
const good = (url) => (url.endsWith("/contents") ? { body: [{ name: "src", type: "dir" }] } : { body: { description: "Hi", stargazers_count: 2 } });

describe("service worker: repository preview", () => {
  it("asks once for the facts and once for the files, without cookies, then answers from the cache for a week", async () => {
    const t = load(good);
    assert.equal((await t.ask()).facts.description, "Hi");
    assert.deepEqual((await t.ask("files")).files.list, [{ name: "src", dir: true }]);
    assert.deepEqual(t.asked.map((a) => a.url), ["https://api.github.com/repos/a/b", "https://api.github.com/repos/a/b/contents"]);
    assert.ok(t.asked.every((a) => a.options.credentials === "omit" && a.options.referrerPolicy === "no-referrer"));
    t.clock.now += 6 * DAY;
    const again = await t.ask();
    assert.ok(again.files && !again.staleFrom);
    assert.equal(t.asked.length, 2);
    t.clock.now += 2 * DAY;
    await t.ask();
    assert.equal(t.asked.length, 3);
  });
  it("shares one request between two askers", async () => {
    const t = load(good);
    await Promise.all([t.ask(), t.ask()]);
    assert.equal(t.asked.length, 1);
  });
  it("stops asking while the limit is used up, and falls back on older facts", async () => {
    let limited = false;
    const t = load((url) => (limited ? { status: 403, headers: { "x-ratelimit-remaining": "0", "x-ratelimit-reset": String(1_800_000_000 + 8 * 86400 + 600) } } : good(url)));
    await t.ask();
    limited = true;
    t.clock.now += 8 * DAY;
    const old = await t.ask();
    assert.equal(old.facts.description, "Hi");
    assert.equal(old.staleFrom, 1_800_000_000_000);
    assert.equal((await t.ask("facts", "https://github.com/c/d")).status, "limited");
    assert.equal(t.asked.length, 2);
    limited = false;
    t.clock.now += 11 * 60 * 1000;
    assert.equal((await t.ask("facts", "https://github.com/c/d")).status, "ok");
  });
  it("skips the files when the facts used the last request", async () => {
    const t = load(() => ({ body: { description: "Hi" }, headers: { "x-ratelimit-remaining": "0", "x-ratelimit-reset": String(1_800_000_000 + 600) } }));
    assert.equal((await t.ask()).status, "ok");
    const files = await t.ask("files");
    assert.equal(files.files, null);
    assert.equal(t.asked.length, 1);
  });
  it("remembers a missing repository for a day, but not a server error", async () => {
    const gone = load(() => ({ status: 404 }));
    assert.equal((await gone.ask()).status, "missing");
    assert.equal((await gone.ask()).status, "missing");
    assert.equal(gone.asked.length, 1);
    const down = load(() => ({ status: 500 }));
    assert.equal((await down.ask()).status, "failed");
    await down.ask();
    assert.equal(down.asked.length, 2);
  });
  it("asks nothing for an address that is not a repository, or for another sender", async () => {
    const t = load(good);
    assert.equal((await t.ask("facts", "https://evil.example/a/b")).status, "none");
    assert.equal((await t.ask("facts", "https://bitbucket.org/a/b")).status, "none");
    assert.equal((await t.ask("facts", URL_A, { id: "other", url: "https://evil.example/" })).error, "not_allowed");
    assert.equal(t.asked.length, 0);
  });
});
