import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";
import * as SUUrlPolicy from "../src/common/url-policy.js";

const swSource = readFileSync(new URL("../src/sw.js", import.meta.url), "utf8");
const KEY = "authorGraphAlerts";
const OLD = "2026-01-01T00:00:00.000Z";

// Runs sw.js with a fake chrome and a fake fetch, then sends it a graphMonitorCheck message.
async function runCheck(local, fetchImpl) {
  const handlers = [];
  const event = () => ({ addListener() {}, removeListener() {}, hasListener: () => false });
  const area = (store) => ({
    get: async (q) => {
      if (q == null) return { ...store };
      if (typeof q === "string") return q in store ? { [q]: store[q] } : {};
      return Object.fromEntries(Object.entries(q).map(([k, d]) => [k, k in store ? structuredClone(store[k]) : d]));
    },
    set: async (o) => { Object.assign(store, structuredClone(o)); },
    remove: async () => {},
    setAccessLevel: async () => {},
    onChanged: event(),
  });
  const chrome = new Proxy({
    runtime: new Proxy({ onMessage: { addListener: (f) => handlers.push(f) }, getURL: (p) => `chrome-extension://test/${p}`, getManifest: () => ({ version: "1.0.0" }), id: "test" }, { get: (t, k) => (k in t ? t[k] : event()) }),
    storage: { local: area(local), sync: area({}), session: area({}), onChanged: event() },
  }, { get: (t, k) => (k in t ? t[k] : new Proxy({}, { get: () => event() })) });
  const sandbox = {
    chrome, fetch: fetchImpl, console: { log() {}, warn() {}, error() {} }, setTimeout, clearTimeout, URL, Date, Promise, JSON, AbortController,
    ExtPay: () => ({ startBackground() {}, getUser: async () => ({ paid: false }), onPaid: event(), onTrialStarted: event() }),
    SUEntitlement: {}, SUUrlPolicy,
  };
  sandbox.self = sandbox;
  sandbox.globalThis = sandbox;
  vm.runInNewContext(swSource, sandbox);
  const res = await new Promise((resolve) => {
    for (const h of handlers) h({ action: "graphMonitorCheck", authorId: "A1" }, {}, resolve);
  });
  assert.equal(res.ok, true, res.error);
  return local[KEY].A1;
}

const json = (body) => ({ ok: true, status: 200, json: async () => body });
const fail = () => ({ ok: false, status: 503, json: async () => ({}) });
const state = () => ({ [KEY]: { A1: { enabled: true, seedIds: ["W1", "W2"], lastCheck: OLD, alerts: [], unreadCount: 0 } } });
const newWork = (n) => ({ id: `https://openalex.org/W${n}`, display_name: `Work ${n}`, publication_date: "2026-06-01", publication_year: 2026 });

describe("graph monitor: partial failures do not move lastCheck", () => {
  it("keeps lastCheck when one seed lookup fails, and still records alerts from the other", async () => {
    const f = async (url) => {
      url = String(url);
      if (url.includes("/works/W1")) return json({ related_works: ["https://openalex.org/W10"] });
      if (url.includes("/works/W2")) return fail();
      return json({ results: [newWork(10)] });
    };
    const entry = await runCheck(state(), f);
    assert.equal(entry.lastCheck, OLD);
    assert.deepEqual(entry.alerts.map((a) => a.id), ["W10"]);
  });

  it("keeps lastCheck when one related-works batch fails, and keeps the alerts from the other", async () => {
    // 4 seeds x 8 related works = 32 candidates = two batches of at most 25.
    const local = { [KEY]: { A1: { enabled: true, seedIds: ["W1", "W2", "W3", "W4"], lastCheck: OLD, alerts: [], unreadCount: 0 } } };
    const relatedFor = (n) => Array.from({ length: 8 }, (_, i) => `https://openalex.org/W${n * 100 + i}`);
    let batch = 0;
    const f = async (url) => {
      url = String(url);
      const seed = url.match(/\/works\/W(\d)(?:\?|$)/);
      if (seed) return json({ related_works: relatedFor(Number(seed[1])) });
      batch += 1;
      return batch === 1 ? json({ results: [newWork(100)] }) : fail();
    };
    const entry = await runCheck(local, f);
    assert.equal(batch, 2);
    assert.equal(entry.lastCheck, OLD);
    assert.deepEqual(entry.alerts.map((a) => a.id), ["W100"]);
  });

  it("a seed that no longer exists (404) does not hold lastCheck back", async () => {
    const f = async (url) => {
      url = String(url);
      if (url.includes("/works/W1")) return json({ related_works: ["https://openalex.org/W10"] });
      if (url.includes("/works/W2")) return { ok: false, status: 404, json: async () => ({}), text: async () => "" };
      return json({ results: [newWork(10)] });
    };
    const entry = await runCheck(state(), f);
    assert.notEqual(entry.lastCheck, OLD);
    assert.deepEqual(entry.alerts.map((a) => a.id), ["W10"]);
  });
  it("advances lastCheck when everything succeeds", async () => {
    const f = async (url) => (String(url).includes("/works/W") && !String(url).includes("filter")
      ? json({ related_works: ["https://openalex.org/W10"] })
      : json({ results: [newWork(10)] }));
    const entry = await runCheck(state(), f);
    assert.notEqual(entry.lastCheck, OLD);
    assert.deepEqual(entry.alerts.map((a) => a.id), ["W10"]);
  });

  it("does not add the same alert twice when the window is re-checked", async () => {
    const f = async (url) => (String(url).includes("filter")
      ? json({ results: [newWork(10)] })
      : String(url).includes("/works/W2") ? fail() : json({ related_works: ["https://openalex.org/W10"] }));
    const local = state();
    await runCheck(local, f);
    const entry = await runCheck(local, f);
    assert.equal(entry.lastCheck, OLD);
    assert.deepEqual(entry.alerts.map((a) => a.id), ["W10"]);
    assert.equal(entry.unreadCount, 1);
  });
});
