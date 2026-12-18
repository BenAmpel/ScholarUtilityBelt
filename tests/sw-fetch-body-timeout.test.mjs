import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";
import * as SUUrlPolicy from "../src/common/url-policy.js";

const swSource = readFileSync(new URL("../src/sw.js", import.meta.url), "utf8");
const OWN = { id: "test", url: "chrome-extension://test/options.html" };

// Runs sw.js with a fake chrome and fetch. Timers inside the worker are shortened to 20 ms so the real
// 8 s / 10 s limits can be exercised.
function load(fetchImpl) {
  const handlers = [];
  const event = () => ({ addListener() {}, removeListener() {}, hasListener: () => false });
  const area = () => ({ get: async () => ({}), set: async () => {}, remove: async () => {}, setAccessLevel: async () => {}, onChanged: event() });
  const chrome = new Proxy({
    runtime: new Proxy({ onMessage: { addListener: (f) => handlers.push(f) }, getURL: (p) => `chrome-extension://test/${p}`, getManifest: () => ({ version: "1.0.0" }), id: "test" }, { get: (t, k) => (k in t ? t[k] : event()) }),
    storage: { local: area(), sync: area(), session: area(), onChanged: event() },
  }, { get: (t, k) => (k in t ? t[k] : new Proxy({}, { get: () => event() })) });
  const sandbox = {
    chrome, fetch: fetchImpl, console: { log() {}, warn() {}, error() {} }, clearTimeout, URL, Date, Promise, JSON, AbortController,
    setTimeout: (f, ms) => setTimeout(f, Math.min(ms, 20)),
    ExtPay: () => ({ startBackground() {}, getUser: async () => ({ paid: false }), onPaid: event(), onTrialStarted: event() }),
    SUEntitlement: {}, SUUrlPolicy,
  };
  sandbox.self = sandbox;
  sandbox.globalThis = sandbox;
  vm.runInNewContext(swSource, sandbox);
  const send = (msg) => new Promise((resolve) => { for (const h of handlers) h(msg, OWN, resolve); });
  return { send, sandbox };
}

const plain = (v) => JSON.parse(JSON.stringify(v));
const never = () => new Promise(() => {});
const stalledBody = async () => ({ ok: true, status: 200, text: never, json: never });

describe("service worker: fetch deadline covers the response body", () => {
  it("fetchBodyWithTimeout rejects when the body never arrives", async () => {
    const { sandbox } = load(stalledBody);
    await assert.rejects(sandbox.fetchBodyWithTimeout("https://example.com/", {}, 20, "text"), /abort/i);
    await assert.rejects(sandbox.fetchBodyWithTimeout("https://example.com/", {}, 20, "json"), /abort/i);
  });
  it("fetchBib answers with an error instead of hanging", async () => {
    const { send } = load(stalledBody);
    const res = await send({ action: "fetchBib", url: "https://example.com/bib" });
    assert.equal(res.ok, false);
  });
  it("fetchSnippet answers with an error instead of hanging", async () => {
    const { send } = load(stalledBody);
    const res = await send({ action: "fetchSnippet", url: "https://example.com/page" });
    assert.equal(res.ok, false);
  });
  it("fetchExternal answers with an error instead of hanging", async () => {
    const { send } = load(stalledBody);
    for (const responseType of ["json", "text"]) {
      const res = await send({ action: "fetchExternal", url: "https://api.crossref.org/works/x", responseType });
      assert.equal(res.ok, false);
    }
  });
  it("still returns the body, and keeps the HTTP <status> error text", async () => {
    const ok = load(async () => ({ ok: true, status: 200, text: async () => "T", json: async () => ({ a: 1 }) }));
    assert.deepEqual(plain(await ok.send({ action: "fetchBib", url: "https://example.com/b" })), { ok: true, body: "T" });
    assert.deepEqual(plain(await ok.send({ action: "fetchSnippet", url: "https://example.com/b" })), { ok: true, html: "T" });
    assert.deepEqual(plain(await ok.send({ action: "fetchExternal", url: "https://api.crossref.org/w" })), { ok: true, body: { a: 1 } });
    const limited = load(async () => ({ ok: false, status: 429, text: never, json: never }));
    const res = await limited.send({ action: "fetchExternal", url: "https://api.crossref.org/w" });
    assert.equal(res.ok, false);
    assert.match(res.error, /429/);
  });
});
