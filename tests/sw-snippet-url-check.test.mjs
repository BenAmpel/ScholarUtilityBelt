import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";
import * as SUUrlPolicy from "../src/common/url-policy.js";

const swSource = readFileSync(new URL("../src/sw.js", import.meta.url), "utf8");
const OWN = { id: "test", url: "chrome-extension://test/options.html" };

function load(fetchImpl) {
  const handlers = [];
  const event = () => ({ addListener() {}, removeListener() {}, hasListener: () => false });
  const area = () => ({ get: async () => ({}), set: async () => {}, remove: async () => {}, setAccessLevel: async () => {}, onChanged: event() });
  const chrome = new Proxy({
    runtime: new Proxy({ onMessage: { addListener: (f) => handlers.push(f) }, getURL: (p) => `chrome-extension://test/${p}`, getManifest: () => ({ version: "1.0.0" }), id: "test" }, { get: (t, k) => (k in t ? t[k] : event()) }),
    storage: { local: area(), sync: area(), session: area(), onChanged: event() },
  }, { get: (t, k) => (k in t ? t[k] : new Proxy({}, { get: () => event() })) });
  const sandbox = {
    chrome, fetch: fetchImpl, console: { log() {}, warn() {}, error() {} }, setTimeout, clearTimeout, URL, Date, Promise, JSON, AbortController,
    ExtPay: () => ({ startBackground() {}, getUser: async () => ({ paid: false }), onPaid: event(), onTrialStarted: event() }),
    SUEntitlement: {}, SUUrlPolicy,
  };
  sandbox.self = sandbox;
  sandbox.globalThis = sandbox;
  vm.runInNewContext(swSource, sandbox);
  return (msg) => new Promise((resolve) => { for (const h of handlers) h(msg, OWN, resolve); });
}

describe("service worker: fetchSnippet checks the URL scheme", () => {
  it("refuses non-http(s) URLs without fetching", async () => {
    const calls = [];
    const send = load(async (url, opts) => { calls.push([url, opts]); return { ok: true, status: 200, text: async () => "x" }; });
    for (const url of ["file:///etc/passwd", "chrome://settings", "data:text/html,hi", "javascript:alert(1)", "ftp://example.com/x", "not a url"]) {
      const res = await send({ action: "fetchSnippet", url });
      assert.equal(res.ok, false, url);
      assert.equal(res.error, "unsupported_url", url);
    }
    assert.equal(calls.length, 0);
  });
  it("still fetches http(s), with credentials only for Scholar", async () => {
    const calls = [];
    const send = load(async (url, opts) => { calls.push([String(url), opts.credentials]); return { ok: true, status: 200, text: async () => "<p>hi</p>" }; });
    const a = await send({ action: "fetchSnippet", url: "https://scholar.google.com/scholar?q=x" });
    const b = await send({ action: "fetchSnippet", url: "http://example.com/paper" });
    assert.equal(a.ok, true);
    assert.equal(b.ok, true);
    assert.deepEqual(calls, [["https://scholar.google.com/scholar?q=x", "include"], ["http://example.com/paper", "omit"]]);
  });
});
