import { describe, it } from "node:test";
import assert from "node:assert/strict";

const { fetchExternalBody } = await import("../src/common/scholar-links.js");

const OA = "https://api.openalex.org/works?filter=doi:10.1/x";
function rig({ fetchImpl, workerReply = { ok: true, body: { from: "worker" } } }) {
  const log = { worker: 0, failures: [], limited: 0 };
  const deps = {
    fetchImpl,
    sendMessage: async () => { log.worker++; return workerReply; },
    noteFailure: (m) => log.failures.push(m),
    onOpenAlexRateLimited: () => { log.limited++; },
  };
  return { log, deps };
}

describe("fetchExternalBody", () => {
  it("does not ask the worker again after a direct 429 from OpenAlex", async () => {
    const { log, deps } = rig({ fetchImpl: async () => ({ ok: false, status: 429 }) });
    const out = await fetchExternalBody(OA, { preferBackground: false }, deps);
    assert.equal(out, null);
    assert.equal(log.worker, 0);
    assert.equal(log.limited, 1);
    assert.deepEqual(log.failures, ["HTTP 429"]);
  });
  it("does not ask the worker again after a direct 404, for text as well", async () => {
    const { log, deps } = rig({ fetchImpl: async () => ({ ok: false, status: 404 }) });
    assert.equal(await fetchExternalBody("https://example.org/a", { preferBackground: false, responseType: "text" }, deps), null);
    assert.equal(log.worker, 0);
  });
  it("tries the worker once after a 403 or 5xx, which may be about the page's origin", async () => {
    for (const status of [403, 500, 503]) {
      const { log, deps } = rig({ fetchImpl: async () => ({ ok: false, status }) });
      assert.deepEqual(await fetchExternalBody("https://www.ebi.ac.uk/x", { preferBackground: false }, deps), { from: "worker" });
      assert.equal(log.worker, 1);
    }
  });
  it("falls back to the worker when the direct fetch throws", async () => {
    const { log, deps } = rig({ fetchImpl: async () => { throw new TypeError("Failed to fetch"); } });
    const out = await fetchExternalBody("https://example.org/a", { preferBackground: false }, deps);
    assert.deepEqual(out, { from: "worker" });
    assert.equal(log.worker, 1);
    assert.deepEqual(log.failures, ["network"]);
  });
  it("returns the direct body on success without using the worker", async () => {
    const { log, deps } = rig({ fetchImpl: async () => ({ ok: true, status: 200, json: async () => ({ a: 1 }), text: async () => "hi" }) });
    assert.deepEqual(await fetchExternalBody("https://example.org/a", { preferBackground: false }, deps), { a: 1 });
    assert.equal(await fetchExternalBody("https://example.org/a", { preferBackground: false, responseType: "text" }, deps), "hi");
    assert.equal(log.worker, 0);
  });
  it("uses only the worker by default, and still marks an OpenAlex 429 it reports", async () => {
    let direct = 0;
    const { log, deps } = rig({ fetchImpl: async () => { direct++; return { ok: true }; }, workerReply: { ok: false, error: "HTTP 429" } });
    assert.equal(await fetchExternalBody(OA, {}, deps), null);
    assert.equal(direct, 0);
    assert.equal(log.worker, 1);
    assert.equal(log.limited, 1);
  });
});
