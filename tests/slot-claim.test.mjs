import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { runWithSlotClaim } from "../src/common/storage.js";

function setup(run) {
  const state = { v: 111 };
  const args = {
    claim: async () => { state.v = 999; },
    restore: async () => { state.v = 111; },
    run,
  };
  return { state, args };
}

describe("runWithSlotClaim (graph monitor 24-hour slot)", () => {
  it("keeps the claim when the worker answers ok", async () => {
    const { state, args } = setup(async () => ({ ok: true }));
    await runWithSlotClaim(args);
    assert.equal(state.v, 999);
  });
  it("gives the slot back when the worker answers { ok: false }", async () => {
    const { state, args } = setup(async () => ({ ok: false, error: "x" }));
    await runWithSlotClaim(args);
    assert.equal(state.v, 111);
  });
  it("gives the slot back and rethrows when the send throws", async () => {
    const { state, args } = setup(async () => { throw new Error("Extension context invalidated"); });
    await assert.rejects(runWithSlotClaim(args), /invalidated/);
    assert.equal(state.v, 111);
  });
  it("gives the slot back when there is no response", async () => {
    const { state, args } = setup(async () => undefined);
    await runWithSlotClaim(args);
    assert.equal(state.v, 111);
  });
  it("claims before running", async () => {
    const order = [];
    await runWithSlotClaim({ claim: async () => order.push("claim"), restore: async () => order.push("restore"), run: async () => { order.push("run"); return { ok: true }; } });
    assert.deepEqual(order, ["claim", "run"]);
  });
});
