import { describe, it } from "node:test";
import assert from "node:assert/strict";

const { reviewProgress, reviewProgressLine, shouldResumeReview } = await import("../src/common/seen-markers.js");
const ws = await import("../src/content/review-workspace.js");

const vote = (reviewerId, status, at) => ({ reviewerId, status, createdAt: at, updatedAt: at });
const project = (decisions, extra = {}) => ({
  papers: { a: { title: "A" }, b: { title: "B" }, c: { title: "C" }, d: { title: "D" } },
  decisions,
  reviewers: [{ id: "you" }, { id: "r2" }],
  activeReviewerId: "you",
  ...extra
});

describe("reviewProgress", () => {
  it("counts screened, total, included and the last screened paper", () => {
    const p = project({
      a: { votes: [vote("you", "include", "2026-12-01T10:00:00Z")] },
      b: { votes: [vote("you", "exclude", "2026-12-03T10:00:00Z")] },
      c: { votes: [vote("you", "maybe", "2026-12-02T10:00:00Z")] }
    });
    assert.deepEqual(reviewProgress(p), { screened: 3, total: 4, included: 1, lastKey: "b" });
    assert.equal(reviewProgressLine(reviewProgress(p)), "Screened 3 of 4 · 1 included");
    assert.equal(shouldResumeReview(reviewProgress(p)), true);
  });
  it("counts a conflict as screened and honours an override", () => {
    const p = project({
      a: { votes: [vote("you", "include", "2026-12-01T10:00:00Z"), vote("r2", "exclude", "2026-12-01T11:00:00Z")] },
      b: { overrideStatus: "include", votes: [vote("you", "include", "2026-12-01T09:00:00Z"), vote("r2", "exclude", "2026-12-01T09:30:00Z")] }
    });
    assert.deepEqual(reviewProgress(p), { screened: 2, total: 4, included: 1, lastKey: "a" });
  });
  it("counts plain statuses from old versions but has no paper to resume at", () => {
    const p = project({ a: { status: "include" }, b: { status: "unscreened" } });
    const prog = reviewProgress(p);
    assert.deepEqual(prog, { screened: 1, total: 4, included: 1, lastKey: null });
    assert.equal(shouldResumeReview(prog), false);
  });
  it("does not resume when everything is screened", () => {
    const p = project({}, { papers: { a: {} } });
    p.decisions = { a: { votes: [vote("you", "exclude", "2026-12-01T10:00:00Z")] } };
    const prog = reviewProgress(p);
    assert.equal(prog.screened, prog.total);
    assert.equal(shouldResumeReview(prog), false);
  });
  it("ignores decisions for papers no longer in the project", () => {
    const p = project({ zzz: { votes: [vote("you", "include", "2026-12-09T10:00:00Z")] } });
    assert.deepEqual(reviewProgress(p), { screened: 0, total: 4, included: 0, lastKey: null });
  });
  it("in blind mode counts only the active reviewer's own votes", () => {
    const p = project({
      a: { votes: [vote("you", "exclude", "2026-12-01T10:00:00Z"), vote("r2", "include", "2026-12-05T10:00:00Z")] },
      b: { votes: [vote("r2", "include", "2026-12-06T10:00:00Z")] }
    }, { blindMode: true });
    assert.deepEqual(reviewProgress(p), { screened: 1, total: 4, included: 0, lastKey: "a" });
  });
  it("is safe on empty input", () => {
    assert.deepEqual(reviewProgress(null), { screened: 0, total: 0, included: 0, lastKey: null });
    assert.equal(reviewProgressLine(reviewProgress({})), "");
  });
  it("is re-exported by the review workspace for the toolbar", () => {
    assert.equal(ws.reviewProgress, reviewProgress);
    assert.equal(ws.reviewProgressLine, reviewProgressLine);
  });
});
