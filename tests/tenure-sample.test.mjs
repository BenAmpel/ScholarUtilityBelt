import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const S = await import("../src/common/tenure-sample.js");
const T = await import("../src/common/tenure-packet.js");

const textOf = (packet) => packet.blocks.map((b) => [b.text, ...(b.header || []), ...((b.rows || []).flat())].filter((x) => x != null).join(" ")).join("\n");

describe("sample tenure packet", () => {
  const snap = S.sampleSnapshot();

  it("is plainly fictional and links to no real profile", () => {
    assert.match(snap.authorName, /fictional/);
    assert.equal(snap.profileUrl, "");
  });

  it("agrees with itself: sidebar, totals, h-index and authorship come from the paper list", () => {
    const cites = snap.papers.map((p) => p.citations).sort((a, b) => b - a);
    const total = cites.reduce((a, b) => a + b, 0);
    let h = 0; while (h < cites.length && cites[h] >= h + 1) h++;
    assert.equal(snap.stats.totalCitations, total);
    assert.equal(snap.stats.hIndex, h);
    assert.equal(Number(snap.sidebar.rows[0][1]), total);
    assert.equal(Number(snap.sidebar.rows[1][1]), h);
    const histTotal = snap.histogram.counts.map(Number).reduce((a, b) => a + b, 0);
    assert.equal(histTotal, total);
    const a = snap.stats;
    assert.equal(a.soloAuthored + a.firstAuthor + a.middleAuthor + a.lastAuthor, snap.papers.length);
  });

  it("builds a full packet with no missing values", () => {
    const packet = T.buildTenurePacket(snap, new Date(2026, 11, 19));
    const text = textOf(packet);
    assert.match(text, /Avery Example \(fictional researcher\)/);
    assert.match(text, /Citation indices/);
    assert.doesNotMatch(text, /undefined|NaN|null|Author name not found/);
    assert.ok(T.packetToHtml(packet).length > 2000);
  });

  it("the page shows the sample before any Pro check and offers no download", () => {
    const js = readFileSync(new URL("../src/library/tenure-packet.js", import.meta.url), "utf8");
    const init = js.slice(js.indexOf("async function init()"));
    assert.ok(init.indexOf('get("sample") === "1"') < init.indexOf("getEntitlementStatus"), "sample must not wait on the Pro check");
    const sample = js.slice(js.indexOf("function showSample()"), js.indexOf("async function init()"));
    assert.doesNotMatch(sample, /downloadDocx|buildDocx|printPdf/);
  });
});
