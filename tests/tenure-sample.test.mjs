import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const S = await import("../src/common/tenure-sample.js");
const T = await import("../src/common/tenure-packet.js");

const textOf = (packet) => packet.blocks.map((b) => [
  b.text, b.name, b.meta, b.note, ...(b.header || []), ...((b.rows || []).flat()),
  ...((b.type === "kpis" ? b.items : []).flatMap((k) => [k.label, k.value, k.detail])),
  ...((b.type === "charts" ? b.items : []).flatMap((c) => [c.title, c.source]))
].filter((x) => x != null).join(" ")).join("\n");
const NOW = new Date(2026, 11, 19);

describe("sample tenure packet", () => {
  const snap = S.sampleSnapshot(NOW);

  it("is plainly a sample and links to no real profile or venue", () => {
    const packet = T.buildTenurePacket(snap, NOW, { sample: true });
    assert.match(packet.blocks[0].meta, /^Sample with made-up data/);
    assert.match(textOf(packet), /made up to show the layout/);
    assert.doesNotMatch(textOf(packet), /page that was open|turned off in the extension's settings/);
    assert.equal(snap.profileUrl, "");
    for (const p of snap.papers) if (p.venue) assert.match(p.venue, /Example/);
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
    // "Since" figures are citations received in those years, as on Scholar (round-2 review caught a mismatch).
    const since = Number(snap.sidebar.headers[2].replace(/\D/g, ""));
    const recent = snap.histogram.years.reduce((a, y, i) => a + (Number(y) >= since ? Number(snap.histogram.counts[i]) : 0), 0);
    assert.equal(Number(snap.sidebar.rows[0][2]), recent);
    assert.ok(Number(snap.sidebar.rows[1][2]) <= h && Number(snap.sidebar.rows[2][2]) <= Number(snap.sidebar.rows[2][1]));
    // The chart runs to the current year, which is partial.
    assert.equal(Number(snap.histogram.years.at(-1)), NOW.getFullYear());
    // Authorship counted the way the profile page counts it: first author includes sole-authored work, and there
    // is no "other position" count.
    const a = snap.stats;
    assert.ok(a.firstAuthor >= a.soloAuthored && a.soloAuthored > 0 && a.lastAuthor > 0);
    assert.equal(a.middleAuthor, undefined);
    // The recent h-index sits below the all-time one, as on a typical profile.
    assert.ok(Number(snap.sidebar.rows[1][2]) < h);
  });

  it("builds a full packet with no missing values", () => {
    const packet = T.buildTenurePacket(snap, NOW, { sample: true });
    const text = textOf(packet);
    assert.match(text, /Avery Example/);
    assert.match(text, /Citation indices/);
    assert.match(text, /The most frequent co-author is K Osei/);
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
