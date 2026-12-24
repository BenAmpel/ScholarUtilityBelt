import { describe, it, beforeEach } from "node:test";
import assert from "node:assert/strict";

const q = await import("../src/common/quality.js");
const s = await import("../src/common/storage.js");
const { badgeTooltip } = await import("../src/common/badge-prefs.js");
const { checkReferences, resultsToCsv } = await import("../src/common/biblio-check.js");

class El {
  constructor(tag) { this.tag = tag; this.children = []; this.className = ""; this.textContent = ""; this.attrs = {}; this.listeners = {}; this.hidden = false; this.focused = false; }
  setAttribute(k, v) { this.attrs[k] = v; }
  appendChild(c) { this.children.push(c); return c; }
  addEventListener(t, f) { (this.listeners[t] ||= []).push(f); }
  focus() { this.focused = true; }
  click() {
    const e = { defaultPrevented: false, stopped: false, preventDefault() { this.defaultPrevented = true; }, stopPropagation() { this.stopped = true; } };
    (this.listeners.click || []).forEach((f) => f(e));
    return e;
  }
  all() { return [this, ...this.children.flatMap((c) => c.all())]; }
}
const doc = { createElement: (t) => new El(t) };

const KEY = "management science";
const extra = () => ({ quartilesIndex: { [KEY]: "Q1", "journal of examples": "Q3" } });
// Management Science is on several bundled lists too, so "the other badges" is a real set.
const compile = (text = "") => q.compileQualityIndex({ qualityQuartiles: text, qualityUtd24List: "Management Science", qualityFt50List: "Management Science" }, extra());
const badges = (text, venue = "Management Science") => q.qualityBadgesForVenue(venue, compile(text));
const sjr = (list) => list.find((b) => b.kind === "quartile");

describe("a correction over the SJR list", () => {
  it("wins, keeps the list's value and stops crediting SCImago with the reader's", () => {
    const idx = compile(`${KEY},q2`);
    assert.equal(idx.quartilesIndex, undefined);
    assert.equal(idx.quartiles.get(KEY), "q2");
    assert.equal(idx.listQuartiles.get(KEY), "Q1");
    assert.equal(idx.quartileOverrides.get(KEY), "Q1");
    const b = sjr(q.qualityBadgesForVenue("Management Science", idx));
    assert.equal(b.text, "Q2");
    assert.equal(b.metadata.userCorrected, true);
    assert.equal(b.metadata.listQuartile, "Q1");
    assert.equal(b.metadata.system, "Your correction: Q2. SCImago Journal Rank lists Q1");
    assert.equal(badgeTooltip(b, { quartilesMeta: { year: 2024 } }), "Your correction: Q2. SCImago Journal Rank 2024 lists Q1");
    assert.equal(q.badgeLabel(b), "Q2 (your correction)");
  });

  it("leaves every other badge of the venue as it was, and adds no title", () => {
    const before = badges("");
    const after = badges(`${KEY},Q4`);
    assert.ok(before.length > 1);
    assert.deepEqual(after.filter((b) => b.kind !== "quartile"), before.filter((b) => b.kind !== "quartile"));
    assert.deepEqual([...compile(`${KEY},Q4`).quartiles.keys()], [...compile("").quartiles.keys()]);
  });

  it("an empty box, and a row equal to the list, are not corrections", () => {
    assert.deepEqual(badges(`${KEY},Q1`), badges(""));
    assert.equal(compile(`${KEY},q1`).quartileOverrides.size, 0);
    const b = sjr(badges(""));
    assert.equal("userCorrected" in b.metadata, false);
    assert.equal("listQuartile" in b.metadata, false);
    assert.equal(q.badgeLabel(b), "Q1");
  });

  it("a near match is corrected under the list's own name", () => {
    const venue = "Journal of Examples, JOE";
    const idx = compile("");
    const b = sjr(q.qualityBadgesForVenue(venue, idx));
    const fix = q.quartileCorrection(b, idx);
    assert.equal(fix.key, "journal of examples");
    assert.equal(sjr(badges(q.setQuartileRow("", fix.key, "Q1"), venue)).text, "Q1");
  });

  it("is offered only for an SJR badge whose journal is in the SJR list", () => {
    const idx = compile("Venue Of My Own,Q2");
    assert.equal(q.quartileCorrection(sjr(q.qualityBadgesForVenue("Venue Of My Own", idx)), idx), null);
    for (const b of badges("").filter((x) => x.kind !== "quartile")) assert.equal(q.quartileCorrection(b, compile("")), null, b.kind);
    const several = { ...sjr(badges("")), metadata: { venueMatched: KEY, nearMatchCount: 2 } };
    assert.equal(q.quartileCorrection(several, compile("")), null);
  });

  it("the wrong-journal report carries the list's rank, not the reader's", () => {
    const link = q.renderWrongMatchLink(doc, sjr(badges(`${KEY},Q4`)), {});
    const body = new URL(link.all().find((n) => n.attrs.href).attrs.href).searchParams.get("body");
    assert.match(body, /Q1/);
    assert.doesNotMatch(body, /Q4/);
  });
});

describe("editing the Quartiles box", () => {
  const box = "# mine\r\nOther Journal,Q2\r\n\r\nManagement Science,Q3\r\nA Journal|Management Science,Q4\r\nnot a row\r\n";

  it("replaces the one-name row in place and leaves every other line", () => {
    const own = "# mine\nOther Journal,Q2\n\nManagement Science,Q3\nnot a row\n";
    assert.equal(q.setQuartileRow(own, KEY, "Q2"), "# mine\nOther Journal,Q2\n\nManagement Science,Q2\nnot a row\n");
    assert.equal(q.setQuartileRow(q.setQuartileRow(own, KEY, "Q2"), KEY, "Q4"), own.replace("Science,Q3", "Science,Q4"));
  });

  it("adds a row without joining lines, and undo restores the text", () => {
    for (const text of ["", "a,Q1", "a,Q1\n", "# note\n\n"]) {
      const set = q.setQuartileRow(text, KEY, "Q2");
      assert.equal(sjr(badges(set)).text, "Q2", JSON.stringify(text));
      assert.equal(q.removeQuartileRow(set, KEY), text, JSON.stringify(text));
    }
  });

  it("keeps a synonym row's other names: a new row after it wins, undo strips only this name", () => {
    const set = q.setQuartileRow(box, KEY, "Q2");
    assert.match(set, /A Journal\|Management Science,Q4\r\n/);
    assert.equal(sjr(badges(set)).text, "Q2");
    const undone = q.removeQuartileRow(set, KEY);
    assert.equal(undone, "# mine\r\nOther Journal,Q2\r\n\r\nA Journal,Q4\r\nnot a row\r\n");
    assert.equal(sjr(badges(undone)).text, "Q1");
    assert.equal(compile(undone).quartiles.get("a journal"), "Q4");
  });
});

describe("Options saving over a change made meanwhile", () => {
  const base = "# mine\nOther Journal,Q2";
  const corrected = q.setQuartileRow(base, KEY, "Q3");

  it("an untouched box takes the stored text, an unchanged store takes the box", () => {
    assert.equal(q.mergeQuartileText(base, base, corrected).text, corrected);
    assert.equal(q.mergeQuartileText(base, "", base).text, "");
  });

  it("an edited box keeps a correction made meanwhile", () => {
    const out = q.mergeQuartileText(base, `${base}\nThird Journal,Q4`, corrected);
    assert.equal(out.text, `${base}\nThird Journal,Q4\n${KEY},Q3`);
    assert.deepEqual(out.replaced, []);
  });

  it("does not bring back a correction undone meanwhile, or a row deleted in the box", () => {
    const undone = q.mergeQuartileText(corrected, `${corrected}\nThird Journal,Q4`, base);
    assert.equal(undone.text, `${base}\nThird Journal,Q4`);
    const deleted = q.mergeQuartileText(base, "# mine", corrected);
    assert.equal(deleted.text, `# mine\n${KEY},Q3`);
  });

  it("says so when both changed the same journal; the box wins", () => {
    const out = q.mergeQuartileText(base, `${base}\n${KEY},Q4`, corrected);
    assert.equal(out.text, `${base}\n${KEY},Q4`);
    assert.deepEqual(out.replaced, [KEY]);
  });
});

describe("saving", () => {
  let store;
  const tick = () => new Promise((r) => setTimeout(r, 0));
  beforeEach(() => {
    store = {};
    globalThis.chrome = { storage: { local: {
      async get(defaults) { await tick(); const out = {}; if (typeof defaults === "string") return defaults in store ? { [defaults]: structuredClone(store[defaults]) } : out; for (const [k, v] of Object.entries(defaults)) out[k] = k in store ? structuredClone(store[k]) : v; return out; },
      async set(items) { await tick(); Object.assign(store, structuredClone(items)); },
    } } };
  });
  const add = (key, value) => s.updateSettings((c) => ({ qualityQuartiles: q.setQuartileRow(c.qualityQuartiles, key, value) }));

  it("concurrent corrections and another settings write all survive", async () => {
    await Promise.all([add("a", "Q1"), add("b", "Q2"), s.setSettings({ showQualityBadges: false }), add("c", "Q3")]);
    assert.equal(store.settings.qualityQuartiles, "a,Q1\nb,Q2\nc,Q3");
    assert.equal(store.settings.showQualityBadges, false);
  });

  // A content page tells a quartile-only change from the stored old and new values: nothing else may appear in them.
  it("changes only the key it was given in what is stored", async () => {
    await add("a", "Q1");
    assert.deepEqual(Object.keys(store.settings), ["qualityQuartiles"]);
    store.settings.theme = "dark";
    await add("b", "Q2");
    assert.deepEqual(store.settings, { qualityQuartiles: "a,Q1\nb,Q2", theme: "dark" });
  });

  it("writes nothing for no change, and throws when storage fails", async () => {
    await s.updateSettings(() => null);
    assert.equal("settings" in store, false);
    chrome.storage.local.set = async () => { throw new Error("full"); };
    await assert.rejects(add("a", "Q1"), /full/);
  });
});

describe("where the corrected rank goes", () => {
  it("is marked in the bibliography check and its CSV", () => {
    const report = checkReferences([{ n: 1, title: "A title", venue: "Management Science", type: "article" }], { qIndex: compile(`${KEY},Q2`) });
    assert.match(resultsToCsv(report), /Q2 \(your correction\)/);
    assert.doesNotMatch(resultsToCsv(checkReferences([{ n: 1, venue: "Management Science" }], { qIndex: compile("") })), /your correction/);
  });
});

describe("the control in the note", () => {
  const choicesFor = (text, onChoose) => {
    const idx = compile(text);
    const b = sjr(q.qualityBadgesForVenue("Management Science", idx));
    const differs = q.renderRankDiffers(doc, b, { onOpenOptions() {}, correction: { ...q.quartileCorrection(b, idx), meta: { year: 2024 }, onChoose } });
    const [, body] = differs.children;
    const fix = body.children.find((c) => c.className === "su-quartile-fix");
    return { body, fix, buttons: fix.all().filter((n) => n.tag === "button"), text: fix.all().map((n) => n.textContent) };
  };

  it("offers Q1 to Q4 with the current one pressed, and leaves Open Options last", () => {
    const { body, buttons, text } = choicesFor("", () => {});
    assert.deepEqual(buttons.map((b) => b.textContent), ["Q1", "Q2", "Q3", "Q4"]);
    assert.deepEqual(buttons.map((b) => b.attrs["aria-pressed"]), ["true", "false", "false", "false"]);
    assert.equal(buttons[1].attrs["aria-label"], `Q2 for ${KEY}`);
    assert.equal(body.children.at(-1).textContent, "Open Options");
    assert.ok(text.includes("If Q1 looks wrong, set your own quartile for this journal. It is saved in this browser only."));
  });

  it("saves a choice, ignores the current one, undoes with one click and holds clicks back", () => {
    const chosen = [];
    let { buttons } = choicesFor("", (v) => chosen.push(v));
    buttons[0].click();
    const e = buttons[1].click();
    assert.deepEqual(chosen, ["Q2"]);
    assert.ok(e.stopped && e.defaultPrevented);
    const after = choicesFor(`${KEY},Q2`, (v) => chosen.push(v));
    assert.ok(after.text.includes("Your correction: Q2. SJR 2024 lists Q1. Saved in this browser only."));
    after.buttons.find((b) => b.textContent === "Undo: use SJR's Q1").click();
    after.buttons[0].click(); // choosing the list's own value is the same as undo
    assert.deepEqual(chosen, ["Q2", null, null]);
  });

  it("says when it could not save", async () => {
    const { fix, buttons } = choicesFor("", async () => { throw new Error("gone"); });
    buttons[1].click();
    await new Promise((r) => setTimeout(r, 0));
    const error = fix.children.find((c) => c.className === "su-quartile-fix-error");
    assert.equal(error.hidden, false);
  });
});
