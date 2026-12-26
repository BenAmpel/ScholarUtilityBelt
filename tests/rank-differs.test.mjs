import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const { rankDiffersText, renderRankDiffers, renderWrongMatchLink, sourceCheckLink, compileQualityIndex, qualityBadgesForVenue, BADGE_SOURCES, LIST_EDITIONS } = await import("../src/common/quality.js");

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
const badge = (kind, text = "X") => ({ kind, text, metadata: {} });
const note = (kind) => rankDiffersText(badge(kind)).join(" ");

describe("Rank looks different elsewhere: the text per list", () => {
  it("SJR: a yearly edition, best quartile across categories, and the SJR import", () => {
    const t = note("quartile");
    assert.match(t, /one edition of a yearly list/);
    assert.match(t, /newer or older edition can differ/);
    assert.match(t, /each subject category.*best of those quartiles/);
    assert.match(t, /Import SJR Export in Options/);
    assert.doesNotMatch(t, /JCR|own journal list/);
  });

  it("impact factor: no import of its own, and JCR badges do not change it", () => {
    const t = note("if");
    assert.match(t, /Options cannot load a newer copy of this list/);
    assert.match(t, /follows the bundled edition/);
    assert.match(t, /Your own journal list in Options can add your label beside it/);
    assert.match(t, /JCR CSVs adds separate JCR badges\. It does not change this one/);
    assert.doesNotMatch(t, /SJR|replace the text/);
  });

  it("JCR: the reader's imported file and the JCR import, nothing about a bundled edition", () => {
    const t = note("jcr");
    assert.match(t, /JCR file you imported/);
    assert.match(t, /Import JCR CSVs in Options/);
    assert.doesNotMatch(t, /bundled|ships with|SJR/);
  });

  it("lists with no import follow the bundled edition and point at the reader's own list", () => {
    for (const kind of ["abs", "era", "norwegian", "h5"]) {
      const t = note(kind);
      assert.match(t, /follows the bundled edition/, kind);
      assert.match(t, /Your own journal list in Options/, kind);
      assert.doesNotMatch(t, /Import|replace the text|JCR|SJR/, kind);
    }
  });

  it("a custom list is the reader's own label", () => {
    const t = note("custom");
    assert.match(t, /label from your own list/);
    assert.match(t, /under Your own journal list/);
    assert.doesNotMatch(t, /edition|bundled|JCR|SJR/);
  });

  it("a list with no recorded edition does not point at one", () => {
    for (const kind of ["utd24", "ccf", "norwegian"]) {
      assert.match(note(kind), /edition of the list behind this badge is not recorded/, kind);
      assert.doesNotMatch(note(kind), /named under Edition|yearly/, kind);
    }
  });

  it("every ranking list has a note with no link, no GitHub and no claim that a newer edition exists", () => {
    for (const { kind } of BADGE_SOURCES) {
      const t = note(kind);
      assert.ok(t, kind);
      assert.doesNotMatch(t, /github|http|there is a newer|is out of date|\u2014/i, kind);
    }
    assert.deepEqual(rankDiffersText(badge("preprint")), []);
    assert.equal(renderRankDiffers(doc, badge("preprint")), null);
  });

  it("names only Options controls that exist", () => {
    const html = readFileSync(new URL("../src/options/options.html", import.meta.url), "utf8");
    for (const { kind } of BADGE_SOURCES) {
      for (const [, box] of note(kind).matchAll(/replace the text in the (.+?) box/g)) assert.ok(html.includes(`<div class="label">${box}`), box);
    }
    for (const name of ["Quality Badges</h2>", "Import SJR Export", "Import JCR CSVs", "Your own journal list</h2>"]) assert.ok(html.includes(name), name);
  });
});

describe("Rank looks different elsewhere: the control", () => {
  const build = (opts) => {
    const wrap = renderRankDiffers(doc, badge("quartile", "Q3"), opts);
    const [toggle, panel] = wrap.children;
    return { wrap, toggle, panel };
  };

  it("is a button that shows and hides the note, with aria-expanded true to it", () => {
    let toggles = 0;
    const { toggle, panel } = build({ onToggle: () => toggles++ });
    assert.equal(toggle.tag, "button");
    assert.equal(toggle.attrs.type, "button");
    assert.equal(toggle.textContent, "Rank looks different elsewhere");
    assert.equal(toggle.attrs["aria-controls"], panel.id);
    assert.equal(toggle.attrs["aria-expanded"], "false");
    assert.equal(panel.hidden, true);
    const e = toggle.click();
    assert.equal(panel.hidden, false);
    assert.equal(toggle.attrs["aria-expanded"], "true");
    assert.ok(e.defaultPrevented && e.stopped && toggle.focused);
    toggle.click();
    assert.equal(panel.hidden, true);
    assert.equal(toggle.attrs["aria-expanded"], "false");
    assert.equal(toggles, 2);
  });

  it("holds no GitHub link; Open Options appears only with a way to open it", () => {
    let opened = 0;
    const { wrap } = build({ onOpenOptions: () => opened++ });
    assert.equal(wrap.all().filter((e) => /github/i.test(e.attrs.href || "") || /github/i.test(e.textContent)).length, 0);
    const open = wrap.all().find((e) => e.textContent === "Open Options");
    assert.equal(opened, 0);
    open.click();
    assert.equal(opened, 1);
    assert.equal(build().wrap.all().filter((e) => e.tag === "button").length, 1);
  });

  it("sits beside the wrong-journal link, which stays the only way to GitHub", () => {
    const report = renderWrongMatchLink(doc, badge("quartile", "Q3"));
    assert.equal(report.children[0].tag, "a");
    assert.match(report.children[0].attrs.href, /^https:\/\/github\.com\//);
    const js = readFileSync(new URL("../src/content/content.js", import.meta.url), "utf8");
    assert.match(js, /renderRankDiffers\?\.\(document, badge,/);
    assert.match(js, /action: "openOptionsPage"/);
  });
});

describe("Check at the source", () => {
  const PAGE = {
    quartile: "https://www.scimagojr.com/journalrank.php",
    abdc: "https://abdc.edu.au/abdc-journal-quality-list/",
    abs: "https://journalranking.org/",
    vhb: "https://www.vhbonline.org/en/services/vhb-rating-2024/rating-structure",
    fnege: "https://harzing.com/resources/journal-quality-list",
    ft50: "https://www.ft.com/content/3405a512-5cbb-11e1-8f1f-00144feabdc0",
    utd24: "https://jsom.utdallas.edu/the-utd-top-100-business-school-research-rankings/list-of-journals",
    norwegian: "https://kanalregister.hkdir.no/",
    kci: "https://www.data.go.kr/data/3049043/fileData.do",
  };
  const NONE = ["ccf", "era", "h5", "if", "jcr", "custom"];
  const CORE = "https://portal.core.edu.au/conf-ranks/";
  const search = (words) => `${CORE}?search=${words}&by=all&source=all`;
  const withVenue = (kind, metadata) => ({ kind, text: "X", metadata });

  it("gives each list its page, a search on CORE, and nothing where there is no page", () => {
    const m = { venueShown: "MIS Quarterly", venueMatched: "mis quarterly" };
    for (const { kind } of BADGE_SOURCES) {
      const link = sourceCheckLink(withVenue(kind, m));
      if (NONE.includes(kind)) assert.equal(link, null, kind);
      else if (kind === "core") assert.deepEqual([link.href, link.search], [search("mis%20quarterly"), true]);
      else {
        assert.deepEqual([link.href, link.search], [PAGE[kind], false], kind);
        assert.equal(link.href, LIST_EDITIONS[kind].sourceUrl);
        assert.match(link.text, /^Check at the source: open the .+ list page$/);
      }
    }
    assert.equal(BADGE_SOURCES.length, Object.keys(PAGE).length + NONE.length + 1, "every list kind is accounted for");
    assert.equal(sourceCheckLink(badge("preprint")), null);
    assert.equal(sourceCheckLink(undefined), null);
  });

  it("searches for the matched entry, else the venue shown, and says it is a search", () => {
    const near = sourceCheckLink(withVenue("core", { venueShown: "Shown Name", venueMatched: "matched name", nearMatch: "near entry" }));
    assert.equal(near.href, search("near%20entry"));
    assert.equal(near.text, "Check at the source: search CORE for this venue");
    assert.equal(sourceCheckLink(withVenue("core", { venueShown: "Shown Name", venueMatched: "matched name" })).href, search("matched%20name"));
    assert.equal(sourceCheckLink(withVenue("core", { venueShown: "Shown Name" })).href, search("shown%20name"));
  });

  it("encodes accents, ampersands and URL characters, and leaves out \"and\" and \"&\"", () => {
    const href = sourceCheckLink(withVenue("core", { venueShown: "Revue  Fran\u00e7aise & Android and C#?=1" })).href;
    assert.equal(href, search("revue%20fran%C3%A7aise%20android%20c%201"));
    assert.equal(new URL(href).searchParams.get("search"), "revue fran\u00e7aise android c 1");
    assert.deepEqual([...new URL(href).searchParams.keys()], ["search", "by", "source"]);
  });

  it("uses the plain page when there is no venue", () => {
    for (const metadata of [{}, { venueShown: "  " }, { venueShown: "&" }]) {
      const link = sourceCheckLink(withVenue("core", metadata));
      assert.deepEqual([link.href, link.search], [CORE, false]);
      assert.equal(link.text, "Check at the source: open the CORE list page");
    }
  });

  it("is a new-tab link in the note, after the sentences and before Open Options, and a click still opens it", () => {
    const wrap = renderRankDiffers(doc, badge("quartile", "Q3"), { onOpenOptions() {} });
    const [, panel] = wrap.children;
    const [a, options] = panel.children.slice(-2);
    assert.equal(a.tag, "a");
    assert.deepEqual(a.attrs, { href: PAGE.quartile, target: "_blank", rel: "noopener noreferrer" });
    assert.equal(a.textContent, "Check at the source: open the SCImago list page");
    assert.equal(options.textContent, "Open Options");
    const e = a.click();
    assert.ok(e.stopped && !e.defaultPrevented);
    assert.deepEqual(Object.keys(a.listeners), ["click"], "nothing happens on hover or focus");
    for (const kind of ["ccf", "custom"]) {
      assert.equal(renderRankDiffers(doc, badge(kind), { onOpenOptions() {} }).all().filter((el) => el.tag === "a").length, 0, kind);
    }
  });

  it("searches CORE for the matched entry's own title, from the bundled lists, as the page matches them", () => {
    const read = (f) => readFileSync(new URL(`../src/data/${f}`, import.meta.url), "utf8").trim();
    const index = compileQualityIndex({ qualityCoreRanks: `${read("core_portal_ranks.csv")}\n${read("core_icore2026.csv")}\n` });
    const href = (venue) => sourceCheckLink(qualityBadgesForVenue(venue, index).find((b) => b.kind === "core")).href;
    // Each address below was fetched from the portal and showed the conference.
    assert.equal(href("Hawaii International Conference on System Sciences"), search("hawaii%20international%20conference%20on%20system%20sciences"));
    // An alias rule, a match on a row's other name, and a near match.
    assert.equal(href("ICIS 2024 Proceedings"), search("international%20conference%20on%20information%20systems"));
    const kdd = search("acm%20international%20conference%20on%20knowledge%20discovery%20data%20mining");
    assert.equal(href("Proceedings of the 29th ACM SIGKDD Conference on Knowledge Discovery and Data Mining"), kdd);
    assert.equal(href("ACM International Conference on Knowledge Discovery and Data"), kdd);
    assert.equal(href("Conference on Neural Information Processing Systems"), search("advances%20in%20neural%20information%20processing%20systems%20was%20nips"));
  });
});
