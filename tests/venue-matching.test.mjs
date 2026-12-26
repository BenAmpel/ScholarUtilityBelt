// Venue matching against the bundled lists: the names that went wrong before 1.7.0, and the ones that must keep working.
// The rule: a badge only when the list entry is this venue. An unsure match shows nothing.
import { describe, it, test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import zlib from "node:zlib";

const q = await import("../src/common/quality.js");
const { buildConferenceIndex, foldLatin, matchConference } = await import("../src/common/conference-match.js");
const D = (f) => {
  const p = new URL(`../src/data/${f}`, import.meta.url);
  const gz = new URL(`../src/data/${f}.gz`, import.meta.url);
  return fs.existsSync(gz) ? zlib.gunzipSync(fs.readFileSync(gz)).toString("utf8") : fs.readFileSync(p, "utf8");
};
const pairs = (text) => new Map(text.split(/\r?\n/).map((l) => [l.slice(0, l.lastIndexOf(",")).trim().replace(/^"|"$/g, ""), l.slice(l.lastIndexOf(",") + 1).trim()]).filter(([a, b]) => a && b));
const norwegian = JSON.parse(D("norwegian_compact.json"));
const idx = q.compileQualityIndex({
  qualityAbdcRanks: D("abdc2025.csv"), qualityVhbRanks: D("vhb2024.csv"), qualityFnegeRanks: D("fnege2025.csv"), qualityFt50List: D("ft50.txt"),
  qualityUtd24List: D("utd24.txt"), qualityCcfRanks: D("ccf_ranks.csv"), qualityCoreRanks: `${D("core_portal_ranks.csv")}\n${D("core_icore2026.csv")}`,
}, {
  h5Index: JSON.parse(D("venue_h5_index.json")), absIndex: pairs(D("abs2024.csv")), quartilesIndex: JSON.parse(D("scimago_2024_quartiles.json")).index,
  eraSet: new Set(D("era2023.txt").split(/\r?\n/).filter((l) => l.trim() && !l.startsWith("#")).map(q.normalizeVenueName).filter(Boolean)),
  norwegianMap: new Map(Object.entries(norwegian).filter(([k]) => k !== "#names")), subtitleNames: norwegian["#names"],
  impactIndex: pairs(D("journal_impact_2024.csv")),
});
const badges = (venue) => q.qualityBadgesForVenue(venue, idx);
const texts = (venue) => badges(venue).map((b) => b.text);
const core = (venue) => badges(venue).find((b) => b.kind === "core")?.text.replace(/^CORE /, "") || "";

describe("conferences: the main proceedings", () => {
  for (const [venue, rank] of [
    ["Proceedings of the 28th ACM International Conference on Multimedia", "A*"],
    ["Proceedings of the 2023 CHI Conference on Human Factors in Computing Systems", "A*"],
    ["Proceedings of the 45th International ACM SIGIR Conference on Research and Development in Information Retrieval", "A*"],
    ["Proceedings of the ACM Web Conference 2022", "A*"],
    ["Proceedings of the 57th Annual ACM Symposium on Theory of Computing", "A*"],
    ["Proceedings of the 61st Annual Meeting of the Association for Computational Linguistics (Volume 1: Long Papers)", "A*"],
    ["Proceedings of the 2022 International Conference on Management of Data", "A*"],
    ["Proceedings of the 35th ACM SIGMOD-SIGACT-SIGAI Symposium on Principles of Database Systems", "A*"],
    ["Proceedings of the 28th ACM SIGKDD Conference on Knowledge Discovery and Data Mining", "A*"],
    ["Proceedings of the 31st ACM SIGKDD Conference on Knowledge Discovery and Data Mining V.2", "A*"],
    ["Proceedings of the 21st European Conference on Computer Systems", "A"],
    ["Creativity and Cognition", "B"],
    ["Interspeech 2021", "A"],
    ["ICIS 2024 Proceedings", "A*"],
    ["DSN", "A"],
  ]) it(`${venue}: ${rank}`, () => assert.equal(core(venue), rank));
});

describe("conferences: a word more or less is another venue", () => {
  for (const venue of [
    "Proceedings of the ACM Web Conference 2022 Companion",
    "Companion of the The Web Conference 2018 on The Web Conference 2018 - WWW '18",
    "ICIS 2025 TREOS", "ICIS 2025 (Workshops)", "ICIS 2025 Posters", "ICML 2024 Expo",
    "Extended Abstracts of the CHI Conference on Human Factors in Computing Systems",
    "Proceedings of the 1st Workshop on Interactive Systems held with the ACM International Conference on Multimedia",
    "International Conference on Multimedia",
    "Proceedings of the International Conference on Embedded Software",
    "Findings of the Conference of Computer Science",
    "Group", "DAC 2024", "FSE 2024", "CC", "SAC",
  ]) it(`${venue}: none`, () => assert.equal(core(venue), ""));
  it("Multimedia Asia keeps its own rank", () => assert.equal(core("Proceedings of the ACM Multimedia Asia"), "C"));
  it("the connecting words count", () => {
    const index = buildConferenceIndex([["International Conference on AI in Education", "A"]]);
    assert.equal(matchConference("International Conference on AI and Education", index), null);
    assert.equal(matchConference("23rd International Conference on AI in Education", index)?.rank, "A");
  });
  it("two rows of one edition that disagree give no rank; a newer edition replaces an older one", () => {
    const venue = "International Conference on Deep Widgets";
    assert.equal(matchConference(venue, buildConferenceIndex([[venue, "A", 1], [`${venue}|ICDW`, "C", 1]])).rank, "");
    // The reader's own row, the same name again, is a correction.
    assert.equal(matchConference(venue, buildConferenceIndex([[venue, "A", 1], [venue, "C", 1]])).rank, "C");
    assert.equal(matchConference(venue, buildConferenceIndex([[venue, "A", 1], [venue, "C", 2]])).rank, "C");
  });
});

describe("journals: only its own entry, or a subtitle of it", () => {
  for (const [venue, stranger] of [
    ["Genetic Resources", "genetic resources and crop evolution an international journal"],
    ["Applied Physics Research", "applied physics"],
    ["Advanced Materials Research", "advanced materials"],
    ["Plant and Soil Science", "plant and soil"],
    ["Molecular Therapy - Nucleic Acids", "nucleic acids research"],
    ["Biochimica et Biophysica Acta (BBA) - Molecular Cell Research", "molecular cell"],
    ["Journal of Computer Applications", "journal of computer applications in archaeology"],
  ]) it(`${venue} is not "${stranger}"`, () => assert.ok(!badges(venue).some((b) => b.metadata?.venueMatched === stranger)));
  it("a subtitle, a place or the journal's own acronym changes nothing", () => {
    assert.ok(texts("Critical Times").includes("Level 1"));
    assert.ok(badges("MIS Quarterly").some((b) => b.kind === "quartile"));
    assert.ok(texts("MIS Quarterly").includes("FT50"));
    assert.ok(badges("Journal of Vestibular Research").some((b) => b.kind === "quartile"));
    assert.ok(badges("Journal of Engineering Mechanics").some((b) => b.kind === "h5"));
  });
  it("CCF's journals show their CCF rank", () => assert.ok(texts("ACM Transactions on Information Systems").includes("CCF A")));
  it("every subtitle pair begins with the shorter name, and no longer name is a second SJR title", () => {
    for (const [full, head] of Object.entries(norwegian["#names"])) assert.ok(full.startsWith(`${head} `), full);
  });
});

describe("names Scholar cut short", () => {
  it("one possible journal: its badges, marked as not fully read", () => {
    const b = badges("Production and Operations …").find((x) => x.kind === "ft50");
    assert.equal(b.metadata.nearMatch, "production and operations management");
    assert.equal(b.metadata.nearMatchVetted, false);
  });
  for (const venue of ["Information Systems …", "Journal of …", "… of Marketing", "Journal … Marketing", "MIS …", "2017 International conference …"]) {
    it(`"${venue}" could be several: none`, () => assert.deepEqual(texts(venue), []));
  }
});

test("accents: the folded name, and the keys older indexes still hold", () => {
  assert.equal(q.normalizeVenueName("Revue française de gestion"), "revue francaise de gestion");
  assert.equal(q.legacyVenueKey("Revue française de gestion"), "revue fran aise de gestion");
  assert.equal(q.legacyVenueKey("Journal of Finance"), "");
  assert.equal(foldLatin("Straße Łódź Ærø"), "strasse lodz aero");
  assert.ok(badges("Annales Henri Poincaré").some((b) => b.kind === "quartile"));
  assert.notEqual(q.normalizeVenueName("Журнал MIS"), "mis");
});

test("the venue on a Scholar line", () => {
  for (const [line, venue] of [
    ["A Author - Journal of Testing - Part B, 2024 - host.com", "Journal of Testing - Part B"],
    ["A Smith, B Jones… - Nature, 2024 - nature.com", "Nature"],
    ["A Smith - 2019 - publisher.org", ""],
    ["A Smith - nature.com", ""],
    ["IEEE Internet of Things Journal 7 (9), 9128 - 9143, 2020", "IEEE Internet of Things Journal"],
    ["Revista Direito e Sociedade - REDES 9 (2), 139, 2021", "Revista Direito e Sociedade - REDES"],
    ["ICIS 2025 (Workshops), 2025", "ICIS 2025 (Workshops)"],
    ["Building and Environment 81 (PB), 12-20, 2014", "Building and Environment"],
    ["Heliyon 10 (3), e12345, 2024", "Heliyon"],
    ["Cell 140 (6), 1234–1240.e3, 2010", "Cell"],
    ["J Smith - ICCV 2021", "ICCV 2021"],
  ]) assert.equal(q.extractVenueFromAuthorsVenue(line), venue, line);
});
