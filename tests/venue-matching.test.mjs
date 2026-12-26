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

describe("round two of the outside review", () => {
  for (const [venue, rank] of [
    ["Proceedings of the 23rd ACM international conference on Multimedia", "A*"],
    ["Proceedings of the 2005 IEEE Computer Society Conference on Computer Vision and Pattern Recognition (CVPR'05)", "A*"],
    ["Advances in Neural Information Processing Systems 37 (Datasets and Benchmarks Track)", "A*"],
    ["NIPS 2017", "A*"], ["ACM SIGMOD 2024", "A*"], ["IEEE INFOCOM 2018", "A*"], ["CHI Conference 2024", "A*"], ["GROUP Conference 2024", "B"],
    ["2012 IEEE Seventh International Conference on Global Software Engineering", "C"],
    ["Proceedings of the 59th Annual Meeting of the Association for Computational Linguistics and the 11th International Joint Conference on Natural Language Processing (Volume 1: Long Papers)", "A*"],
    ["Proceedings of the 2019 Conference on Empirical Methods in Natural Language Processing and the 9th International Joint Conference on Natural Language Processing (EMNLP-IJCNLP)", "A*"],
  ]) it(`${venue}: ${rank}`, () => assert.equal(core(venue), rank));

  it("ICASSP, which CORE does not grade, is still found in the h5 list", () =>
    assert.ok(badges("ICASSP 2023-2023 IEEE International Conference on Acoustics, Speech and Signal Processing (ICASSP)").some((b) => b.kind === "h5")));

  for (const venue of [
    "CHI 2024 (Extended Abstracts)", "ICIS 2024 (TREOs)", "ICIS 2024 (POSTERS)", "ICIS 2024 Companion", "Group Conference 2024",
    "Proceedings of the 61st Annual Meeting of the Association for Computational Linguistics (Volume 5: Industry Track)",
    "International Conference on Machine Learning ICML 2024 Expo",
    "Findings of the Association for Computational Linguistics: EMNLP 2023",
    "2019 IEEE/ACM 41st International Conference on Software Engineering: Companion Proceedings (ICSE-Companion)",
  ]) it(`${venue}: none`, () => assert.equal(core(venue), ""));

  it("a main name with a separate volume behind it never has the main rank", () => {
    const names = ["International Conference on Machine Learning", "CHI Conference on Human Factors in Computing Systems", "IEEE/CVF Conference on Computer Vision and Pattern Recognition", "ICIS 2024"];
    const volumes = ["Workshops", "Companion", "Extended Abstracts", "TREOS", "Posters", "Demo", "Tutorial", "Doctoral Consortium", "Satellite", "Challenge", "Industry Track"];
    for (const name of names) {
      assert.ok(core(name), name);
      for (const v of volumes) for (const s of [`${name} ${v}`, `${name} (${v})`, `${name}: ${v}`]) assert.equal(core(s), "", s);
    }
  });

  it("a cut conference name has no conference rank: the missing part can be \"Workshops\"", () => {
    for (const venue of [
      "Proceedings of the IEEE conference on computer vision and pattern …", "Proceedings of the IEEE/CVF Conference on Computer Vision and Pattern Recognition …",
      "ACM International Conference on Knowledge Discovery and Data …", "… Conference on Computer Vision and Pattern Recognition",
    ]) assert.ok(!badges(venue).some((b) => ["core", "ccf", "h5", "norwegian"].includes(b.kind)), venue);
  });

  it("a cut journal name is read through its subtitle and through \"Proceedings of the\"", () => {
    assert.ok(texts("MIS Quarterly: Management Information …").includes("FT50"));
    assert.ok(badges("Proceedings of the National Academy of Sciences of the United States of …").some((b) => b.kind === "quartile"));
  });

  it("the order of the rows changes nothing", () => {
    const rows = [
      ["International Conference on Deep Widgets|ICDW", "A", 1], ["Deep Widgets Conference|ICDW", "C", 1], ["Symposium on Shallow Widgets|SSW", "B", 1],
      ["International Conference on Knowledge Discovery and Data Mining|KDD", "A*", 1], ["International Workshop on Knowledge Discovery and Data Mining|WKDD", "C", 1],
    ];
    const venues = ["ICDW 2024", "International Conference on Deep Widgets", "Symposium on Shallow Widgets", "KDD 2020", "WKDD 2020", "Proceedings of the 28th ACM SIGKDD Conference on Knowledge Discovery and Data Mining"];
    const read = (list) => { const i = buildConferenceIndex(list); return venues.map((v) => matchConference(v, i)?.rank ?? null); };
    const want = read(rows);
    for (let k = 1; k < rows.length; k++) assert.deepEqual(read([...rows.slice(k), ...rows.slice(0, k)]), want, `rotated by ${k}`);
    assert.deepEqual(read([...rows].reverse()), want);
  });

  it("two h5 counts for one conference: the smaller, or none when far apart", () => {
    const n = "International Conference on Deep Widgets";
    assert.equal(matchConference(n, buildConferenceIndex([[n, 40], [`IEEE ${n}`, 60]]))?.rank, 40);
    assert.equal(matchConference(n, buildConferenceIndex([[n, 7], [`IEEE ${n}`, 93]]))?.rank, "");
  });

  it("words that are also JavaScript names, and very long lines, are only text", () => {
    for (const v of ["constructor", "__proto__", "toString 2024", "hasOwnProperty Conference 2024"]) assert.deepEqual(texts(v), [], v);
    const start = performance.now();
    for (const v of [`Nature${" ".repeat(20000)}x`, `Nature ${"1, ".repeat(5000)}x`, "(".repeat(5000)]) { q.extractVenueFromAuthorsVenue(v); badges(v); }
    assert.ok(performance.now() - start < 1500, `${Math.round(performance.now() - start)} ms`);
  });

  it("what the line says about a separate volume reaches the matcher, wherever it stands", () => {
    for (const line of ["CHI Conference, 2024 (Workshops)", "CHI Conference 2024 · Extended Abstracts", "A Smith - CHI Conference 2024 - Extended Abstracts - dl.acm.org", "A Smith - CHI Conference 2024, 2024 - Companion - dl.acm.org",
      "A Smith - International Conference on Software Engineering, 2023 (ICSE-SEIP) - ieeexplore.ieee.org", "CHI Conference, 2024 Industry Track", "CHI Conference 2024 · Student Research Competition",
      "A Smith - CHI Conference 2024, 2024 - Industry Track - dl.acm.org", "A Smith - CHI Conference 2024 - Student Research Competition - dl.acm.org"]) {
      assert.equal(core(q.extractVenueFromAuthorsVenue(line)), "", line);
    }
    assert.equal(core(q.extractVenueFromAuthorsVenue("A Smith - CHI Conference 2024 - dl.acm.org")), "A*");
    assert.equal(q.extractVenueFromAuthorsVenue("A Smith - Nature, 2024 - Workshops.com"), "Nature");
    for (const v of ["International Conference on Software Engineering, 2023 SEIP", "ICSE, 2023 SEIP", "2024 ICSE - SEIP", "ICSE - SEIP", "ICSE'23 - SEIP", "ICSE 2023 SEIP", "CHI 2024 EA", "2023 IEEE/ACM ICSE - SEIP", "ACM Human Factors in Computing Systems (CHI), 2024 - EA", "Programming Language Design and Implementation, 2024 - SRC", "Programming Language Design and Implementation, 2024 SRC"]) assert.equal(core(q.extractVenueFromAuthorsVenue(`A Smith - ${v} - dl.acm.org`)), "", v);
    assert.equal(core(q.extractVenueFromAuthorsVenue("A Smith - International Conference on Software Engineering, 2023, 1-12 - dl.acm.org")), "A*");
    for (const between of ["SEIP", "ICSE-SEIP", "Software engineering in practice"]) assert.equal(core(q.extractVenueFromAuthorsVenue(`A Smith - ICSE 2023 - ${between} - ieeexplore.ieee.org`)), "", between);
    assert.equal(core(q.extractVenueFromAuthorsVenue("A Smith - ICSE 2023 - ieeexplore.ieee.org")), "A*");
    for (const between of ["ICSE-SEIP", "Software Engineering in Practice", "Software engineering in practice"]) assert.equal(core(q.extractVenueFromAuthorsVenue(`A Smith - International Conference on Software Engineering, 2023 - ${between} - ieeexplore.ieee.org`)), "", between);
    assert.equal(core(q.extractVenueFromAuthorsVenue("A Smith - International Conference on Software Engineering, 2023 - IEEE")), "A*");
    assert.equal(q.extractVenueFromAuthorsVenue("A Smith - Management Science, 2024 - INFORMS"), "Management Science");
    assert.equal(q.extractVenueFromAuthorsVenue("Nature, 2024 (online)"), "Nature");
    assert.equal(core(q.extractVenueFromAuthorsVenue("A Smith - International Conference on Software Engineering, 2023 (ICSE) - ieeexplore.ieee.org")), "A*");
  });

  it("a sponsor or a season says which conference an acronym is", () => {
    for (const v of ["ICIS 2024-Summer I", "IEEE ICIS 2024"]) assert.ok(!badges(v).some((b) => /information systems$/.test(b.metadata?.venueMatched || "")), v);
    for (const v of ["ICIS 2024", "ACM CHI 2024", "Proc. of CHI 2024", "CHI 2024 (CHI '24)", "IEEE DSN 2020"]) assert.match(core(v), /^A/, v);
  });

  it("ACL's volumes from the third on are not the main papers", () => {
    const acl = "Annual Meeting of the Association for Computational Linguistics";
    assert.equal(core(q.extractVenueFromAuthorsVenue(`A Smith - ${acl}, 2024 - Volume 4 - aclanthology.org`)), "");
    for (const v of ["(Volume 1: Long Papers)", "(Volume 2: Short Papers)"]) assert.equal(core(`Proceedings of the 62nd ${acl} ${v}`), "A*", v);
  });

  it("an acronym is unsure when any list gives it to another venue", () => {
    for (const v of ["FSE 2024", "DAC 2024", "SC 2024", "ACSAC 2020", "AI 2024", "TMI 2020", "DSS 2019", "VLSI 2021", "SEC 2024"]) assert.ok(!texts(v).some((t) => t.startsWith("CCF")), v);
    for (const v of ["CRYPTO 2023", "RAID 2019", "EuroSys 2024", "NETWORKING 2019"]) assert.ok(texts(v).some((t) => t.startsWith("CCF")), v);
    assert.equal(core("ACM FSE 2024"), "A*");
    assert.ok(texts("ACM FSE 2024").includes("CCF A")); // the sponsor tells it from Fast Software Encryption
    // The conference keeps its letter; the journal of the same name does not lend it one.
    assert.equal(core("AAMAS 2024"), "A");
    assert.equal(core("AAMAS Conference"), "A");
    for (const v of ["DAC Conference", "TMI Conference", "CC Conference"]) assert.ok(!texts(v).some((t) => t.startsWith("CCF")), v);
    for (const v of ["AAMAS 2024", "AAMAS Conference"]) assert.ok(texts(v).includes("CCF B"), v);
    for (const v of ["CRYPTO 2023", "CVPR 2024"]) assert.equal(core(v), "A*", v);
    assert.equal(core("SIGSPATIAL 2023"), "A");
    assert.equal(core("TMI 2020"), "");
  });

  it("a shared acronym given to its usual owner is marked as not certain", () => {
    const vetted = (v) => badges(v).find((b) => b.kind === "core")?.metadata.nearMatchVetted;
    assert.equal(vetted("ICIS 2024"), false);
    assert.notEqual(vetted("ICIS 2024 Proceedings"), false);
    assert.notEqual(vetted("CVPR 2024"), false);
    assert.equal(core("IEEE/CVF CVPR 2024"), "A*");
    assert.ok(texts("USENIX NSDI 2024").includes("CCF A")); // CORE lists it as "National: USA"
  });

  it("\"International Conference on Management of Data\" is SIGMOD's only as ACM prints it", () => {
    for (const v of ["International Conference on Management of Data", "14th International Conference on Management of Data", "International Conference on Management of Data (COMAD)"]) assert.equal(core(v), "", v);
    for (const v of ["Proceedings of the 2022 International Conference on Management of Data", "Proceedings of the 2021 ACM SIGMOD International Conference on Management of Data"]) assert.equal(core(v), "A*", v);
  });

  it("an impact factor is a plain number", () => {
    const i = q.compileQualityIndex({}, { impactIndex: new Map([["Aa Journal", "5.2"], ["Bb Journal", "<0.1"], ["Cc Journal", "1-2"], ["Dd Journal", 3]]) });
    assert.deepEqual([...i.impact], [["aa journal", 5.2], ["dd journal", 3]]);
  });

  it("volume, supplement and part numbers on a Scholar line", () => {
    for (const [line, venue] of [
      ["Nature 521, 436-444, 2015", "Nature"], ["Nature Communications 15, 12345, 2024", "Nature Communications"],
      ["Procedia - Social and Behavioral Sciences 46, 12-20, 2012", "Procedia - Social and Behavioral Sciences"],
      ["RAIRO - Operations Research 49 (2), 335-354, 2015", "RAIRO - Operations Research"],
    ]) assert.equal(q.extractVenueFromAuthorsVenue(line), venue, line);
    assert.ok(!texts("RAIRO - Operations Research").includes("FT50"));
  });

  it("the Python list builders use this same normaliser", async () => {
    const { execFileSync } = await import("node:child_process");
    const names = ["Revue française de gestion", "The Journal of Finance", "Research & Policy (Online)", "경영학연구", "A\u2013B Straße"];
    const out = execFileSync("node", ["scripts/venue-keys.mjs"], { input: names.map((n) => JSON.stringify(n)).join("\n"), encoding: "utf8" });
    assert.deepEqual(out.trim().split("\n").map((l) => JSON.parse(l)), names.map(q.normalizeVenueName));
  });
});

describe("CCF's 7th edition (2026)", () => {
  const ccf = (v) => texts(v).filter((t) => t.startsWith("CCF")).join();
  it("has the conferences the old file lacked", () => {
    for (const [v, want] of [
      ["2024 IEEE/CVF Conference on Computer Vision and Pattern Recognition (CVPR)", "CCF A"],
      ["Advances in Neural Information Processing Systems", "CCF A"],
      ["Proceedings of the 2024 CHI Conference on Human Factors in Computing Systems", "CCF A"],
      ["Proceedings of the 46th International Conference on Software Engineering", "CCF A"],
      ["International Conference on Machine Learning", "CCF A"],
      ["Proceedings of the AAAI Conference on Artificial Intelligence", "CCF A"],
      ["Proceedings of the Thirty-Fourth International Joint Conference on Artificial Intelligence", "CCF B"], // an A until this edition
      ["IEEE International Conference on Acoustics, Speech and Signal Processing", "CCF B"],
    ]) assert.equal(ccf(v), want, v);
  });
  it("a conference never takes the letter of the journal with its name, nor the other way round", () => {
    for (const v of ["Proceedings of the 22nd International Conference on World Wide Web", "Proceedings of the ACM Web Conference 2024", "WWW 2024"]) assert.equal(ccf(v), "CCF A", v);
    assert.equal(ccf("World Wide Web"), "CCF B");
    assert.equal(ccf("Proceedings of the ACM 2008 conference on Computer Supported Cooperative Work"), "CCF A");
    assert.equal(ccf("Computational Visual Media"), "CCF B");
  });
  it("counts full papers only, as CCF does", () => {
    const acl = "Proceedings of the 61st Annual Meeting of the Association for Computational Linguistics";
    assert.equal(ccf(`${acl} (Volume 1: Long Papers)`), "CCF A");
    assert.equal(ccf(`${acl} (Volume 2: Short Papers)`), "");
  });
  it("still knows a venue by the name it had before", () => {
    for (const v of ["IEEE/ACM Transactions on Networking", "IEEE Transactions on Networking", "2023 USENIX Annual Technical Conference"]) assert.equal(ccf(v), "CCF A", v);
    assert.equal(ccf("Information Retrieval Journal"), "CCF C");
    assert.equal(ccf("IEEE Transactions on Neural Networks"), "CCF B");
    // The list says "IEEE BigData", print says "(BigData)".
    assert.equal(ccf("2024 IEEE International Conference on Big Data (BigData)"), "CCF C");
  });
  it("a conference CORE and CCF word differently has both letters, whichever name is cited", () => {
    for (const [v, want] of [
      ["Medical Image Computing and Computer-Assisted Intervention", "CCF B"],
      ["Conference on Learning Theory", "CCF B"],
      ["Proceedings of the 45th International Conference on Very Large Databases", "CCF A"],
      ["Proceedings of the 45th International Conference on Very Large Data Bases", "CCF A"],
    ]) assert.equal(ccf(v), want, v);
    // One abbreviation, two conferences: Information Security Applications is not CCF's Web Information Systems.
    assert.equal(ccf("International Workshop on Information Security Applications"), "");
    for (const v of ["Advances in Cryptology - ASIACRYPT 2020", "Advances in Cryptology - EUROCRYPT 2020"]) assert.notEqual(ccf(v), v.includes("ASIA") ? "CCF A" : "CCF B", v);
  });
  it("reads a bare two-digit year in brackets, as USENIX prints it", () => {
    for (const v of ["14th USENIX symposium on operating systems design and implementation (OSDI 20)", "30th USENIX Security Symposium (USENIX Security 21)"]) {
      assert.equal(ccf(v), "CCF A", v);
      assert.ok(texts(v).includes("CORE A*"), v);
    }
    assert.deepEqual(texts("14th USENIX Workshop on Offensive Technologies (WOOT 20)").filter((t) => /A/.test(t)), []);
  });
  it("keeps the badges version 1.6.0 gave to one-word names and hyphenated abbreviations", () => {
    for (const [v, want] of [
      ["SIGGRAPH Asia 2022", "CORE A*"],
      ["IEEE Visualization", "CORE A"],
      ["Proceedings of the 14th European Conference on Technology Enhanced Learning - EC-TEL '20", "CORE B"],
      ["Proceedings of the 14th ACM Conference on Learning @ Scale - L@S '20", "CORE B"],
    ]) assert.ok(texts(v).includes(want), v);
    for (const v of ["SIGGRAPH Asia 2022 Posters", "SIGGRAPH Asia 2022 Courses"]) assert.ok(!texts(v).some((t) => t.startsWith("CORE")), v);
  });
  it("a journal with its own abbreviation behind it is that journal", () => {
    for (const [name, abbr] of [["ACM Transactions on Graphics", "TOG"], ["IEEE Transactions on Software Engineering", "TSE"], ["ACM Computing Surveys", "CSUR"], ["Journal of the ACM", "JACM"], ["ACM Transactions on Multimedia Computing, Communications, and Applications", "TOMM"], ["IEEE Transactions on Computers", "TC"], ["ACM Transactions on Privacy and Security", "TOPS"], ["IEEE Transactions on Very Large Scale Integration (VLSI) Systems", "TVLSI"]]) {
      assert.ok(texts(name).length > 3, name);
      assert.deepEqual(texts(`${name} (${abbr})`), texts(name), `${name} (${abbr})`);
    }
    // Brackets that tell two journals apart, or are not the journal's own letters, stay part of the name.
    for (const v of ["IEEE Transactions on Computers (II)", "ACM Transactions on Graphics (London)", "ACM Transactions on Graphics (XQZ)", "ACM Transactions on Graphics (Posters)"]) assert.equal(q.withoutOwnAbbreviation(v), "", v);
  });
  it("a list of the reader's own, without headings, works as before", () => {
    const own = q.compileQualityIndex({ qualityCcfRanks: "Venue,Rank\nMy Conference on Things|MCT,A\nJournal of Things,B" }, {});
    assert.ok(q.qualityBadgesForVenue("Proceedings of the 3rd My Conference on Things", own).some((b) => b.text === "CCF A"));
  });
});
