// Korean, Chinese and Japanese venue names: they normalise to a key of their own and match exactly only.
import { test } from "node:test";
import assert from "node:assert/strict";
import {
  compileQualityIndex, customBadgeForVenue, extractVenueFromAuthorsVenue, normalizeVenueName, qualityBadgesForVenue,
} from "../src/common/quality.js";
import { appendVenueToList, compileCustomVenueIndex, isAddableVenue, parseCustomVenueCsv } from "../src/common/custom-venues.js";

const n = normalizeVenueName;

test("a CJK name keeps its letters, without spacing or punctuation", () => {
  assert.equal(n("경영학연구"), "경영학연구");
  assert.equal(n("경영 학 연구"), "경영학연구");
  assert.equal(n("情報処理学会論文誌"), "情報処理学会論文誌");
  assert.equal(n("コンピュータ ソフトウェア"), "コンピュータソフトウェア");
  assert.equal(n("管理世界"), "管理世界");
});

test("NFD Hangul, full-width and half-width forms match the usual ones", () => {
  const nfd = "경영학연구".normalize("NFD");
  assert.notEqual(nfd, "경영학연구");
  assert.equal(n(nfd), "경영학연구");
  assert.equal(n("ＫＢＳ　경영연구"), n("KBS 경영연구"));
  assert.equal(n("ｺﾝﾋﾟｭｰﾀ研究"), n("コンピュータ研究"));
});

test("a real English title wins; a few Latin letters do not", () => {
  assert.equal(n("경영학연구 (Korean Management Review)"), "korean management review");
  assert.equal(n("Journal of Plant Biology(한국식물학회지)"), "journal of plant biology");
  assert.equal(n("KBS 경영연구"), "kbs경영연구");
  assert.equal(n("e-비즈니스연구"), "e비즈니스연구");
  assert.equal(n("한국IT서비스학회지"), "한국it서비스학회지");
  assert.equal(n("경영학연구 vol 48 issue 3"), "경영학연구");
});

test("volume, issue, page and year numbers are stripped", () => {
  for (const s of ["경영학연구 48 (3), 635-660, 2019", "경영학연구, 48(3), pp. 635-660", "경영학연구 제48권 제3호", "2019 경영학연구"]) {
    assert.equal(n(s), "경영학연구", s);
  }
  assert.equal(n("담론201"), "담론201");
  assert.equal(n("21세기정치학회보"), "21세기정치학회보");
});

test("Scholar's search-row and profile forms give the journal name", () => {
  for (const line of ["김철수, 이영희 - 경영학연구, 2019 - dbpia.co.kr", "경영학연구 48 (3), 635-660, 2019"]) {
    assert.equal(n(extractVenueFromAuthorsVenue(line)), "경영학연구", line);
  }
});

test("normalising a key again does not change it", () => {
  for (const s of ["KBS 경영연구", "경영학연구 48 (3)", "경영학연구 (Korean Management Review)", "ｺﾝﾋﾟｭｰﾀ研究 2"]) {
    assert.equal(n(n(s)), n(s), s);
  }
});

test("CJK names match exactly only, never by prefix, and a cut name gets no badge", () => {
  const custom = { name: "My list", map: compileCustomVenueIndex([["KBS 경영연구", "A"], ["한국산업경영시스템학회지", "B"]]) };
  assert.equal(customBadgeForVenue("KBS 경영연구, 2019", custom)?.text, "A");
  assert.equal(customBadgeForVenue("KBS 경영연구 학회", custom), null);
  assert.equal(customBadgeForVenue("한국산업경영시스템", custom), null);
  assert.equal(customBadgeForVenue("한국산업경영시스템…", custom), null);
  assert.equal(customBadgeForVenue("한국산업경영시스템학회지…", custom), null);
});

test("a spaced CJK key handed to the matcher still cannot be reverse matched", () => {
  const q = compileQualityIndex({ qualityAbdcRanks: "" }, { impactIndex: new Map([["kbs 경영연구", 2]]) });
  assert.deepEqual(qualityBadgesForVenue("KBS 경영연구 학회", q), []);
});

test("a reader's own list keeps CJK rows, and a venue can be added to it", () => {
  const parsed = parseCustomVenueCsv("venue,tier\n경영학연구,A\n管理世界,B\n경영 학연구,C\n");
  assert.deepEqual(parsed.entries, [["경영학연구", "A"], ["管理世界", "B"]]);
  assert.equal(isAddableVenue("경영학연구"), true);
  assert.equal(isAddableVenue("史叢"), true);
  assert.equal(appendVenueToList(null, "경영학연구", "A").added, true);
});
