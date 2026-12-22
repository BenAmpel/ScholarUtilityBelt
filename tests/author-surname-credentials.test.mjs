// Surnames that are spelled like a credential (Ma, Do, Ba, Peng, Meng) must survive credential stripping, for the
// profile owner and for co-authors. Runs the shipped functions, sliced out of content.js.
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const src = fs.readFileSync(new URL("../src/content/content.js", import.meta.url), "utf8");
function between(startMark, endMark) {
  const start = src.indexOf(startMark);
  const end = src.indexOf(endMark, start);
  assert.ok(start >= 0 && end > start, `not found in content.js: ${startMark}`);
  return src.slice(start, end);
}
const code = [
  between("function generateAuthorNameVariations(", "\n  }\n") + "\n  }\n",
  between("function parseAuthors(", "function runAuthorNameTests("),
  between("function normalizeAuthorName(", "function computeAuthorStats("),
  between("function getAuthorRole(", "\n  }\n") + "\n  }\n"
].join("\n");
// eslint-disable-next-line no-new-func
const { generateAuthorNameVariations, parseAuthors, getAuthorRole, stripNameCredentials } = new Function(
  `${code}; return { generateAuthorNameVariations, parseAuthors, getAuthorRole, stripNameCredentials };`
)();

const roles = (owner, short) => {
  const variations = generateAuthorNameVariations(owner);
  return [short, `${short}, A Smith`, `A Smith, ${short}`, `A Smith, ${short}, B Jones`]
    .map((authorsVenue) => getAuthorRole({ authorsVenue }, variations));
};

describe("surnames spelled like a credential", () => {
  const people = [
    ["Wei Zhang", "W Zhang"], ["Yong Ma", "Y Ma"], ["Quan Do", "Q Do"], ["Sulin Ba", "S Ba"],
    ["Wei Peng", "W Peng"], ["Lei Meng", "L Meng"], ["Ooi Beng", "O Beng"], ["Win Pe", "W Pe"], ["Aye Pa", "A Pa"]
  ];
  for (const [full, short] of people) {
    it(`${full} as profile owner gets the right author positions`, () => {
      assert.deepEqual(roles(full, short), ["solo", "first", "last", "middle"]);
    });
    it(`${short} as co-author keeps the surname`, () => {
      assert.deepEqual(parseAuthors(`A Smith, ${short}, B Jones`), ["A Smith", short, "B Jones"]);
    });
  }

  it("co-authors who share an initial stay separate people", () => {
    assert.deepEqual(parseAuthors("J Ma, J Do, J Peng"), ["J Ma", "J Do", "J Peng"]);
  });

  it("keeps the surname in any case, with a full stop, or before a real credential", () => {
    for (const name of ["Yong MA", "Yong Ma"]) assert.equal(stripNameCredentials(name), name);
    assert.match(stripNameCredentials("Yong Ma."), /^Yong Ma\.?$/);
    for (const name of ["Yong Ma PhD", "Yong Ma, PhD", "Yong Ma, MA", "Yong Ma M.A.", "Dr. Yong Ma, M.A., PhD"]) {
      assert.equal(stripNameCredentials(name), "Yong Ma", name);
    }
    assert.deepEqual(roles("Yong Ma, PhD", "Y Ma"), ["solo", "first", "last", "middle"]);
  });
});

describe("real credentials are still removed", () => {
  const cases = [
    "Wei Zhang, MA", "Wei Zhang, M.A.", "Wei Zhang M.A.", "Wei Zhang M.A", "Wei Zhang, DO", "Wei Zhang D.O.",
    "Wei Zhang, BA", "Wei Zhang B.A.", "Wei Zhang, PE", "Wei Zhang P.E.", "Wei Zhang, PEng", "Wei Zhang P.Eng.",
    "Wei Zhang M.Eng.", "Wei Zhang MD", "Wei Zhang JD", "Wei Zhang MS", "Wei Zhang MD PhD", "Wei Zhang PhD",
    "Wei Zhang MBA", "Wei Zhang, MA, PhD"
  ];
  for (const name of cases) {
    it(name, () => assert.equal(stripNameCredentials(name), "Wei Zhang"));
  }
  it("an owner shown with MD keeps the right positions", () => {
    assert.deepEqual(roles("Jane Doe MD", "J Doe"), ["solo", "first", "last", "middle"]);
  });
  it("a credential listed as its own entry is not an author", () => {
    assert.deepEqual(parseAuthors("Wei Zhang, MA, A Smith"), ["Wei Zhang", "A Smith"]);
  });
});
