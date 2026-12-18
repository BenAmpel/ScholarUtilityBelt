import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { mergePdfMetadata, addPdfMetadata, PDF_METADATA_MAX } from "../src/common/storage.js";

const meta = (n) => ({ author: `A${n}`, year: "2020", title: `T${n}` });

describe("PDF rename metadata merges across tabs", () => {
  it("keeps search A's entries when search B adds its own", () => {
    const a = mergePdfMetadata({}, { "https://a/1.pdf": meta(1) }, 100);
    const ab = mergePdfMetadata(a, { "https://b/2.pdf": meta(2) }, 200);
    assert.equal(ab["https://a/1.pdf"].author, "A1");
    assert.equal(ab["https://b/2.pdf"].title, "T2");
    assert.equal(ab["https://b/2.pdf"].t, 200);
  });
  it("caps to the newest entries", () => {
    let m = {};
    for (let i = 0; i < PDF_METADATA_MAX + 20; i++) m = mergePdfMetadata(m, { [`https://x/${i}.pdf`]: meta(i) }, i + 1);
    const keys = Object.keys(m);
    assert.equal(keys.length, PDF_METADATA_MAX);
    assert.ok(!("https://x/0.pdf" in m));
    assert.ok(`https://x/${PDF_METADATA_MAX + 19}.pdf` in m);
  });
  it("ignores a malformed stored value", () => {
    assert.deepEqual(Object.keys(mergePdfMetadata("junk", { u: meta(1) }, 1)), ["u"]);
  });
  it("addPdfMetadata merges into session storage and swallows write failures", async () => {
    const store = { pdfUrlToMetadata: { "https://a/1.pdf": { ...meta(1), t: 1 } } };
    globalThis.chrome = { storage: { session: {
      get: async (k) => ({ [k]: store[k] }),
      set: async (o) => Object.assign(store, o),
    } } };
    await addPdfMetadata({ "https://b/2.pdf": meta(2) });
    assert.deepEqual(Object.keys(store.pdfUrlToMetadata).sort(), ["https://a/1.pdf", "https://b/2.pdf"]);
    globalThis.chrome.storage.session.set = async () => { throw new Error("QUOTA_BYTES"); };
    await addPdfMetadata({ "https://c/3.pdf": meta(3) });
  });
});
