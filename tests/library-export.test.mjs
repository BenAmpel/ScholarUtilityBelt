// The popup and the Library page export through buildLibraryExport. Every case here round-trips the builder's own
// output, as JSON text, through the importer both pages use.
import { describe, it, beforeEach } from "node:test";
import assert from "node:assert/strict";

const store = {};
globalThis.chrome = {
  storage: {
    local: {
      get(defaults) {
        const out = {};
        for (const [k, d] of Object.entries(defaults || {})) out[k] = k in store ? JSON.parse(JSON.stringify(store[k])) : d;
        return Promise.resolve(out);
      },
      set(items) {
        for (const [k, v] of Object.entries(items)) store[k] = JSON.parse(JSON.stringify(v));
        return Promise.resolve();
      },
      remove(keys) {
        for (const k of Array.isArray(keys) ? keys : [keys]) delete store[k];
        return Promise.resolve();
      }
    }
  }
};

const { buildLibraryExport, importLibraryPayload, LIBRARY_EXPORT_NOTE, parseLibraryFileText } = await import("../src/common/library-import.js");

const clear = () => { for (const k of Object.keys(store)) delete store[k]; };
beforeEach(clear);

const clone = (v) => JSON.parse(JSON.stringify(v));
const paper = (key, title, extra = {}) => ({ key, title, savedAt: "2024-01-01T00:00:00.000Z", ...extra });

// Includes what a real library can hold: two collections with one name (the prompt offers "New collection" every
// time), saved searches that differ only in their filters, and two records of one title.
function seed() {
  store.savedPapers = {
    a: paper("a", "An invented study of tides", { notes: "mine", tags: ["x"], collections: ["col_1"] }),
    b: paper("b", "Another invented study", { collections: ["col_2"] }),
    c: paper("c", "A third invented study", { collections: ["col_3"] }),
    d: paper("d", "Invented preprint"),
    e: paper("e", "Invented preprint", { year: "2024", collections: ["col_1"] })
  };
  store.libraryState = {
    collections: [{ id: "col_1", name: "Thesis" }, { id: "col_2", name: "New collection" }, { id: "col_3", name: "New collection" }],
    savedSearches: [
      { id: "search_1", name: "New search", query: "", tags: ["x"], collectionId: "", sort: "year" },
      { id: "search_2", name: "New search", query: "", tags: [], collectionId: "col_3", sort: "year" }
    ],
    watchedFolders: [{ id: "folder_1", name: "PDFs", lastScan: "2024-01-01T00:00:00.000Z", files: [{ name: "a.pdf", relativePath: "PDFs/a.pdf" }] }]
  };
}

async function exportText() {
  return JSON.stringify(await buildLibraryExport(), null, 2);
}

async function importText(text) {
  const parsed = parseLibraryFileText(text);
  assert.equal(parsed.ok, true);
  const r = await importLibraryPayload(parsed.data);
  assert.equal(r.ok, true, r.error);
  return r;
}

const collectionNames = (p) => (p.collections || []).map((id) => {
  const found = store.libraryState.collections.find((c) => c.id === id);
  assert.ok(found, `${p.key} points at a missing collection ${id}`);
  return found.name;
});

describe("library export", () => {
  it("restores papers, collections, saved searches and watched folders into an empty store", async () => {
    seed();
    delete store.savedPapers.e; // one title, one record: see the next test for same-title records
    const before = clone(store);
    const text = await exportText();
    clear();
    await importText(text);
    assert.deepEqual(store.savedPapers, before.savedPapers);
    for (const k of ["collections", "savedSearches", "watchedFolders"]) assert.deepEqual(store.libraryState[k], before.libraryState[k], k);
    for (const p of Object.values(store.savedPapers)) collectionNames(p);
  });

  it("changes nothing when imported into the library it came from", async () => {
    seed();
    const text = await exportText();
    const before = clone(store);
    const r = await importText(text);
    assert.deepEqual(r.summary, { added: 0, merged: 0, unchanged: 5, skipped: 0, collectionsAdded: 0 });
    assert.deepEqual(store.savedPapers, before.savedPapers);
    assert.deepEqual(store.libraryState.collections, before.libraryState.collections);
    assert.deepEqual(store.libraryState.savedSearches, before.libraryState.savedSearches);
    assert.deepEqual(store.libraryState.watchedFolders, before.libraryState.watchedFolders);
  });

  it("remaps ids when the other library has a same-named collection under another id, or the same id for another name", async () => {
    seed();
    const text = await exportText();
    clear();
    store.savedPapers = { z: paper("z", "Local paper", { collections: ["col_9"] }) };
    store.libraryState = { collections: [{ id: "col_9", name: "thesis" }, { id: "col_2", name: "Unrelated" }] };
    await importText(text);
    assert.deepEqual(collectionNames(store.savedPapers.a), ["thesis"]);
    assert.deepEqual(store.savedPapers.a.collections, ["col_9"]);
    assert.deepEqual(collectionNames(store.savedPapers.b), ["New collection"]);
    assert.deepEqual(collectionNames(store.savedPapers.c), ["New collection"]);
    assert.notDeepEqual(store.savedPapers.b.collections, store.savedPapers.c.collections);
    assert.deepEqual(collectionNames(store.savedPapers.z), ["thesis"]);
    assert.equal(store.libraryState.collections.length, 4);
    assert.deepEqual(store.libraryState.savedSearches[1].collectionId, store.savedPapers.c.collections[0]);
  });

  it("still imports the files earlier versions wrote", async () => {
    seed();
    const { savedPapers, libraryState } = clone(store);
    delete savedPapers.e;
    clear();
    await importText(JSON.stringify({ exportedAt: "2024-01-01T00:00:00.000Z", savedPapers }));
    assert.deepEqual(Object.keys(store.savedPapers).sort(), ["a", "b", "c", "d"]);
    clear();
    await importText(JSON.stringify({ savedPapers, libraryState }));
    assert.equal(store.libraryState.collections.length, 3);
    for (const p of Object.values(store.savedPapers)) collectionNames(p);
  });

  it("holds the library and nothing else from storage", async () => {
    seed();
    const fake = "invented-fake-key-000";
    store.settings = { askApiKey: fake, scimagoQuartiles: { x: "Q1" } };
    store.customVenueList = { name: "mine", entries: [[fake, "A"]] };
    store.libraryState.strayKey = fake;
    // The other things a person makes, which the export note says are not in the file.
    for (const key of ["reviewProjects", "readingQueue", "hiddenPapers", "hiddenVenues", "hiddenAuthors", "watchLists", "searchTranslatorSaved"]) store[key] = [fake];
    const text = await exportText();
    const data = JSON.parse(text);
    assert.deepEqual(Object.keys(data), ["exportedAt", "savedPapers", "libraryState"]);
    assert.deepEqual(Object.keys(data.libraryState).sort(), ["activeCollectionId", "activeSavedSearchId", "collections", "savedSearches", "showDuplicates", "watchedFolders"]);
    assert.equal(text.includes(fake), false);
  });
});

describe("library export note", () => {
  // A new field in the file fails here until the note names it.
  it("names everything the file holds", async () => {
    const data = JSON.parse(await exportText());
    const phrases = { savedPapers: "saved papers, notes, tags", collections: "collections", savedSearches: "saved searches", watchedFolders: "watched folders" };
    const viewState = ["activeCollectionId", "activeSavedSearchId", "showDuplicates"];
    const held = [...Object.keys(data), ...Object.keys(data.libraryState)]
      .filter((k) => !["exportedAt", "libraryState", ...viewState].includes(k));
    assert.deepEqual(held.sort(), Object.keys(phrases).sort());
    const [listed] = LIBRARY_EXPORT_NOTE.split("The rest stays in this browser");
    assert.match(listed, /holds only/);
    for (const phrase of Object.values(phrases)) assert.ok(listed.includes(phrase), phrase);
  });
});
