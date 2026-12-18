import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const sw = readFileSync(new URL("../src/sw.js", import.meta.url), "utf8");
const manifest = JSON.parse(readFileSync(new URL("../manifest.template.json", import.meta.url), "utf8"));

describe("service worker: no alarms", () => {
  it("the manifest does not request the alarms permission", () => {
    assert.ok(!(manifest.permissions || []).includes("alarms"));
  });
  it("sw.js does not use chrome.alarms (the author-monitor check runs on Scholar page loads)", () => {
    assert.doesNotMatch(sw, /chrome\.alarms/);
    assert.match(sw, /action === "graphMonitorCheck"/);
  });
});
