import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { factsLine, findReposInText, limitedUntil, parseRepoUrl, previewRequests, readFacts, readFiles, reposInArxivRecord, shortCount } from "../src/common/code-repo.js";

const url = (raw) => parseRepoUrl(raw)?.url ?? null;
const named = (text) => findReposInText(text).map((r) => r.url);

describe("parseRepoUrl", () => {
  it("reads the repository out of any link into it", () => {
    for (const raw of ["https://github.com/a-b/c.d", "http://www.github.com/a-b/c.d/", "https://github.com/a-b/c.d.git", "https://github.com/a-b/c.d/tree/main/src?x=1#readme"]) {
      assert.equal(url(raw), "https://github.com/a-b/c.d", raw);
    }
  });
  it("is null for profiles, organizations and site pages", () => {
    for (const raw of ["https://github.com/someone", "https://github.com/orgs/passau-masterarbeit-2023/repositories", "https://github.com/topics/nlp", "https://github.com", "https://gitlab.com/explore/projects", "https://huggingface.co/papers/2106.09685", "https://huggingface.co/bert-base-uncased", "https://huggingface.co/datasets/squad", "https://gist.github.com/a/b"]) {
      assert.equal(url(raw), null, raw);
    }
  });
  it("is null for lookalikes, other schemes, ports, credentials and path tricks", () => {
    for (const raw of ["https://github.com.evil.example/a/b", "https://evilgithub.com/a/b", "javascript:alert(1)//github.com/a/b", "https://github.com:8443/a/b", "https://u:p@github.com/a/b", "https://github.com/a/%2e%2e", "https://github.com/a%2Fb/c", "https://github.com/a/..", "", null, undefined]) {
      assert.equal(url(raw), null, String(raw));
    }
  });
  it("keeps GitLab's nested groups and Hugging Face's kinds apart", () => {
    const gl = parseRepoUrl("https://gitlab.com/group/sub/tool/-/tree/main");
    assert.deepEqual([gl.owner, gl.name], ["group/sub", "tool"]);
    assert.equal(parseRepoUrl("https://huggingface.co/datasets/o/n").type, "dataset");
    assert.equal(parseRepoUrl("https://huggingface.co/spaces/o/n").type, "space");
    assert.equal(parseRepoUrl("https://huggingface.co/o/n/tree/main").type, "model");
    assert.equal(parseRepoUrl("https://bitbucket.org/o/n").preview, false);
  });
});

describe("findReposInText", () => {
  // Wording from real arXiv records.
  it("reads links as abstracts write them", () => {
    const cases = {
      "Code is available at https://github.com/PriNing/ODM.": "https://github.com/PriNing/ODM",
      "Our code is available at the URL: \\url{https://github.com/cofly2014/MDMF}.": "https://github.com/cofly2014/MDMF",
      "Code is available at \\href{https://github.com/A4Bio/GraphsGPT}{GitHub}.": "https://github.com/A4Bio/GraphsGPT",
      "found on our project website: https://github.com/TrentonWei/Multi-scale-TagMap.git.": "https://github.com/TrentonWei/Multi-scale-TagMap",
      "Code available at: https://github.com/livingingroups/animal2vec | Dataset available": "https://github.com/livingingroups/animal2vec",
      "(github.com/foo/bar)": "https://github.com/foo/bar",
    };
    for (const [text, want] of Object.entries(cases)) assert.deepEqual(named(text), [want], text);
  });
  it("leaves out reading lists, organization pages, models and datasets", () => {
    for (const t of ["list at https://github.com/Alab-NII/Awesome-SciLM", "https://github.com/jun0wanan/awesome-large-multimodal-agents.", "https://github.com/orgs/x/repositories", "https://huggingface.co/datasets/o/n", "https://huggingface.co/o/model"]) {
      assert.deepEqual(named(t), [], t);
    }
    assert.deepEqual(named("https://github.com/o/awesomeness"), ["https://github.com/o/awesomeness"]);
  });
  it("leaves out a link the snippet cut off", () => {
    for (const t of ["code at https://github.com/foo/ba…", "code at https://github.com/foo/ba …", "code at github.com/foo/ba..."]) assert.deepEqual(named(t), [], t);
  });
  it("puts the one introduced as code first, and each once", () => {
    assert.deepEqual(
      named("We compare with https://github.com/base/line. Our code is at https://github.com/our/work and https://github.com/Our/Work."),
      ["https://github.com/our/work", "https://github.com/base/line"],
    );
  });
  it("says where in the arXiv record a repository was named", () => {
    const r = reposInArxivRecord({ summary: "Code: https://github.com/a/b", comment: "ICLR. Code: https://github.com/a/b, https://gitlab.com/c/d" });
    assert.deepEqual(r.map((x) => [x.name, x.where]), [["a/b", "abstract"], ["c/d", "comments"]]);
  });
});

describe("previewRequests", () => {
  const ask = (raw) => previewRequests(parseRepoUrl(raw));
  it("asks only the host's public API", () => {
    assert.deepEqual(ask("https://github.com/a/b"), { facts: "https://api.github.com/repos/a/b", files: "https://api.github.com/repos/a/b/contents" });
    assert.match(ask("https://gitlab.com/g/s/t").facts, /^https:\/\/gitlab\.com\/api\/v4\/projects\/g%2Fs%2Ft\?/);
    assert.deepEqual(ask("https://huggingface.co/spaces/a/b"), { facts: "https://huggingface.co/api/spaces/a/b", files: "" });
    assert.deepEqual(ask("https://bitbucket.org/a/b"), { facts: "", files: "" });
  });
});

describe("reading the answers", () => {
  const gh = parseRepoUrl("https://github.com/a/b");
  it("GitHub facts, with unknown fields left out of the line", () => {
    const f = readFacts(gh, { description: ":rocket: Fast\n things", language: "Python", stargazers_count: 1234, license: { spdx_id: "MIT" }, pushed_at: "2024-03-05T10:00:00Z", archived: true, fork: false });
    assert.equal(f.description, "Fast things");
    assert.equal(f.archived, true);
    assert.equal(factsLine(gh, f), "Python · 1.2k stars · MIT · Last push Mar 2024");
    const bare = readFacts(gh, { stargazers_count: 1, license: { spdx_id: "NOASSERTION" } });
    assert.equal(factsLine(gh, bare), "1 star");
    assert.equal(factsLine(gh, readFacts(gh, null)), "");
  });
  it("files: folders first, dotfiles last, five and a count", () => {
    const entry = (name, type = "file") => ({ name, type });
    const out = readFiles(gh, [entry(".gitignore"), entry("setup.py"), entry("README.md"), entry("src", "dir"), entry(".github", "dir"), entry("data", "dir"), entry("LICENSE")]);
    assert.deepEqual(out.list.map((e) => e.name), ["data", "src", ".github", "LICENSE", "README.md"]);
    assert.equal(out.more, 2);
    assert.equal(readFiles(gh, { message: "This repository is empty." }), null);
    assert.deepEqual(readFiles(gh, []), { list: [], more: 0 });
  });
  it("GitLab stops counting at a full page", () => {
    const gl = parseRepoUrl("https://gitlab.com/a/b");
    assert.equal(readFiles(gl, Array.from({ length: 100 }, (_, i) => ({ name: `f${i}`, type: "blob" }))).more, null);
  });
  it("Hugging Face lists the files inside the facts", () => {
    const hf = parseRepoUrl("https://huggingface.co/a/b");
    const body = { siblings: [{ rfilename: "README.md" }, { rfilename: "onnx/model.onnx" }, { rfilename: "onnx/config.json" }], likes: 3, lastModified: "2025-01-02T00:00:00Z", cardData: { license: "mit" }, pipeline_tag: "fill-mask" };
    assert.deepEqual(readFiles(hf, body), { list: [{ name: "onnx", dir: true }, { name: "README.md", dir: false }], more: 0 });
    assert.equal(factsLine(hf, readFacts(hf, body)), "fill-mask · 3 likes · mit · Last activity Jan 2025");
  });
  it("short counts", () => {
    assert.deepEqual([0, 999, 1000, 1234, 9999, 162345, 999999, 1500000].map(shortCount), ["0", "999", "1k", "1.2k", "10k", "162k", "1M", "1.5M"]);
  });
});

describe("limitedUntil", () => {
  const now = 1_800_000_000_000;
  const at = (status, h = {}) => limitedUntil({ status, header: (n) => h[n] ?? null, now });
  it("waits for the reset time, or for Retry-After, and never more than an hour", () => {
    assert.equal(at(403, { "x-ratelimit-remaining": "0", "x-ratelimit-reset": String(now / 1000 + 600) }), now + 600_000);
    assert.equal(at(429, { "retry-after": "30" }), now + 30_000);
    assert.equal(at(403, { "retry-after": "30" }), now + 30_000);
    assert.equal(at(429), now + 60_000);
    assert.equal(at(429, { "retry-after": "999999" }), now + 3_600_000);
  });
  it("counts the answer that used the last request, but not a plain 403 or 404", () => {
    assert.equal(at(200, { "x-ratelimit-remaining": "0", "x-ratelimit-reset": String(now / 1000 + 60) }), now + 60_000);
    assert.equal(at(403, { "x-ratelimit-remaining": "12" }), 0);
    assert.equal(at(404), 0);
    assert.equal(at(200, { "x-ratelimit-remaining": "12" }), 0);
  });
});
