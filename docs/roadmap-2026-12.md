# Roadmap notes, December 2026

Written 2026-12-18 after an outside code review of v1.3.1 (ChatGPT, given the source only) and a check of each
finding against the code. Fixes for the findings that held up went in as separate pull requests. This file covers what
is left: the findings that need a design decision, new features, and where to find more users.

Every item below works with the current permissions. Nothing here adds a permission or a host. Any new host would go in
`optional_host_permissions` and be requested at the moment the user turns the feature on.

## Review findings not fixed yet

These are real, but a one-line fix would be the wrong fix.

| Finding | Why it waits | Suggested direction |
| --- | --- | --- |
| Two tabs editing the same review project, or the library page and a Scholar tab saving at the same time, can overwrite each other. | Web Locks are per origin, so a Scholar tab and an extension page cannot share a lock. A fix needs one writer. | Route project and library writes through the service worker as small operations ("set decision", "add paper") applied to fresh state, with a revision number. |
| PRISMA counts start from records after de-duplication, and restoring a false duplicate does not lower the duplicate count. | How to count is a method choice, not a bug fix. | Keep identified, duplicates removed, duplicates restored, screened, excluded and included as separate counts, and check they add up before export. |
| Typing in the screening search box rebuilds the whole panel, so focus can jump. | Needs the screening view split into a fixed filter bar and a results list. | Re-render only the list. |
| Pro features wait up to 3 s for the entitlement answer while the worker allows 8 s before its offline fallback. | Changes start-up order. | Draw free features at once, use the cached entitlement, and add Pro controls when the answer comes. |
| The graph monitor does not send the user's OpenAlex key, and its batch filter uses `ids:` rather than the documented `ids.openalex:`. | Needs a check against the live API. | One shared OpenAlex URL builder for the page and the worker. |
| Crossref requests send `scholar-extension@local` as the contact address. | Needs a real address the maintainer reads. | Use the project's support address in the `mailto` parameter. |
| Five CSV writers. The popup and the Library page now write the same JSON backup (papers and library state), without a format version. | Code health, not a user-visible failure today. | One CSV writer, and a version field in the backup. |
| `content.js` is about 16,000 lines and loads author-profile and genealogy code on every search page. | Large refactor. | Split by page type (search, author, article, review) and load the rest when it is first used. Do it after the tests above exist. |

## New features, ranked

Value is for researchers and librarians. Effort is solo developer days. Risk covers Scholar breakage, rate limits and
permissions.

| Rank | Feature | What it does | Effort | Value | Risk |
| --- | --- | --- | --- | --- | --- |
| 1 | Search coverage check | The user pastes 10 to 30 papers they know are relevant. The extension reports which ones the current Scholar search finds and which it misses, so a search string can be tested before a review starts. Works from the result pages the user is already looking at. | 3-5 | High | Low. No extra Scholar requests if it only reads pages the user opens. |
| 2 | Library-wide integrity check | The bibliography checker already checks a pasted list against the bundled retraction data. Run the same check over the whole saved library in one click, add Crossref correction and expression-of-concern notices, and keep a dated report so a re-run shows what changed. | 2-4 | High | Low (Crossref, already allowed; one request at a time) |
| 3 | Seen and screened markers on result pages | Mark results the user has already opened, saved or screened, so repeated searches show only what is new. | 2-3 | Medium-high | Low |
| 4 | Citation chasing workspace | Forward and backward chasing from chosen seed papers through OpenAlex, with de-duplication, the round each paper came from, and which seed led to it. Builds on the existing citation graph. | 5-8 | High | Medium (OpenAlex budget; needs the shared request queue first) |
| 5 | Search string translator | Write the concept blocks once; get Scholar, PubMed, Scopus and Web of Science syntax to copy, with a warning where an operator has no equivalent. Pure text, no requests. | 3-5 | Medium-high | None |
| 6 | Review update run | Re-run a review's saved OpenAlex searches and show only records not already screened. | 4-6 | Medium-high | Medium (OpenAlex budget) |
| 7 | Reproducibility pack | One zip with the queries, dates, source records, de-duplication decisions, screening history and counts as CSV and JSON. Uses the existing downloads permission. | 3-5 | Medium | None |
| 8 | Extraction templates | Ready-made data extraction forms for experiments, surveys, econometrics, machine learning and design science papers. | 2-4 | Medium | None |
| 9 | Quotes in the evidence matrix | Extend the existing evidence matrix: store exact quotes with page numbers against a claim, marked as supporting or contradicting, and export to Markdown or Word through the existing writers. | 3-5 | Medium | None |
| 10 | Quartile for the publication year | Show the SJR or JCR quartile for the year the paper came out, not only the latest year. | 3-5 | Medium | Low (needs yearly data in the bundle) |

Decisions to make before building:

- Which of these are free and which are Pro. Anything that uses the top-2% scientist data stays free (its licence covers
  free use only).
- Items 4 and 6 should wait for one shared request queue for Crossref, OpenAlex and Semantic Scholar, with backoff stored
  across worker restarts. Today each feature throttles on its own.

## Other review findings, checked

| Finding | Status |
| --- | --- |
| Resolved conflicts still listed in the Team tab | Fixed (getConflictPapers skips resolved entries). |
| OpenAlex year inserted into the related-works HTML without conversion | Fixed (converted to a number). |
| Review overlay has no dialog role, focus move or focus return | Confirmed. Deferred: needs the overlay moved to a native `dialog` and tested with the focus script. |
| Screening search rebuilds the panel on each keystroke | Confirmed in code. Deferred, see the table above. |
| Saving a paper triggers two full state refreshes; citation snapshots written one by one per page | Plausible from the code. Not measured yet; measure before changing. |
| Two broad MutationObservers; repeated `innerText` reads | Plausible. Not measured; the idle-CPU check in CI passes today. |
| Citation extraction depends on the first `.gs_fl` | Not confirmed as a failure on current Scholar markup; keep the fixtures current. |
| Sender checks on state-changing worker messages (trial, App Pass opt-in, graph check) | Low risk: only this extension's pages and its content script can send runtime messages without `externally_connectable`. Worth a shared check later. |

## Where to find more users

The strongest pitch is "make a Google Scholar search easier to check, document and repeat", aimed at people who teach
literature searching. One librarian who adds the extension to a research guide reaches every new cohort. Leading with
more badges or AI features undersells it.

Channel types, in order of reach per hour spent:

1. University library research guides on Google Scholar, citation chasing and systematic reviews.
2. Directories of evidence-synthesis and systematic-review tools.
3. Librarian and evidence-synthesis interest groups.
4. Writers who review research tools for librarians.
5. PhD and academic-workflow newsletters.
6. General software directories.
7. A software paper (the `paper.md` in this repo).

Named targets and drafts are kept outside this repository. Nothing is sent without the maintainer's approval.
