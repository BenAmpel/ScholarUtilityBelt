# Chrome Web Store Listing — Scholar Utility Belt v1.0.2

## Extension Name (45 char max)
Scholar Utility Belt for Google Scholar

(The store reads this from the manifest `name`. `short_name`, "Scholar Utility Belt", is what Chrome shows where space is short.)

## Short Description (132 char max)
See journal rankings, impact factor and quartiles beside every Google Scholar result, plus h-index on profiles. Free, no account.

## Detailed Description

Scholar Utility Belt puts journal rankings, impact factor and quartiles next to every Google Scholar result, and adds the h-index and other author metrics to every Scholar profile. It is free, needs no account, and the ranking lists ship with the extension, so the badges themselves need no network request.

More than 1,400 researchers use it every week. It is open source.

FREE FOR EVERYONE

JOURNAL QUALITY BADGES
See journal quality as color-coded badges, taken from established ranking lists for business, computing and other fields, including CORE, the 2026 CCF list, FT50, the Korea Citation Index and Taiwan's TSSCI and THCI core journals, plus quartile rankings, on every search result and author profile page. Instantly identify top-tier publications without leaving Scholar. Impact factors and SCImago quartiles come from lists published once a year. This version carries the 2024 impact factors and the 2025 SCImago quartiles. Point at a badge, or open the +N list, to see its year. Newer editions arrive with an extension update.

SEARCH COVERAGE CHECK
Before a literature review, test whether your Google Scholar search finds the papers you already know are relevant. Paste DOIs, titles or BibTeX, then open your result pages: the extension marks known papers, lists which are found, possible or not found yet by query, page and rank, compares two queries, and exports the table as CSV or Markdown. It only knows about the pages you open, makes no network request, and keeps your list on your device.

AUTHOR PROFILE METRICS
On any Scholar author page, see h-index, m-index, L-index and g-index, a self-citation rate estimated from OpenAlex, a publication quality breakdown (how many papers fall in each ranking tier) and coauthor analytics, calculated from the papers loaded on the page. Turn on Top 10% labels in View Settings to mark the papers among the 10% most cited of their subfield, type and year, using OpenAlex data.

CAREER CITATION RANK
When a profile matches a researcher in the Stanford/Elsevier career citation ranking (Ioannidis, version 9), the profile shows their rank in their sub-field with self-citations excluded. If the name matches more than one listed researcher, you choose, or pick "None of these". The data ships with the extension.

OPENED, SAVED AND SCREENED MARKERS
A small label on each result you have already opened, saved, or screened in a review project, with an option to dim opened results. The history is kept only in your browser, can be cleared in Options, and is never sent anywhere.

RETRACTION ALERTS
Results whose DOI matches a list built from the Retraction Watch database, bundled with the extension, get a "Potential update/retraction" badge. Check the publisher's page before relying on it.

QUICK ACTIONS
One-click Save to library, BibTeX export, abstract preview, DOI lookup, and code/dataset link detection (from the result's own links, arXiv and DataCite) — all inline on search results. Point at a "Code" link to preview its repository: description, language, stars, license, last push and the top-level files.

YOUR OWN JOURNAL LIST
Upload a CSV of journals and conferences with your own tier labels, such as a department's A, B and C list. Matching venues get a badge with your label next to the built-in ones. The file is read in your browser and stays there.

CITATION VELOCITY & ANALYTICS
Each paper shows citations per year. An arrow marks papers cited faster (↑) or slower (↓) than papers of similar age on the same page.

INTEGRITY CHECK
The Library page has an Integrity check button. It looks at every saved paper in the retraction list and phrase list bundled with the extension and, for papers with a DOI, asks Crossref whether it lists a correction, retraction, expression of concern or withdrawal. Only DOIs are sent, one at a time, up to 300 per run. You get a dated report, a note of what is new since the last one, and CSV or Markdown export. It reports what the lists and records contain; a correction is not a retraction, and an empty report is not proof that nothing was retracted.

ARTICLE PAGES
On a Scholar profile's article page, the venue gets the same journal badges, and you can save the paper or copy BibTeX or RIS with every author, volume, issue, pages and publisher. The citation chart gets plain numbers (average per year, peak year, last year against the years before), and a line says where the profile's owner sits among the authors. A DOI in the title link gets a copy button and the retraction check.

ADVISOR–STUDENT GENEALOGY
Trace advisor–student genealogy across generations. See who advised whom in an interactive tree view with 900,000+ researchers drawn from public genealogy projects and institutional repository data.

QUERY TREND TRACKER
A panel above the results, closed until you open it, lists the research methods named in the results and related OpenAlex topics marked rising (↑), flat (→) or falling (↓). OpenAlex is asked only while the panel is open.

SEARCH STRING TRANSLATOR
Write a literature search once as concept blocks (synonyms joined with OR, blocks joined with AND, an optional NOT block, each block for title only or title and abstract) and copy the syntax for Google Scholar, PubMed, Scopus and Web of Science. Each string comes with warnings where a database cannot express something exactly, for example that Scholar has no truncation or a 256-character limit. Save named searches, export them as JSON, or copy them as Markdown for a methods section. It runs on its own page, sends nothing, and is free.

DARK MODE
Full dark theme that matches Scholar's interface, with all badges and panels adapting automatically.

PRIVACY-FIRST
All ranking data is bundled locally — no API calls needed for quality badges. In the detailed view, which is the default, each result's DOI, arXiv or PubMed id is looked up at Crossref, OpenCitations, DataCite, Unpaywall, Semantic Scholar, arXiv, Europe PMC and NCBI, and author pages ask OpenAlex and DBLP. When you point at a "Code" link, the repository's name is sent to GitHub, GitLab or Hugging Face, whichever hosts it, for its preview. These requests carry the identifier, author name or repository name, never personal data, and one switch in Options turns the per-result lookups and the previews off. No tracking, no analytics, and no account for any free feature. The extension itself sends nothing to its developer: it opens a getting-started page on purplelink.llc once, when you first install it, and Chrome opens a short page there if you uninstall it, and those two visits are counted like any web page, without cookies or accounts. If you choose Pro, ExtensionPay handles the trial or payment and asks for your email. If you turn on the optional bring-your-own-key feature, the paper text you select and your question go to the AI provider you picked, using your own key, and to no one else. App Pass is off by default and contacts joinapppass.com only after you turn it on.

PAID EXTRAS (OPTIONAL)

PRO (OPTIONAL)
Everything above is free. Scholar Utility Belt Pro adds tools for literature reviews and research workflows: author compare, paper idea lineage (how a paper's ideas trace back through its citations), extended bibliometrics, a narrative CV, a review workspace with reference import, risk-of-bias notes and screening agreement, a citation-graph overlay and a Publish-or-Perish report. Newer Pro tools include exports to reference managers, note apps and document formats, collection packets, watch lists, a bibliography checker and a tenure packet. Try it free for 14 days, buy it once or subscribe, or unlock it with an App Pass if you already have one. If you installed before Pro launched, the Pro features that existed then stay free for you forever.

OPTIONAL AI FEATURES (PRO, OFF BY DEFAULT)
Triage cards show study design, sample and setting under a result, read from the snippet by Chrome's built-in on-device model where your Chrome offers one; a value appears only if it is in the snippet. Ask my shortlist lets you ask one question about papers you saved, using your own API key from an AI provider you choose in Options. If you use it, the titles and saved abstract or snippet text of the papers you select, plus your question, are sent to the provider you chose, only after you review the cost estimate and confirm. Each quoted sentence in the answer is checked against the saved text.

RANKING SOURCES
The badges come from ranking lists bundled with the extension, plus Google Scholar's own venue h5-index. The full list of sources and how each is used is in the README on GitHub. The CCF list is the 7th edition (March 2026). KCI is an index status, not a rank. TSSCI and THCI are Taiwan's core journal lists, published by the Research Institute for the Humanities and Social Sciences and used with its permission.

Works on Google Scholar at scholar.google.com and 39 country domains, including .de, .co.uk, .fr, .co.jp and .com.br.

Open source: https://github.com/BenAmpel/ScholarUtilityBelt

---

## Category
Productivity

## Language
English

## Tags (5 max)
1. google scholar
2. journal ranking
3. academic research
4. citation analysis
5. h-index

---

## Files to Upload

### Screenshots (1280×800, PNG)
Upload in this order (the first one is the one the listing opens on):
1. screenshot-1-1280x800.png: Journal rankings beside every Scholar result (2026-10-16 capture of 1.0.2)
2. screenshot-2-1280x800.png: Author metrics on every profile (2026-10-16, profile photo blurred)
3. screenshot-4-1280x800.png: Save papers and keep their rankings (2026-11-01, the 1.1.0 library page with five real papers saved)
4. screenshot-3-1280x800.png: Add your department's journal list (2026-10-16)
A fifth, retraction alerts on a results page, needs a capture from a normal Chrome window: Google Scholar answers
an automated browser with its "unusual traffic" page, so new Scholar captures cannot be scripted.

How they were made: `store-assets/source/` (capture.py captures one Chrome window and crops off the toolbar;
compose.mjs and specs.json lay them out). The library shot came from the extension's own page in a headless Edge
profile with every non-extension request blocked. The old HTML mockups (screenshots.html, render.mjs) are kept for
reference but are no longer the source.

### Promotional Images (2026-11-01)
The small tile is what people see in store search, so it now shows a real Scholar result with the extension's
badges (drawn with src/content/content.css, bold palette) instead of only the name. Made by `source/tiles2.mjs`.
- Small tile: promo-small-440x280.png (440×280)
- Marquee: promo-marquee-1400x560.png (1400×560)

### Promo video (YouTube URL field)
https://www.youtube.com/watch?v=L_MmXQAS1_k (45-second tour, published 2026-10-04, already on the product page)

### Icon
- Already in manifest: icons/icon128.png (128×128)

---

## Additional Fields

### Single Purpose Description
"Adds journal quality rankings, citation analytics, and research tools to Google Scholar search results and author profiles."

### Host Permission Justification
"The extension requires access to Google Scholar pages to inject quality badges, citation metrics, and research tools into search results and author profiles. The listed API hosts (OpenAlex, Crossref, Unpaywall, DataCite, OpenCitations, arXiv, Europe PMC, NCBI, NIH iCite, ROR, DBLP, SCImago, Semantic Scholar) are queried from the browser for citation data, open-access and funder signals, retraction and update status, and trend analysis; the full list with what each receives is in the README under 'Every host the extension contacts'. The optional all-sites permission is asked for only when the user turns on PDF page counts, hover summaries or Copy BibTeX from the publisher, and only fetches the page the user is pointing at. A second optional permission, for one AI provider's API host, is asked for only when the user turns on Ask my shortlist."

### Privacy Policy URL
https://purplelink.llc/privacy/#scholar-utility-belt

The page exists and covers the extension, ExtensionPay and the lookup services. Before submitting 1.0.0 re-read it against the list below: it does not yet name arXiv, DataCite or SCImago, and it has no paragraph on the optional AI provider flow (Ask my shortlist) or on the "Look up extra signals" switch. That page lives in the Purplelink site repo.

### Support URL / Homepage
https://github.com/BenAmpel/ScholarUtilityBelt

---

## Privacy tab: changes to re-check in the Web Store dashboard before submitting 1.0.0 (it covers 0.7.0 to 1.0.0)

Version 0.7.0 adds two optional flows that touch user data, and 0.7.1 adds the install and uninstall pages. Review the dashboard's Privacy practices tab (the listing's existing answers stay unless they conflict):

- **Personally identifiable information (email).** ExtensionPay collects an email address when a user starts the free trial or buys Pro. App Pass returns the signed-in user's email to the extension's service worker when they opt in; the extension does not store it (only a status and timestamp are cached locally).
- **Authentication information.** The opt-in App Pass check sends the user's joinapppass.com login cookie to joinapppass.com with each check.
- **Remote hosts contacted for these flows.** extensionpay.com (trial, purchase, entitlement check) and joinapppass.com (App Pass, opt-in only).
- **Certifications.** None of this data is sold, used for purposes unrelated to the extension's single purpose, or used for creditworthiness or lending.
- **Single purpose / permissions.** No manifest permission or host permission changed from 0.7.0 to 1.0.0. 1.0.0 narrows `web_accessible_resources` from a wildcard over `dist/common/` to the files the content script imports, so extension internals such as the payment client are no longer exposed to Scholar's pages. Two optional permissions are requested at runtime and only on a user action: all sites (publisher PDF page counts, hover summaries, Copy BibTeX) and one AI provider's API host (Ask my shortlist).
- **Remote hosts (1.0.0).** The README's host table lists every host contacted, what is sent and when. CatalyzeX was removed in 1.0.0: the extension no longer sends result titles or URLs to catalyzex.com, and the "Code" badge it drew is gone (the local Data and Code badge, which reads the result's own links, stays). The per-result lookups in the detailed view (Crossref, OpenCitations, DataCite, Unpaywall, Semantic Scholar, arXiv, Europe PMC, NCBI) have an Options switch, "Look up extra signals", on by default.
- **Code previews (1.10.0).** Pointing at a result's "Code" link, or reaching it with the keyboard, sends that repository's name to api.github.com, gitlab.com or huggingface.co, without cookies, and keeps the answer on the device for 7 days. These hosts allow requests from any page, so no permission or host permission changed. "Look up extra signals" turns it off. In the Privacy practices tab nothing new is collected.
- **Promo card (0.7.2).** The settings page and the library page show a dismissible card, on macOS only, that links to purplelink.llc/moderntex/ (a plain link with utm tags; the extension makes no request and sends nothing). The only thing stored is one flag in chrome.storage.local that the card was dismissed. It never appears on Google Scholar pages. No manifest permission or host permission changed. In the Privacy practices tab nothing new is collected; no change is needed.
- **Vitae card (1.8.0).** The popup shows a dismissible card, on macOS only, that links to purplelink.llc/vitae/ (a plain link with utm tags; the extension makes no request and sends nothing). It names Vitae as our own app. The only thing stored is one flag in chrome.storage.local that the card was dismissed. It never appears on Google Scholar pages. No manifest permission or host permission changed. In the Privacy practices tab nothing new is collected; no change is needed.
- **Install and uninstall pages (0.7.1).** The extension opens one getting-started page on purplelink.llc once, on a fresh install, and sets Chrome's uninstall page to a short page there. The extension sends no data and the data-collection answers do not change; the two page visits are counted by the site's first-party, cookieless analytics (docs/install-pages.md). The site's privacy page and the listing text must say the same.
- **Optional AI features (triage cards, Ask my shortlist).** Triage cards run on the device (Chrome's built-in Prompt API) and send nothing. Ask my shortlist, when the user turns it on, sends the user's question and the titles and saved abstract or snippet text of the papers they select to the AI provider they chose (Anthropic, OpenAI or Google Gemini), using an API key they paste in Options. That is user content sent to a third party at the user's request, so in the Privacy practices tab review "Website content" and "User activity" (the selected paper text and question) and the disclosure that it is used only to produce the answer the user asked for and is not sold or used for other purposes. The key is stored in chrome.storage.local only and is sent only to the chosen provider. The provider host (api.anthropic.com, api.openai.com or generativelanguage.googleapis.com) is requested at runtime from the manifest's existing optional host permissions when the user turns the feature on; the required permissions and host permissions did not change, but check that "Host permission justification" still reads accurately. The extension still has no project-run backend and no telemetry.
- **Open in Overleaf and the librarian report (1.0.0).** Overleaf: only when the user clicks "Send to Overleaf" in the LaTeX citation pack, after the full file is shown, the browser posts the chosen papers' titles, authors, years, venues, DOIs, links, tags and abstracts to www.overleaf.com in a new tab; private notes only if the user ticks a box that is off by default. It is a form navigation, not a fetch, so there is no new permission and overleaf.com is not in url-policy.js. Librarian report: the names, institutions and ORCIDs the user types are sent to api.openalex.org when they press "Find authors"; this is user-provided content (people's names) sent to a third party at the user's request, so check that the Privacy practices answers and the privacy policy cover it. Google Scholar is not used for either. Both are unverified against the live services (see the PR).
- **Privacy policy URL.** It must describe the flows above, including the AI provider flow; the README's "A note on the Pro tier" section has the wording.

---

## Release notes for 1.10.0 (paste into the dashboard's "What's new")

New: point at the "Code" link under a result to preview its repository: description, language, stars, license, last push and the top-level files. Click to open it in a new tab. Works with GitHub, GitLab and Hugging Face.

More papers get a "Code" link: the extension now reads repository links in a paper's arXiv abstract and comments.

Fixed: "Code" links appeared on results that have no code.

No permission changed.

## Release notes for 1.9.0 (paste into the dashboard's "What's new")

Updated list: SJR quartiles now come from the 2025 edition of the SCImago Journal Rank. About 7,000 journals have a different quartile than in the 2024 edition, and about 1,500 names are new. A journal that SCImago lists as discontinued has no 2025 quartile, so it shows no SJR badge. Point at a badge to see its year.

If you imported your own SJR file in Options, it stays in use.

No permission changed.

## Release notes for 1.8.0 (paste into the dashboard's "What's new")

New: TSSCI and THCI badges for Taiwan's core journals in the social sciences and humanities, with their tier. The list is published by the Research Institute for the Humanities and Social Sciences and used with its permission. The badges are on by default when your browser is set to Chinese (Taiwan), on scholar.google.com.tw or with Scholar in Traditional Chinese, and available to everyone in Options.

On a Mac, the popup has a card for Vitae, our app for tracking submissions and building a CV. Dismiss it once and it stays away. It never appears on Google Scholar pages.

No permission changed.

## Release notes for 1.7.0 (paste into the dashboard's "What's new")

Better conference and journal matching. Conferences such as CVPR, CHI, ICASSP and ACM Multimedia now show their rank however Google Scholar writes the name. A badge appears only when the list entry is that venue; when it is unclear, nothing is shown.

Updated lists: CCF is now the complete 7th edition (March 2026, 386 conferences and 291 journals), and FT50 is the April 2026 list. New: KCI badges for journals in the Korea Citation Index, on by default when your browser or Scholar is in Korean and available to everyone in Options. Journal names in Korean, Chinese and Japanese are read correctly.

When a rank looks different elsewhere, the badge now explains why, links to the source, and lets you set your own SJR quartile for that journal. Author profiles can mark papers among the 10% most cited of their field, year and type (off by default).

Fixes: authors with surnames such as Ma, Do, Ba, Peng and Meng are no longer cut short. The popup backup now includes collections, saved searches and watched folders. "Clear opened history" also clears remembered searches.

## Release notes for 1.6.0 (paste into the dashboard's "What's new")

A calmer results page. Each result now shows at most two ranking badges, from the lists you pick in Options ("Ranking lists shown on each result"). The rest sit behind a +N button that lists every ranking with its source and year. PDF, Copy Bib, Abstract and More sit in one column at the same place on every row, and citations per year are plain text under them. Related, Coverage check and Dim opened results moved into a Tools menu.

New, all free: results you have not seen before on a search you ran earlier are marked "New" (kept on this device only, with a Hide button). The Review workspace opens where you left off and shows your progress, for example "Screened 18 of 42".

Clearer labels: "Emerging" now reads "Cited more than peers" or "Cited less than peers", compared with the median paper from the same venue and year, and is hidden when the gap is under 10%. In the dark theme, Scholar's author links and [HTML] tags are easier to read.

Pro: the popup shows the plans and a buy button, trials get a reminder 4 days before they end, and installs from before 24 September keep their early features free forever. No permission changed.

## Release notes for 1.5.0 (paste into the dashboard's "What's new")

Pro: the tenure packet is now the Profile report. Page 1 shows key figures, citations and publications per year, and a draft summary you can edit. Set a review period (for example, the year of your appointment) to add figures and tables for those years. Leave out duplicates or items your department would not count, and every computed figure updates. An optional checklist lists every publication to tick off against your CV. The Word download includes the charts and page numbers.

The Narrative panel on a profile is now Summary: three short paragraphs built from figures a committee can check, in first or third person, with a Copy button.

Fixes: a publication whose venue could not be read was left out of the profile's counts and h-index, and the solo/first/middle/last bar undercounted middle-author papers. Venue matching and the top-2% panel load faster. No permission changed.

## Release notes for 1.4.0 (paste into the dashboard's "What's new")

New, all free:
- Search coverage check: paste papers you already know are relevant and see which ones your Scholar search finds, and at what rank.
- Library integrity check: checks every saved paper against Crossref retraction and correction notices, with a dated report. Retracted papers are labelled in the library.
- Search string translator: write your concept blocks once and copy Scholar, PubMed, Scopus and Web of Science versions, with warnings.
- Seen markers: results you opened, saved or screened are marked, with an optional dim for opened ones.

Calmer pages: each result shows PDF, Copy Bib, Abstract and citations per year, with the rest in a More menu. Library cards work the same way. Filter and Coverage check close each other, and tips sit inline instead of floating over results. Options shows settings first.

Fixes: coverage ranks on page 2 and later, the PDF button counts as opening a result, and many smaller fixes. No permission changed.

## Release notes for 1.3.1 (paste into the dashboard's "What's new")

Fixed: on the first page loaded after the browser started, some results could keep a partial badge (for example only a
Norwegian level) until you reloaded. Every result now updates once the journal lists are ready, including rows lower
on the page. No permission changed.

## Release notes for 1.3.0 (paste into the dashboard's "What's new")

Fixed: the Q1, Q2 and impact factor badges could be missing after you searched or filtered on Google Scholar,
especially on the first page loaded after the browser started. They now appear as soon as the journal lists are ready.
The impact factor and quartile popovers now say the values come from a yearly published list, not live data, and the
edition is named in the source table. No permission changed.

## Release notes for 1.2.0 (paste into the dashboard's "What's new")

New on author profiles: a Career citation rank panel shows where the researcher ranks in their sub-field in the
Ioannidis citation dataset (Elsevier, version 9), with the self-citation share, and lets you pick the right person when
several share a name. Venue badge popovers now show the list, edition and subject category of the match, with a Wrong
match? link to report it. An Add to list chip adds an unmatched venue to your own list. Copy Bib offers Fix authors
when Crossref lists authors that Scholar's BibTeX dropped. Clearer open access wording, a robot-check notice that says
what is paused and for how long, and a saved Light or Dark theme now always wins. Options lists where the built-in
badges come from.

## Release notes for 1.1.4 (paste into the dashboard's "What's new")

Tidier page layout: the OpenAlex API key tip is now a small card in the corner instead of a banner that pushed Google
Scholar's page aside, the Filter bar sits above the results instead of floating over them, and the Look up lineage
button on author profiles is a normal size.

## Release notes for 1.1.3 (paste into the dashboard's "What's new")

Faster Look up lineage on author profiles: the advisor-student match now answers in a fraction of a second instead
of 2 to 3 seconds, with the same matches as before.

For Chrome, where 1.1.2 was still in review: add the 1.1.2 line below.

## Release notes for 1.1.2 (paste into the dashboard's "What's new")

Faster journal badges: each venue on a results page is looked up about 12 times faster, with the same badges as before.

## Release notes for 1.1.1 (paste into the dashboard's "What's new")

Fixes. Journals whose name begins like another journal's (Acta Informatica Medica and Acta Informatica, Information Systems and Information Systems Research) no longer show that other journal's impact factor, rank, h5 or FT50 badge. Workshops, cut-off venue names, longer titles and ICCV no longer take another venue's rank. The Updated badge now marks the corrected or retracted paper, not the correction notice. FWCI is OpenAlex's own figure for each work, so it is no longer capped at 2.0. A paper without a DOI is matched to an OpenAlex work only when the titles match, not on year and author alone. Exports and downloads (CSV, BibTeX, RIS, the citation graph image, library exports) no longer get cancelled in Firefox.

For Firefox and Edge, which did not get 1.1.0, paste the 1.1.0 notes below first and then these.

## Release notes for 1.1.0 (paste into the dashboard's "What's new")

Fewer requests to Google Scholar: opening an author profile no longer presses "Show more" by itself (stats cover the papers on screen, and "Load all for full stats" loads the rest), and the Emerging score no longer reads neighbouring Scholar pages in the background. Compare authors needs 5 requests instead of 25, and every feature that asks Scholar for more pages stops and waits 15 minutes after a "not a robot" check. Two switches in Options bring the old automatic loading back.

New: a DOI button on results whose own links or snippet contain a DOI copies it (Scholar does not show DOIs), and "Copy DOIs" in the filter bar copies every DOI on the page. Also: downloaded PDFs get their author-year-title file names again, results pages do about 80 ms less work, reading-queue BibTeX keeps each paper's link, the retraction list is refreshed (64,385 DOIs) and wrongly flags far fewer papers, ABDC badges use the 2025 list (111 journals moved up, 27 down), citation counts and velocity work when Scholar is set to another language, BibTeX exports escape the characters that stop a LaTeX build, the citation graph's BibTeX, CSV and RIS downloads have proper line breaks again, BibTeX imports keep accented names (Müller, Peña), and article pages on Scholar profiles get journal badges, full-metadata BibTeX, RIS and Save, plain numbers for the citation chart and the owner's author position, all free, the review workspace logs each Scholar search you add results from (query, date, page address, counts) next to database imports, and text contrast meets WCAG AA in light and dark mode.

For Firefox (AMO "Release notes"), leave out the PDF file-name sentence: Firefox has no API for suggesting a download name, so the Firefox build drops that feature. The text is in output/firefox-store/release-notes.txt.

## Release notes for 1.0.2 (paste into the dashboard's "What's new")

The store name is now "Scholar Utility Belt for Google Scholar". Nothing else changed.

## Release notes for 1.0.1 (paste into the dashboard's "What's new")

After you have used the extension on Google Scholar on a few different days, the popup, Options and Library pages show a small card asking whether you would rate it on the Chrome Web Store, with "Not now" and "Don't ask again". It never appears on Google Scholar pages, and the extension sends nothing: the day count stays in your browser.

## Release notes for 1.0.0 (paste into the dashboard's "What's new")

Free: your own journal list (upload a CSV of venues and tier labels); Scholar's Quick read link stays visible and has a results filter; library and popup imports now merge instead of overwriting, with a backup and undo; BibTeX export writes the right entry type with venue, tags and abstract; an Options switch for the extra per-result lookups; the CatalyzeX Code badge is removed (it sent result titles to catalyzex.com); the advisor and student dataset loads only when you ask; fixes for lost saves, a freeze in the bibliography checker and a sort loop.

Pro (14-day free trial, purchase or App Pass, for everyone): reference import (RIS, BibTeX, PubMed .nbib) with a search log, risk-of-bias grid with JBI-style checklists, screening agreement and evidence matrix, review snapshots; claim-evidence chips, reproducibility signals and reading order; Zotero, Obsidian, LaTeX (with Open in Overleaf) and Word exports; collection packets, similar papers and duplicates, watch lists; bibliography checker; tenure packet; librarian report from OpenAlex; optional AI (on-device triage card, and Ask my shortlist with your own API key).
