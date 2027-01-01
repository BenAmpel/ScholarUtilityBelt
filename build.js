#!/usr/bin/env node
/**
 * Build script for Scholar Utility Belt
 *
 * Minifies all content scripts and their dynamically-loaded modules into dist/.
 * The manifest.json points at dist/ so Chrome loads the minified files.
 *
 * Usage:
 *   node build.js          — one-shot build
 *   node build.js --watch  — rebuild on every save (reload extension manually after each)
 */

const path = require('path');
const { mkdirSync } = require('fs');
const { execFileSync, spawn } = require('child_process');

const ESBUILD = path.join(__dirname, 'node_modules/.bin/esbuild');
const WATCH = process.argv.includes('--watch');

// Generate manifest.json from template
try {
  require('./scripts/build_manifest.js');
} catch (e) {
  console.error('  ✗ manifest generation failed:', e.message);
  process.exit(1);
}

// Ensure output directories exist
mkdirSync(path.join(__dirname, 'dist/content'), { recursive: true });
mkdirSync(path.join(__dirname, 'dist/common'), { recursive: true });
mkdirSync(path.join(__dirname, 'dist/popup'), { recursive: true });

const TARGETS = [
  // ── Injected content scripts ─────────────────────────────────────────────────
  {
    label: 'content.js',
    args: ['src/content/content.js', '--bundle=false', '--minify', '--outfile=dist/content/content.js', '--log-level=warning'],
  },
  {
    label: 'content.css',
    args: ['src/content/content.css', '--bundle=false', '--minify', '--outfile=dist/content/content.css', '--log-level=warning'],
  },
  {
    label: 'content-early.js',
    args: ['src/content/content-early.js', '--bundle=false', '--minify', '--outfile=dist/content/content-early.js', '--log-level=warning'],
  },

  // ── Popup (bundled — storage.js import resolved at build time) ──────────────
  {
    label: 'popup/popup.js',
    args: ['src/popup/popup.js', '--bundle=true', '--format=esm', '--minify', '--outfile=dist/popup/popup.js', '--log-level=warning'],
  },

  // ── Dynamically-loaded modules (web_accessible_resources) ───────────────────
  // These are fetched at runtime via chrome.runtime.getURL(); minifying them
  // reduces the bytes Chrome must parse on startup and on lazy-load.
  {
    label: 'common/storage.js',
    args: ['src/common/storage.js', '--bundle=false', '--minify', '--outfile=dist/common/storage.js', '--log-level=warning'],
  },
  {
    label: 'common/scholar-links.js',
    args: ['src/common/scholar-links.js', '--bundle=false', '--minify', '--outfile=dist/common/scholar-links.js', '--log-level=warning'],
  },
  {
    label: 'common/custom-venues.js',
    args: ['src/common/custom-venues.js', '--bundle=false', '--minify', '--outfile=dist/common/custom-venues.js', '--log-level=warning'],
  },
  {
    label: 'common/gzip-fetch.js',
    args: ['src/common/gzip-fetch.js', '--bundle=false', '--minify', '--outfile=dist/common/gzip-fetch.js', '--log-level=warning'],
  },
  {
    label: 'common/reference-import.js',
    args: ['src/common/reference-import.js', '--bundle=false', '--minify', '--outfile=dist/common/reference-import.js', '--log-level=warning'],
  },
  {
    label: 'common/rob.js',
    args: ['src/common/rob.js', '--bundle=false', '--minify', '--outfile=dist/common/rob.js', '--log-level=warning'],
  },
  {
    label: 'common/screening-agreement.js',
    args: ['src/common/screening-agreement.js', '--bundle=false', '--minify', '--outfile=dist/common/screening-agreement.js', '--log-level=warning'],
  },
  {
    label: 'common/evidence-matrix.js',
    args: ['src/common/evidence-matrix.js', '--bundle=false', '--minify', '--outfile=dist/common/evidence-matrix.js', '--log-level=warning'],
  },
  {
    label: 'common/review-snapshots.js',
    args: ['src/common/review-snapshots.js', '--bundle=false', '--minify', '--outfile=dist/common/review-snapshots.js', '--log-level=warning'],
  },
  {
    // Imported by content.js: the genealogy name search behind Look up lineage.
    label: 'common/genealogy-search.js',
    args: ['src/common/genealogy-search.js', '--bundle=false', '--minify', '--outfile=dist/common/genealogy-search.js', '--log-level=warning'],
  },
  {
    // Imported by content.js: opened, saved and screened markers on result rows.
    label: 'common/seen-markers.js',
    args: ['src/common/seen-markers.js', '--bundle=false', '--minify', '--outfile=dist/common/seen-markers.js', '--log-level=warning'],
  },
  {
    // Imported by content.js: which ranking badges a result row shows inline and which go in its popover.
    label: 'common/badge-prefs.js',
    args: ['src/common/badge-prefs.js', '--bundle=false', '--minify', '--outfile=dist/common/badge-prefs.js', '--log-level=warning'],
  },
  {
    // Imported by content.js: OpenAlex title matching and the FWCI summary.
    label: 'common/openalex-match.js',
    args: ['src/common/openalex-match.js', '--bundle=false', '--minify', '--outfile=dist/common/openalex-match.js', '--log-level=warning'],
  },
  {
    // "View article" pages: loaded only there.
    label: 'common/article-page.js',
    args: ['src/common/article-page.js', '--bundle=false', '--minify', '--outfile=dist/common/article-page.js', '--log-level=warning'],
  },
  {
    // Imported by article-page.js (RIS).
    label: 'common/zotero-export.js',
    args: ['src/common/zotero-export.js', '--bundle=false', '--minify', '--outfile=dist/common/zotero-export.js', '--log-level=warning'],
  },
  {
    // Imported by zotero-export.js.
    label: 'common/export-model.js',
    args: ['src/common/export-model.js', '--bundle=false', '--minify', '--outfile=dist/common/export-model.js', '--log-level=warning'],
  },
  {
    // Imported by the review workspace (BibTeX export of included papers).
    label: 'common/bibtex.js',
    args: ['src/common/bibtex.js', '--bundle=false', '--minify', '--outfile=dist/common/bibtex.js', '--log-level=warning'],
  },
  {
    label: 'common/claim-signals.js',
    args: ['src/common/claim-signals.js', '--bundle=false', '--minify', '--outfile=dist/common/claim-signals.js', '--log-level=warning'],
  },
  {
    label: 'common/code-repo.js',
    args: ['src/common/code-repo.js', '--bundle=false', '--minify', '--outfile=dist/common/code-repo.js', '--log-level=warning'],
  },
  {
    // The same file as a global for the classic service worker, which makes the preview requests.
    label: 'common/code-repo.sw.js',
    args: ['src/common/code-repo.js', '--bundle=true', '--format=iife', '--global-name=SUCodeRepo', '--minify', '--outfile=dist/common/code-repo.sw.js', '--log-level=warning'],
  },
  {
    label: 'content/code-card.js',
    args: ['src/content/code-card.js', '--bundle=false', '--minify', '--outfile=dist/content/code-card.js', '--log-level=warning'],
  },
  {
    label: 'common/repro-signals.js',
    args: ['src/common/repro-signals.js', '--bundle=false', '--minify', '--outfile=dist/common/repro-signals.js', '--log-level=warning'],
  },
  {
    label: 'common/reading-order.js',
    args: ['src/common/reading-order.js', '--bundle=false', '--minify', '--outfile=dist/common/reading-order.js', '--log-level=warning'],
  },
  {
    label: 'common/pro-prompt.js',
    args: ['src/common/pro-prompt.js', '--bundle=false', '--minify', '--outfile=dist/common/pro-prompt.js', '--log-level=warning'],
  },
  {
    label: 'common/reload-banner.js',
    args: ['src/common/reload-banner.js', '--bundle=false', '--minify', '--outfile=dist/common/reload-banner.js', '--log-level=warning'],
  },
  {
    label: 'common/rating-prompt.js',
    args: ['src/common/rating-prompt.js', '--bundle=false', '--minify', '--outfile=dist/common/rating-prompt.js', '--log-level=warning'],
  },
  {
    label: 'common/conference-match.js',
    args: ['src/common/conference-match.js', '--bundle=false', '--minify', '--outfile=dist/common/conference-match.js', '--log-level=warning'],
  },
  {
    label: 'common/kci.js',
    args: ['src/common/kci.js', '--bundle=false', '--minify', '--outfile=dist/common/kci.js', '--log-level=warning'],
  },
  {
    label: 'common/tssci.js',
    args: ['src/common/tssci.js', '--bundle=false', '--minify', '--outfile=dist/common/tssci.js', '--log-level=warning'],
  },
  {
    label: 'common/quality.js',
    args: ['src/common/quality.js', '--bundle=false', '--minify', '--outfile=dist/common/quality.js', '--log-level=warning'],
  },
  {
    label: 'common/entitlement.js',
    args: ['src/common/entitlement.js', '--bundle=false', '--minify', '--outfile=dist/common/entitlement.js', '--log-level=warning'],
  },
  {
    label: 'common/coverage-check.js',
    args: ['src/common/coverage-check.js', '--bundle=false', '--minify', '--outfile=dist/common/coverage-check.js', '--log-level=warning'],
  },
  {
    label: 'common/library-merge.js',
    args: ['src/common/library-merge.js', '--bundle=false', '--minify', '--outfile=dist/common/library-merge.js', '--log-level=warning'],
  },
  {
    label: 'common/library-packet.js',
    args: ['src/common/library-packet.js', '--bundle=false', '--minify', '--outfile=dist/common/library-packet.js', '--log-level=warning'],
  },
  {
    label: 'common/similarity.js',
    args: ['src/common/similarity.js', '--bundle=false', '--minify', '--outfile=dist/common/similarity.js', '--log-level=warning'],
  },
  {
    label: 'common/watchlist.js',
    args: ['src/common/watchlist.js', '--bundle=false', '--minify', '--outfile=dist/common/watchlist.js', '--log-level=warning'],
  },
  {
    label: 'common/watchlist-runner.js',
    args: ['src/common/watchlist-runner.js', '--bundle=false', '--minify', '--outfile=dist/common/watchlist-runner.js', '--log-level=warning'],
  },
  {
    // Same source, built as a global for the classic (non-module) service
    // worker: dynamic import() is disallowed in ServiceWorkerGlobalScope
    // per the HTML spec, so sw.js loads this via importScripts() instead.
    label: 'common/entitlement.sw.js',
    args: ['src/common/entitlement.js', '--bundle=true', '--format=iife', '--global-name=SUEntitlement', '--minify', '--outfile=dist/common/entitlement.sw.js', '--log-level=warning'],
  },
  {
    // Which URLs and callers the service worker will act for, as a global (same reason as above).
    label: 'common/url-policy.sw.js',
    args: ['src/common/url-policy.js', '--bundle=true', '--format=iife', '--global-name=SUUrlPolicy', '--minify', '--outfile=dist/common/url-policy.sw.js', '--log-level=warning'],
  },
  {
    // The install and uninstall page URLs, as a global for the classic service worker (same reason as above).
    label: 'common/install-pages.sw.js',
    args: ['src/common/install-pages.js', '--bundle=true', '--format=iife', '--global-name=SUInstallPages', '--minify', '--outfile=dist/common/install-pages.sw.js', '--log-level=warning'],
  },
  {
    // Official App Pass SDK (@chrome-stats/app-pass-sdk, pinned in package.json),
    // bundled as a global for the classic service worker, same reason as above.
    label: 'common/apppass.sw.js',
    args: ['src/common/apppass.js', '--bundle=true', '--format=iife', '--global-name=SUAppPass', '--minify', '--outfile=dist/common/apppass.sw.js', '--log-level=warning'],
  },
  {
    // Structured triage card helpers, loaded by content.js with import().
    label: 'common/triage-verify.js',
    args: ['src/common/triage-verify.js', '--bundle=false', '--minify', '--outfile=dist/common/triage-verify.js', '--log-level=warning'],
  },
  {
    // "Ask my shortlist" provider adapters and verifier as a global for the classic service worker (same reason as above).
    label: 'common/ask-sw.js',
    args: ['src/common/ask-sw.js', '--bundle=true', '--format=iife', '--global-name=SUAsk', '--minify', '--outfile=dist/common/ask-sw.js', '--log-level=warning'],
  },
  {
    // Third-party library — not minified, so the shipped bytes match what was audited.
    label: 'common/extpay.js',
    args: ['src/common/extpay.js', '--bundle=false', '--minify=false', '--outfile=dist/common/extpay.js', '--log-level=warning'],
  },
  {
    label: 'content/dom-cache.js',
    args: ['src/content/dom-cache.js', '--bundle=false', '--minify', '--outfile=dist/content/dom-cache.js', '--log-level=warning'],
  },
  {
    label: 'content/genealogy-lineage.js',
    args: ['src/content/genealogy-lineage.js', '--bundle=false', '--minify', '--outfile=dist/content/genealogy-lineage.js', '--log-level=warning'],
  },
  {
    label: 'content/review-workspace.js',
    args: ['src/content/review-workspace.js', '--bundle=false', '--minify', '--outfile=dist/content/review-workspace.js', '--log-level=warning'],
  },
  {
    // "New since your last visit" markers on result rows; content.js imports it with seen-markers.js.
    label: 'content/new-since.js',
    args: ['src/content/new-since.js', '--bundle=false', '--minify', '--outfile=dist/content/new-since.js', '--log-level=warning'],
  },
  {
    label: 'content/new-since.css',
    args: ['src/content/new-since.css', '--bundle=false', '--minify', '--outfile=dist/content/new-since.css', '--log-level=warning'],
  },
  {
    // Imported by content/new-since.js: the per-search memory and its rules.
    label: 'common/query-memory.js',
    args: ['src/common/query-memory.js', '--bundle=false', '--minify', '--outfile=dist/common/query-memory.js', '--log-level=warning'],
  },
  {
    label: 'content/signals-ui.js',
    args: ['src/content/signals-ui.js', '--bundle=false', '--minify', '--outfile=dist/content/signals-ui.js', '--log-level=warning'],
  },
  {
    label: 'content/content-author.js',
    // Bundled: it carries the research summary (src/common/research-summary.js) for the Narrative panel, so
    // content.js needs no new web-accessible file.
    args: ['src/content/content-author.js', '--bundle=true', '--format=esm', '--minify', '--outfile=dist/content/content-author.js', '--log-level=warning'],
  },
  {
    label: 'content/data-loader.js',
    args: ['src/content/data-loader.js', '--bundle=true', '--format=esm', '--minify', '--outfile=dist/content/data-loader.js', '--log-level=warning'],
  },
  {
    label: 'content/coverage-check.js',
    args: ['src/content/coverage-check.js', '--bundle=true', '--format=esm', '--minify', '--outfile=dist/content/coverage-check.js', '--log-level=warning'],
  },
  {
    label: 'content/top2pct.js',
    args: ['src/content/top2pct.js', '--bundle=true', '--format=esm', '--minify', '--outfile=dist/content/top2pct.js', '--log-level=warning'],
  },
  {
    label: 'content/top2pct-core.js',
    args: ['src/content/top2pct-core.js', '--bundle=false', '--minify', '--outfile=dist/content/top2pct-core.js', '--log-level=warning'],
  },
  {
    label: 'content/trend-tracker.js',
    args: ['src/content/trend-tracker.js', '--bundle=true', '--format=esm', '--minify', '--outfile=dist/content/trend-tracker.js', '--log-level=warning'],
  },
  {
    label: 'content/trend-methods.js',
    args: ['src/content/trend-methods.js', '--bundle=false', '--minify', '--outfile=dist/content/trend-methods.js', '--log-level=warning'],
  },
];

function formatBytes(n) {
  return n >= 1024 ? (n / 1024).toFixed(1) + ' KB' : n + ' B';
}

function fileSize(p) {
  try { return require('fs').statSync(p).size; } catch { return 0; }
}

if (!WATCH) {
  // ── One-shot build ──────────────────────────────────────────────────────────
  console.log('\nBuilding Scholar Utility Belt...\n');
  let ok = true;

  for (const { label, args } of TARGETS) {
    const src = args[0];
    const outfile = args.find(a => a.startsWith('--outfile=')).split('=')[1];
    const before = fileSize(src);
    try {
      execFileSync(ESBUILD, args, { cwd: __dirname, stdio: ['ignore', 'pipe', 'inherit'] });
      const after = fileSize(outfile);
      const pct = Math.round((1 - after / before) * 100);
      console.log(`  ✓ ${label.padEnd(24)} ${formatBytes(before).padStart(8)} → ${formatBytes(after).padStart(8)}  (−${pct}%)`);
    } catch (e) {
      console.error(`  ✗ ${label} failed${e.stderr ? ': ' + e.stderr.toString().trim() : ''}`);
      ok = false;
    }
  }

  if (ok) {
    console.log('\n  ✅ dist/ ready. Reload the extension at chrome://extensions.\n');
  } else {
    process.exit(1);
  }

} else {
  // ── Watch mode ──────────────────────────────────────────────────────────────
  console.log('\nWatching src/ for changes...');
  console.log('Reload the extension at chrome://extensions after each rebuild.\n');

  for (const { label, args } of TARGETS) {
    const proc = spawn(ESBUILD, [...args, '--watch', '--sourcemap=inline'], {
      cwd: __dirname,
      stdio: 'inherit',
    });
    proc.on('error', err => console.error(`${label}: ${err.message}`));
  }
}
