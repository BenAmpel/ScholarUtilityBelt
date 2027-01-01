(async () => {
  // Content scripts are loaded as classic scripts in many Chrome setups.
  // Use dynamic import() with chrome.runtime.getURL so we can share modules.
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  const CLS_BTN_SEC = "su-graph-btn su-graph-btn-secondary";
  const CLS_METRIC = "su-stat-item su-stat-item-with-tooltip su-metrics-row";
  let modulesLoaded = false;
  let addHiddenAuthor;
  let runWithSlotClaim;
  let addPdfMetadata;
  let addHiddenPaper;
  let addHiddenVenue;
  let addToReadingQueue;
  let batchGetStorage;
  let clearReadingQueue;
  let csvToTags;
  let getAuthorHIndexSnapshots;
  let getCitationSnapshots;
  let citationSpikeDecision;
  let getCustomVenueList;
  let setCustomVenueList;
  let getExternalSignalCache;
  let getHiddenAuthors;
  let getHiddenPapers;
  let getHiddenVenues;
  let getLocalCohortCache;
  let getPageVisitCache;
  let getQualityJcrIndex;
  let getQualityQuartilesIndex;
  let getReadingQueue;
  let getSavedPapers;
  let onContextInvalidated;
  let isDue;
  let getSettings;
  let removePaper;
  let setAuthorHIndexSnapshot;
  let setExternalSignalCache;
  let setLocalCohortCache;
  let setSettings;
  let setCitationSnapshot;
  let setCitationSpikeBaseline;
  let setTrajectoryVenueExpectedCache;
  let setPageVisitCacheEntry;
  let getStorageMapEntry;
  let setStorageMapEntry;
  let getStorageMap;
  let setStorageMap;
  let removeStorageKeys;
  let setStorageValue;
  let getStorageValue;
  let uniqTags;
  let upsertPaper;
  let DEFAULT_SETTINGS;
  let compileQualityIndex;
  let makeBadgePopoverAccessible;
  let extractVenueFromAuthorsVenue;
  let isPreprintVenue;
  let normalizeVenueName;
  let legacyVenueKey;
  let normalizeVhbRank;
  let qualityBadgesForVenue;
  let customBadgeForVenue;
  let kciBadgeForVenue;
  let kciEnabled;
  let loadKciIndex;
  let tssciBadgeForVenue;
  let tssciEnabled;
  let loadTssciIndex;
  let renderBadgeExplanation;
  let listWithEdition;
  let renderWrongMatchLink;
  let renderRankDiffers;
  let renderRowChoices;
  let quartileCorrection;
  let badgeLabel;
  let setQuartileRow;
  let removeQuartileRow;
  let updateSettings;
  let compileCustomVenueIndex;
  let addVenueToStoredList;
  let buildAddToListControl;
  let customListLabels;
  let shouldOfferAddToList;
  let pickOpenAlexWork;
  let buildNameSearch;
  let findNameIndices;
  let summarizeFwci;
  let pickOpenAlexAuthor;
  let cleanProfileName;
  let topDecileWorks;
  let topDecileForPapers;
  let getCachedElement;
  let getCachedElements;
  let splitTextByRegexes;
  let createDeferredSweep;
  let isOnlyOwnTooltipMutation;
  let loadEraAndNorwegian;
  let loadH5Index;
  let loadVhbIndex;
  let loadImpactIndex;
  let loadRetractionBloom;
  let bloomHasDoi;
  let checkRetractionStatus;
  let loadTorturedPhrases;
  let trendTracker_initTrendPanel;
  let trendTracker_destroyTrendPanel;
  let getEntitlementStatus;
  let canUseFeature;
  // Pro signals (claim chips, reproducibility signals, reading order). Loaded in
  // loadSignalsModules(); null/empty means "not available", and rows render without them.
  let signalsUi = null;
  let reproSignalsMod = null;
  let signalsAllowed = {};
  // The "Code" link: dist/common/code-repo.js (which links are repositories) and dist/content/code-card.js (its preview
  // card). null if they failed to load; the link then works as a plain link.
  let codeRepoMod = null;
  let codeCardMod = null;
  let triageMod = null; // dist/common/triage-verify.js, loaded on first use
  let newSinceMod = null; // dist/content/new-since.js: "New since your last visit" markers
  let seenMod = null; // dist/common/seen-markers.js, loaded with the other shared modules
  // dist/common/badge-prefs.js: which ranking lists show on a row, badge source lines and the Emerging wording.
  // null if it failed to load; rows then show every badge and leave Emerging out.
  let badgePrefsMod = null;
  let withStorageLock = null;
  let trialDays = 14; // overwritten with entitlement.TRIAL_DAYS once the module loads
  let cachedEntitlement = null;
  // Quick read links share the file column with [PDF]; until the module loads, fall back to Google's class.
  let isQuickReadLink = (a) => !!(a && a.classList && a.classList.contains("gs_or_aia"));
  let classifyScholarResponse = () => null;
  let scholarCooldownLeft = ({ until, now }) => Math.max(0, Number(until || 0) - Number(now || 0));
  // Cooldown notice helpers (scholar-links.js, reload-banner.js); null until the modules load, then the notice shows.
  let scholarCooldownNotice = null;
  let clearScholarCooldown = null;
  let fetchExternalBody = null;
  let cooldownNoticeUi = null;
  let findResultDoi = () => null;
  // Until scholar-links.js loads, row links are read the old English-only way.
  let scholarRowLinkKind = () => null;
  // Open-access badge (scholar-links.js); no badge until the module loads.
  let unpaywallBadge = () => null;
  let citedByCount = (t) => { const m = String(t || "").match(/Cited by\s+([\d,]+)/i); return m ? parseInt(m[1].replace(/,/g, ""), 10) : null; };
  let safeHref = (u) => (/^https?:\/\//i.test(String(u ?? "").trim()) ? String(u).trim() : "");
  let firstFileColumnLink = (anchors) => Array.from(anchors || []).find((a) => !isQuickReadLink(a)) || null;
  // Resolves with `fallback` if the promise is slow or fails. Entitlement lookups can wait on
  // ExtensionPay's server, which has no timeout of its own; page boot must not wait on it.
  function withTimeout(promise, ms, fallback) {
    return new Promise((resolve) => {
      const timer = setTimeout(() => resolve(fallback), ms);
      Promise.resolve(promise).then(
        (value) => { clearTimeout(timer); resolve(value); },
        () => { clearTimeout(timer); resolve(fallback); }
      );
    });
  }
  const ENTITLEMENT_BOOT_TIMEOUT_MS = 3000;
  async function refreshEntitlementCache() {
    // On a timeout the cache stays as it was (empty on first load): this page treats the user as
    // free for now rather than holding up every free feature. The next lookup updates it.
    cachedEntitlement = await withTimeout(getEntitlementStatus(), ENTITLEMENT_BOOT_TIMEOUT_MS, cachedEntitlement);
    return cachedEntitlement;
  }
  async function importModuleWithRetry(path, attempts = 2) {
    let lastError = null;
    for (let i = 0; i < attempts; i++) {
      try {
        return await import(chrome.runtime.getURL(path));
      } catch (e) {
        lastError = e;
        if (i < attempts - 1) await sleep(120 * (i + 1));
      }
    }
    throw lastError;
  }
  // Every click that would lead to the payment page goes through this dialog first
  // ("This is a Pro feature ..."), so nobody lands on a checkout without being told why.
  function promptPro(opts) {
    importModuleWithRetry("dist/common/pro-prompt.js")
      .then((m) => m.showProPrompt(opts || {}))
      .catch(() => chrome.runtime.sendMessage({ action: "openUpsellModal" }));
  }
  async function ensureModulesLoaded() {
    if (modulesLoaded) return;
    // Load all three modules in parallel instead of sequentially (Option C)
    const [storage, quality, domCache, dataLoader, entitlement, scholarLinks, customVenues, reloadBanner, openalexMatch, genealogySearch, seenMarkers, newSince, kci, tssci] = await Promise.all([
      importModuleWithRetry("dist/common/storage.js"),
      importModuleWithRetry("dist/common/quality.js"),
      importModuleWithRetry("dist/content/dom-cache.js"),
      importModuleWithRetry("dist/content/data-loader.js"),
      importModuleWithRetry("dist/common/entitlement.js"),
      importModuleWithRetry("dist/common/scholar-links.js"),
      importModuleWithRetry("dist/common/custom-venues.js"),
      // Loaded now, not on demand: after an extension update new imports no longer work.
      importModuleWithRetry("dist/common/reload-banner.js"),
      importModuleWithRetry("dist/common/openalex-match.js"),
      importModuleWithRetry("dist/common/genealogy-search.js"),
      importModuleWithRetry("dist/common/seen-markers.js"),
      importModuleWithRetry("dist/content/new-since.js"),
      importModuleWithRetry("dist/common/kci.js"),
      importModuleWithRetry("dist/common/tssci.js"),
    ]);
    ({ kciBadgeForVenue, kciEnabled } = kci);
    ({ tssciBadgeForVenue, tssciEnabled } = tssci);
    seenMod = seenMarkers;
    newSinceMod = newSince;
    ({ compileCustomVenueIndex, addVenueToStoredList, buildAddToListControl, customListLabels, shouldOfferAddToList } = customVenues);
    ({ pickOpenAlexWork, summarizeFwci, pickOpenAlexAuthor, cleanProfileName, topDecileWorks, topDecileForPapers } = openalexMatch);
    ({ buildNameSearch, findNameIndices } = genealogySearch);
    ({ isQuickReadLink, firstFileColumnLink, classifyScholarResponse, scholarCooldownLeft, findResultDoi, safeHref, scholarRowLinkKind, citedByCount, scholarCooldownNotice, clearScholarCooldown, unpaywallBadge, fetchExternalBody } = scholarLinks);
    cooldownNoticeUi = reloadBanner;
    ({
      addHiddenAuthor,
      runWithSlotClaim,
      addPdfMetadata,
      addHiddenPaper,
      addHiddenVenue,
      addToReadingQueue,
      batchGetStorage,
      clearReadingQueue,
      csvToTags,
      getAuthorHIndexSnapshots,
      getCitationSnapshots,
      getCustomVenueList,
      getExternalSignalCache,
      getHiddenAuthors,
      getHiddenPapers,
      getHiddenVenues,
      getLocalCohortCache,
      getPageVisitCache,
      getQualityJcrIndex,
      getQualityQuartilesIndex,
      getReadingQueue,
      getSavedPapers,
      onContextInvalidated,
      isDue,
      getSettings,
      removePaper,
      setAuthorHIndexSnapshot,
      setExternalSignalCache,
      setLocalCohortCache,
      setSettings,
      setCitationSnapshot,
      setCitationSpikeBaseline,
      setCustomVenueList,
      setTrajectoryVenueExpectedCache,
      setPageVisitCacheEntry,
      getStorageMapEntry,
      setStorageMapEntry,
      getStorageMap,
      setStorageMap,
      removeStorageKeys,
      setStorageValue,
      getStorageValue,
      uniqTags,
      upsertPaper,
      withStorageLock,
      updateSettings,
      DEFAULT_SETTINGS
    } = storage);
    // Tell the user once when this tab can no longer save because the extension was updated.
    onContextInvalidated(() => reloadBanner.showReloadBanner());
    ({
      compileQualityIndex,
      extractVenueFromAuthorsVenue,
      isPreprintVenue,
      normalizeVenueName,
      legacyVenueKey,
      normalizeVhbRank,
      qualityBadgesForVenue,
      makeBadgePopoverAccessible,
      customBadgeForVenue,
      renderBadgeExplanation,
      renderWrongMatchLink,
      renderRankDiffers,
      renderRowChoices,
      quartileCorrection,
      badgeLabel,
      setQuartileRow,
      removeQuartileRow,
      listWithEdition,
      citationSpikeDecision
    } = quality);
    ({ getCachedElement, getCachedElements, splitTextByRegexes, createDeferredSweep, isOnlyOwnTooltipMutation } = domCache);
    ({
      loadEraAndNorwegian,
      loadH5Index,
      loadVhbIndex,
      loadImpactIndex,
      loadKciIndex,
      loadTssciIndex,
      loadRetractionBloom,
      bloomHasDoi,
      checkRetractionStatus,
      loadTorturedPhrases
    } = dataLoader);
    ({ getEntitlementStatus, canUseFeature } = entitlement);
    if (Number.isFinite(entitlement.TRIAL_DAYS)) trialDays = entitlement.TRIAL_DAYS;
    // Independent of each other, so run together instead of one after the other.
    await Promise.all([refreshEntitlementCache(), loadSignalsModules(), loadBadgePrefs(), loadCodeCard()]);
    modulesLoaded = true;
    // Count today as a day of use for the rating card on the extension's own pages. Local only, once a day.
    importModuleWithRetry("dist/common/rating-prompt.js").then((m) => m.recordActiveDay()).catch(() => {});
  }
  /**
   * Load the signals modules and look up which new Pro features this user may use.
   * Never throws: on any failure the features stay off and the page works as before.
   */
  async function loadSignalsModules() {
    try {
      [signalsUi, reproSignalsMod] = await Promise.all([
        importModuleWithRetry("dist/content/signals-ui.js"),
        importModuleWithRetry("dist/common/repro-signals.js")
      ]);
      await refreshSignalsAllowed();
    } catch (e) {
      console.warn("[SU] signals modules unavailable", e);
      signalsUi = null;
      signalsAllowed = {};
    }
  }
  async function loadBadgePrefs() {
    try {
      badgePrefsMod = await importModuleWithRetry("dist/common/badge-prefs.js");
    } catch (e) {
      console.warn("[SU] badge preferences unavailable", e);
      badgePrefsMod = null;
    }
  }
  async function loadCodeCard() {
    try {
      [codeRepoMod, codeCardMod] = await Promise.all([
        importModuleWithRetry("dist/common/code-repo.js"),
        importModuleWithRetry("dist/content/code-card.js")
      ]);
    } catch (e) {
      console.warn("[SU] code preview unavailable", e);
    }
  }
  async function refreshSignalsAllowed() {
    const ids = ["claimEvidenceChips", "reproSignals", "readingOrder"];
    try {
      const ent = await withTimeout(getEntitlementStatus({ needPurchased: true }), ENTITLEMENT_BOOT_TIMEOUT_MS, null);
      // No answer in time: the signals stay off for this page load rather than guessing.
      signalsAllowed = ent ? Object.fromEntries(ids.map((id) => [id, !!canUseFeature(id, ent)])) : {};
    } catch {
      signalsAllowed = {};
    }
    return signalsAllowed;
  }
  function safeSessionGet(key) {
    try {
      return sessionStorage.getItem(key);
    } catch (_) {
      return null;
    }
  }
  function safeSessionSet(key, value) {
    try {
      sessionStorage.setItem(key, value);
      return true;
    } catch (_) {
      return false;
    }
  }
  function safeSessionRemove(key) {
    try {
      sessionStorage.removeItem(key);
      return true;
    } catch (_) {
      return false;
    }
  }
  const SELF_CITE_CACHE_MS = 30 * 24 * 60 * 60 * 1000; // Used by ensureSelfCitationEstimate
  function normalizeText(str) {
    return String(str || "")
      .toLowerCase()
      .replace(/[.,/#!$%^&*;:{}=_`~?"“”()[\]]/g, " ")
      .replace(/\s+/g, " ")
      .trim();
  }
  function jaroWinkler(a, b) {
    if (!a || !b) return 0;
    if (a === b) return 1;
    const s1 = String(a);
    const s2 = String(b);
    const maxDist = Math.floor(Math.max(s1.length, s2.length) / 2) - 1;
    const match1 = new Array(s1.length);
    const match2 = new Array(s2.length);
    let matches = 0;
    for (let i = 0; i < s1.length; i++) {
      const start = Math.max(0, i - maxDist);
      const end = Math.min(i + maxDist + 1, s2.length);
      for (let j = start; j < end; j++) {
        if (!match2[j] && s1[i] === s2[j]) {
          match1[i] = match2[j] = true;
          matches++;
          break;
        }
      }
    }
    if (!matches) return 0;
    let t = 0;
    let k = 0;
    for (let i = 0; i < s1.length; i++) {
      if (match1[i]) {
        while (!match2[k]) k++;
        if (s1[i] !== s2[k]) t++;
        k++;
      }
    }
    const m = matches;
    const jaro = (m / s1.length + m / s2.length + (m - t / 2) / m) / 3;
    let l = 0;
    while (l < 4 && s1[l] === s2[l]) l++;
    return jaro + l * 0.1 * (1 - jaro);
  }
  function getScholarAuthorName() {
    const el = document.getElementById("gsc_prf_in");
    return el ? el.textContent.trim() : "";
  }
  // Free top-2% panel (src/content/top2pct.js). Loaded only on profile pages with the setting on; any failure hides it.
  async function runTop2pctPanel(scholarId) {
    try {
      const infoLines = document.querySelectorAll("#gsc_prf_i .gsc_prf_il");
      const affiliation = infoLines.length ? infoLines[0].textContent.trim() : "";
      const verified = (document.getElementById("gsc_prf_ivh") || {}).textContent || "";
      const m = verified.match(/\bat\s+([a-z0-9.-]+\.[a-z]{2,})/i);
      const anchor = document.getElementById("su-author-stats") || (infoLines.length ? infoLines[infoLines.length - 1] : document.getElementById("gsc_prf_inw"));
      const mod = await importModuleWithRetry("dist/content/top2pct.js");
      await mod.runTop2pct({
        userId: scholarId,
        name: getScholarAuthorName(),
        affiliation,
        emailDomain: m ? m[1] : "",
        anchor,
        nameEl: document.getElementById("gsc_prf_in"),
        extVersion: chrome.runtime.getManifest().version
      });
    } catch (e) {
      console.warn("[SU] top-2% panel failed", e);
    }
  }
  function getScholarSampleTitles(limit = 10) {
    return Array.from(document.querySelectorAll(".gsc_a_at")).slice(0, limit).map((el) => el.textContent.trim());
  }
  // Lazy reference to the dynamically-imported author module. Populated on first
  // call to ensureSelfCitationEstimate() on an author profile page.
  let _authorModule = null;
  async function getAuthorModule() {
    if (_authorModule) return _authorModule;
    _authorModule = await import(chrome.runtime.getURL("dist/content/content-author.js"));
    return _authorModule;
  }
  async function ensureSelfCitationEstimate() {
    const scholarId = new URL(window.location.href).searchParams.get("user");
    if (!scholarId) return;
    const state = window.__suSelfCiteState || { key: null, loading: false, data: null };
    if (state.key === scholarId && (state.loading || state.data)) return;
    window.__suSelfCiteState = { key: scholarId, loading: true, data: null };
    const cacheKey    = `selfcite_${scholarId}`;
    const SESSION_KEY = `suSC_${scholarId}`;
    // L1: chrome.storage.session — same browser session, fastest lookup.
    if (chrome.storage?.session?.get) {
      try {
        const sess = await chrome.storage.session.get({ [SESSION_KEY]: null });
        if (sess[SESSION_KEY]) {
          window.__suSelfCiteState = { key: scholarId, loading: false, data: sess[SESSION_KEY] };
          await renderAuthorStatsWithGrowth(window.suFullAuthorStats);
          return;
        }
      } catch (_) {}
    }
    // L2: chrome.storage.local — 30-day persistent cache.
    let cached;
    try {
      cached = { [cacheKey]: await getStorageValue(cacheKey, null) };
    } catch (_) {
      window.__suSelfCiteState = { key: scholarId, loading: false, data: { status: "error", message: "Extension context invalidated." } };
      return;
    }
    const entry  = cached[cacheKey];
    if (entry && entry.timestamp && Date.now() - entry.timestamp < SELF_CITE_CACHE_MS) {
      window.__suSelfCiteState = { key: scholarId, loading: false, data: entry.data };
      // Populate session cache so subsequent page navigations skip local storage.
      if (chrome.storage?.session?.set) {
        try { chrome.storage.session.set({ [SESSION_KEY]: entry.data }); } catch (_) {}
      }
      await renderAuthorStatsWithGrowth(window.suFullAuthorStats);
      return;
    }
    // Cache miss: fetch from OpenAlex via the lazily-imported author module.
    const authorName = getScholarAuthorName();
    const titles     = getScholarSampleTitles(10);
    if (!authorName || !titles.length) {
      window.__suSelfCiteState = { key: scholarId, loading: false, data: { status: "error", message: "Missing author data." } };
      await renderAuthorStatsWithGrowth(window.suFullAuthorStats);
      return;
    }
    let result;
    try {
      const mod = await getAuthorModule();
      result = await mod.computeSelfCitationRate(authorName, titles);
    } catch (_) {
      result = { status: "error", message: "Author module unavailable." };
    }
    window.__suSelfCiteState = { key: scholarId, loading: false, data: result };
    if (result.status === "success") {
      // Write to both caches.
      setStorageValue(cacheKey, { data: result, timestamp: Date.now() });
      if (chrome.storage?.session?.set) {
        try { chrome.storage.session.set({ [SESSION_KEY]: result }); } catch (_) {}
      }
    }
    await renderAuthorStatsWithGrowth(window.suFullAuthorStats);
  }
  const AUTHOR_FEATURE_TOGGLES_KEY = "authorFeatureToggles";
  const AUTHOR_CITEDBY_COLOR_KEY = "authorCitedByColorScheme";
  const AUTHOR_GRAPH_COLLECTIONS_KEY = "authorGraphCollections";
  const AUTHOR_GRAPH_STATE_KEY = "authorGraphStates";
  const AUTHOR_GRAPH_ALERTS_KEY = "authorGraphAlerts";
  const GRAPH_MONITOR_LAST_RUN_KEY = "graphMonitorLastRun";
  /**
   * Runs the citation-graph monitors, at most once every 24 hours, when a Scholar page opens and at
   * least one monitor is switched on. A timed check would need the "alarms" permission, which would
   * show every existing user a new permission prompt, so the check rides on normal browsing instead.
   */
  async function maybeRunGraphMonitorCheck() {
    const monitors = await getStorageMap(AUTHOR_GRAPH_ALERTS_KEY);
    if (!Object.values(monitors || {}).some((m) => m && m.enabled)) return;
    const last = await getStorageValue(GRAPH_MONITOR_LAST_RUN_KEY, 0);
    if (!isDue(last)) return;
    // Claim the slot first so other open tabs skip; give it back if the check could not run, so the next page load retries.
    await runWithSlotClaim({
      claim: () => setStorageValue(GRAPH_MONITOR_LAST_RUN_KEY, Date.now()),
      restore: () => setStorageValue(GRAPH_MONITOR_LAST_RUN_KEY, last),
      run: () => chrome.runtime.sendMessage({ action: "graphMonitorCheck", authorId: "" })
    });
  }
  const POP_PEER_CACHE_KEY = "popPeerCache";
  const POP_PEER_TTL_MS = 7 * 24 * 60 * 60 * 1000;
  const POP_CONCEPT_TTL_MS = 30 * 24 * 60 * 60 * 1000;
  const DEFAULT_AUTHOR_FEATURE_TOGGLES = {
    citedBy: true,
    coauthors: true,
    velocityBadge: true,
    venues: true,
    citationBands: true,
    topics: true,
    filterBadges: true,
    graph: true,
    researchIntel: true
  };
  const DEFAULT_CITEDBY_COLOR_SCHEME = "red-blue";
  async function getAuthorFeatureToggles(scholarId) {
    if (!scholarId || !chrome?.storage?.local?.get) {
      return { ...DEFAULT_AUTHOR_FEATURE_TOGGLES };
    }
    return getStorageMapEntry(AUTHOR_FEATURE_TOGGLES_KEY, scholarId, DEFAULT_AUTHOR_FEATURE_TOGGLES);
  }
  async function setAuthorFeatureToggles(scholarId, next) {
    if (!scholarId || !chrome?.storage?.local?.get || !chrome?.storage?.local?.set) return;
    await setStorageMapEntry(AUTHOR_FEATURE_TOGGLES_KEY, scholarId, { ...DEFAULT_AUTHOR_FEATURE_TOGGLES, ...next });
  }
  async function getAuthorCitedByColorScheme(scholarId) {
    if (!scholarId || !chrome?.storage?.local?.get) {
      return DEFAULT_CITEDBY_COLOR_SCHEME;
    }
    const entry = await getStorageMapEntry(AUTHOR_CITEDBY_COLOR_KEY, scholarId);
    return (typeof entry === "string" ? entry : null) || DEFAULT_CITEDBY_COLOR_SCHEME;
  }
  async function setAuthorCitedByColorScheme(scholarId, scheme) {
    if (!scholarId || !chrome?.storage?.local?.get || !chrome?.storage?.local?.set) return;
    await setStorageMapEntry(AUTHOR_CITEDBY_COLOR_KEY, scholarId, scheme || DEFAULT_CITEDBY_COLOR_SCHEME);
  }
  let popPeerCache = null;
  let popPeerCacheSaveTimer = null;
  let popPeerStorageBlocked = false;
  const POP_CONCEPT_PRESETS = {
    "Information Systems": ["Information Systems", "Management information systems", "Computer information systems", "Information science", "Information technology"],
    "Computer Science": ["Computer science", "Artificial intelligence", "Software engineering"],
    "Biology": ["Biology", "Molecular biology"],
    "Economics": ["Economics"],
    "Business": ["Business"],
    "Psychology": ["Psychology"],
    "Medicine": ["Medicine"],
    "Engineering": ["Engineering"],
    "Physics": ["Physics"],
    "Chemistry": ["Chemistry"],
    "Mathematics": ["Mathematics"],
    "Education": ["Education"],
    "Sociology": ["Sociology"],
    "Custom…": []
  };
  function getPopPeerConfig() {
    const defaults = { preset: "Information Systems", yearWindow: 2, customConcepts: "" };
    const cfg = window.suPopPeerConfig && typeof window.suPopPeerConfig === "object" ? window.suPopPeerConfig : {};
    const preset = Object.prototype.hasOwnProperty.call(POP_CONCEPT_PRESETS, cfg.preset) ? cfg.preset : defaults.preset;
    const yearWindow = Number.isFinite(cfg.yearWindow) ? Math.max(0, Math.min(2, cfg.yearWindow)) : defaults.yearWindow;
    const customConcepts = typeof cfg.customConcepts === "string" ? cfg.customConcepts : defaults.customConcepts;
    return { preset, yearWindow, customConcepts };
  }
  function setPopPeerConfig(next) {
    const cfg = getPopPeerConfig();
    window.suPopPeerConfig = { ...cfg, ...next };
    return window.suPopPeerConfig;
  }
  function getPopPeerConceptQueries(cfg) {
    if (!cfg) return [];
    if (cfg.preset === "Custom…") {
      return String(cfg.customConcepts || "")
        .split(/[;,]/g)
        .map((s) => s.trim())
        .filter(Boolean);
    }
    const presetList = POP_CONCEPT_PRESETS[cfg.preset];
    if (Array.isArray(presetList) && presetList.length) return presetList;
    return cfg.preset ? [cfg.preset] : [];
  }
  function isStorageBlockedError(err) {
    const msg = String(err?.message || err || "").toLowerCase();
    return msg.includes("access to storage is not allowed") || msg.includes("context invalidated");
  }
  async function getPopPeerCache() {
    if (popPeerCache) return popPeerCache;
    if (popPeerStorageBlocked || !chrome?.storage?.local?.get) {
      popPeerCache = { peers: {}, concepts: {} };
      return popPeerCache;
    }
    try {
      const cache = await getStorageMap(POP_PEER_CACHE_KEY);
      popPeerCache = {
        peers: cache.peers || {},
        concepts: cache.concepts || {}
      };
      return popPeerCache;
    } catch {
      popPeerStorageBlocked = true;
      popPeerCache = { peers: {}, concepts: {} };
      return popPeerCache;
    }
  }
  function schedulePopPeerCacheSave() {
    if (popPeerCacheSaveTimer) return;
    popPeerCacheSaveTimer = setTimeout(() => {
      popPeerCacheSaveTimer = null;
      if (!popPeerCache || popPeerStorageBlocked || !chrome?.storage?.local?.set) return;
      setStorageMap(POP_PEER_CACHE_KEY, popPeerCache).catch((err) => {
        if (isStorageBlockedError(err)) popPeerStorageBlocked = true;
      });
    }, 1000);
  }
  async function getAuthorGraphCollections(scholarId) {
    if (!scholarId || !chrome?.storage?.local?.get) return [];
    const entry = await getStorageMapEntry(AUTHOR_GRAPH_COLLECTIONS_KEY, scholarId);
    return Array.isArray(entry) ? entry : [];
  }
  async function setAuthorGraphCollections(scholarId, list) {
    if (!scholarId || !chrome?.storage?.local?.get || !chrome?.storage?.local?.set) return;
    await setStorageMapEntry(AUTHOR_GRAPH_COLLECTIONS_KEY, scholarId, Array.isArray(list) ? list : []);
  }
  async function getAuthorGraphState(scholarId) {
    if (!scholarId || !chrome?.storage?.local?.get) return null;
    const entry = await getStorageMapEntry(AUTHOR_GRAPH_STATE_KEY, scholarId);
    return entry && Object.keys(entry).length > 0 ? entry : null;
  }
  async function setAuthorGraphState(scholarId, graphState) {
    if (!scholarId || !chrome?.storage?.local?.get || !chrome?.storage?.local?.set) return;
    await setStorageMapEntry(AUTHOR_GRAPH_STATE_KEY, scholarId, graphState || null);
  }
  async function getAuthorGraphAlerts(scholarId) {
    if (!scholarId || !chrome?.storage?.local?.get) return null;
    const entry = await getStorageMapEntry(AUTHOR_GRAPH_ALERTS_KEY, scholarId);
    return entry && Object.keys(entry).length > 0 ? entry : null;
  }
  async function setAuthorGraphAlerts(scholarId, data) {
    if (!scholarId || !chrome?.storage?.local?.get || !chrome?.storage?.local?.set) return;
    await setStorageMapEntry(AUTHOR_GRAPH_ALERTS_KEY, scholarId, data || null);
  }
  async function exportAuthorCsv(state) {
    const { results, isAuthorProfile } = scanResults();
    if (!isAuthorProfile) return;
    const settings = state?.settings || {};
    const rows = [
      ["Title", "Authors", "Venue", "Year", "Citations", "Citations/Year", "URL", "Cited By URL", "Cluster ID", "Quality Badges"]
    ];
    for (const r of results) {
      const paper = getCachedAuthorPaper(r);
      if (!paper || !paper.title) continue;
      const authorsPart = (paper.authorsVenue || "").split(/\s*[-–—]\s*/)[0]?.trim() || "";
      const citations = getCachedAuthorCitationCount(r);
      const velocity = computeVelocity(citations, paper.year) || "";
      const badges = settings.showQualityBadges
        ? (qualityBadgesForVenue(paper.venue, state.qIndex) || []).map(badgeLabel).join("; ")
        : "";
      rows.push([
        paper.title || "",
        authorsPart,
        paper.venue || "",
        paper.year || "",
        citations || 0,
        velocity,
        paper.url || "",
        paper.citedByUrl || "",
        paper.clusterId || "",
        badges
      ]);
    }
    const csv = rows.map((r) => r.map(csvEscape).join(",")).join("\n");
    const blob = new Blob([csv], { type: "text/csv;charset=utf-8" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    const authorName = getScholarAuthorName().replace(/[^a-z0-9]+/gi, "-").replace(/^-+|-+$/g, "").toLowerCase() || "author";
    a.href = url;
    a.download = `${authorName}-papers.csv`;
    document.body.appendChild(a);
    a.click();
    a.remove();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  }
  // Export of the publications currently shown on an author profile, as BibTeX or CSV. Reads only what is already in
  // the page (no requests); Scholar's own "..." author truncation is kept as shown.
  async function exportProfileShown(kind) {
    const { results, isAuthorProfile } = scanResults();
    if (!isAuthorProfile) return;
    const status = document.querySelector(".su-profile-export-status");
    const say = (msg) => { if (status) status.textContent = msg; };
    try {
      const mod = await importModuleWithRetry("dist/common/bibtex.js");
      const shown = results.filter((r) => !r.classList.contains("su-filtered-out") && !r.classList.contains("su-hidden"));
      const rows = [];
      for (const r of shown) {
        const paper = getCachedAuthorPaper(r);
        if (!paper || !paper.title) continue;
        const grayDivs = Array.from(r.querySelectorAll(".gsc_a_t div.gs_gray"));
        rows.push({
          title: paper.title,
          authors: text(grayDivs[0]).trim(),
          venue: paper.venue || "",
          year: paper.year || "",
          citations: getCachedAuthorCitationCount(r) || 0,
          url: paper.url || "",
        });
      }
      const from = document.querySelector('[data-profile-export-year="from"]')?.value ?? window.suExportYearFrom ?? "";
      const to = document.querySelector('[data-profile-export-year="to"]')?.value ?? window.suExportYearTo ?? "";
      const picked = mod.filterRowsByYear(rows, from, to);
      if (!picked.length) {
        say(rows.length ? "No publications in that year range." : "No publications are shown.");
        return;
      }
      const name = getScholarAuthorName().replace(/[^a-z0-9]+/gi, "-").replace(/^-+|-+$/g, "").toLowerCase() || "author";
      if (kind === "csv") downloadBlob(`${name}-publications.csv`, "text/csv;charset=utf-8", mod.buildProfileCsv(picked));
      else downloadBlob(`${name}-publications.bib`, "application/x-bibtex;charset=utf-8", mod.buildProfileBibTeX(picked));
      say(`Exported ${picked.length} of ${rows.length} shown.`);
    } catch {
      say("The export could not be built.");
    }
  }
  // Per-row parse cache to avoid repeated DOM parsing.
  const rowParseCache = new WeakMap();
  function getRowCache(row) {
    let cache = rowParseCache.get(row);
    if (!cache) {
      cache = { fast: null, full: null, author: null, authorCitations: null };
      rowParseCache.set(row, cache);
    }
    return cache;
  }
  function invalidateRowCache(row) {
    if (!row) return;
    const cache = rowParseCache.get(row);
    if (cache) {
      cache.fast = null;
      cache.full = null;
      cache.author = null;
      cache.authorCitations = null;
    }
    if (row.dataset) delete row.dataset.suRetractChecked;
    row.__suDirty = true;
  }
  function getCachedPaperFast(row) {
    if (!row) return null;
    const cache = getRowCache(row);
    if (!row.__suDirty && cache.fast) return cache.fast;
    const paper = extractPaperFromResultFast(row);
    cache.fast = paper;
    if (row.__suDirty) cache.full = null;
    row.__suDirty = false;
    return paper;
  }
  function getCachedPaperFull(row) {
    if (!row) return null;
    const cache = getRowCache(row);
    if (!row.__suDirty && cache.full) return cache.full;
    const paper = extractPaperFromResult(row, { allowCrossResult: false, deepScan: true });
    cache.full = paper;
    if (!cache.fast) cache.fast = paper;
    row.__suDirty = false;
    return paper;
  }
  function getCachedAuthorPaper(row) {
    if (!row) return null;
    const cache = getRowCache(row);
    if (cache.author) return cache.author;
    const paper = extractPaperFromAuthorProfile(row);
    cache.author = paper;
    return paper;
  }
  function getCachedAuthorCitationCount(row) {
    if (!row) return 0;
    const cache = getRowCache(row);
    if (cache.authorCitations != null) return cache.authorCitations;
    const citations = extractCitationCount(row);
    cache.authorCitations = citations;
    return citations;
  }
  function attachFloatingTooltip(el, text) {
    if (!el || !text) return;
    if (el.__suFloatingTooltip) {
      el.__suFloatingTooltip.textContent = text;
      return;
    }
    if (el.hasAttribute("title")) el.removeAttribute("title");
    const tip = document.createElement("div");
    tip.className = "su-floating-tooltip";
    tip.textContent = text;
    tip.style.display = "none";
    document.body.appendChild(tip);
    el.__suFloatingTooltip = tip;
    tip.__suOwner = el;
    if (!window.__suFloatingTooltipObserver) {
      // Sweep for tooltips whose owner row was removed. Mutation records arrive in bursts (every row
      // render, and this function's own appendChild), so run one sweep a second after the last burst
      // instead of a full querySelectorAll per record.
      const sweepTooltips = createDeferredSweep(() => {
        for (const t of document.querySelectorAll(".su-floating-tooltip")) {
          const owner = t.__suOwner;
          if (owner && !owner.isConnected) t.remove();
        }
      }, 1000);
      // The sweep's own tooltip appends and removals are ignored; a hidden tab holds the sweep until it is shown.
      window.__suFloatingTooltipObserver = new MutationObserver((records) => {
        if (isOnlyOwnTooltipMutation(records)) return;
        sweepTooltips.request();
      });
      document.addEventListener("visibilitychange", () => sweepTooltips.resume());
      window.__suFloatingTooltipObserver.observe(document.body, { childList: true, subtree: true });
    }
    // Single shared listener set, not one per tooltip: this function is called
    // once per PDF/Copy-MD button on every result row, and attaching fresh
    // pointerdown/scroll/blur listeners here on every call leaked 3 permanent
    // document/window listeners each time — nothing ever removed them, even
    // after the tooltip's own DOM node was cleaned up by the observer above.
    if (!window.__suFloatingTooltipGlobalHideBound) {
      window.__suFloatingTooltipGlobalHideBound = true;
      const hideAllVisible = () => {
        const openTips = document.querySelectorAll(".su-floating-tooltip-visible");
        for (const t of openTips) {
          t.classList.remove("su-floating-tooltip-visible");
          t.style.display = "none";
          if (t.__suOwner && !t.__suOwner.isConnected) t.remove();
        }
      };
      document.addEventListener("pointerdown", hideAllVisible, true);
      window.addEventListener("scroll", hideAllVisible, true);
      window.addEventListener("blur", hideAllVisible);
    }
    const hide = () => {
      tip.classList.remove("su-floating-tooltip-visible");
      tip.style.display = "none";
      if (tip.__suOwner && !tip.__suOwner.isConnected) {
        tip.remove();
      }
    };
    const position = (e) => {
      if (!tip.classList.contains("su-floating-tooltip-visible")) return;
      if (!el.isConnected) {
        hide();
        return;
      }
      const pad = 8;
      const gap = 12;
      const vw = window.innerWidth;
      const vh = window.innerHeight;
      const tipRect = tip.getBoundingClientRect();
      let left = (e?.clientX ?? 0) + gap;
      let top = (e?.clientY ?? 0) + gap;
      if (left + tipRect.width > vw - pad) left = vw - tipRect.width - pad;
      if (left < pad) left = pad;
      if (top + tipRect.height > vh - pad) top = vh - tipRect.height - pad;
      if (top < pad) top = pad;
      tip.style.left = left + "px";
      tip.style.top = top + "px";
    };
    const show = (e) => {
      const openTips = document.querySelectorAll(".su-floating-tooltip-visible");
      for (const t of openTips) {
        if (t !== tip) {
          t.classList.remove("su-floating-tooltip-visible");
          t.style.display = "none";
        }
      }
      tip.classList.add("su-floating-tooltip-visible");
      tip.style.display = "block";
      position(e);
    };
    el.addEventListener("pointerenter", show);
    el.addEventListener("pointermove", position);
    el.addEventListener("pointerleave", hide);
  }
  /** Keep a fixed-position tooltip inside the viewport. Call after making it visible. */
  function clampFixedToViewport(el, pad = 8) {
    if (!el || !el.isConnected) return;
    const rect = el.getBoundingClientRect();
    const vw = window.innerWidth;
    const vh = window.innerHeight;
    let left = rect.left;
    let top = rect.top;
    if (rect.right > vw - pad) left = vw - rect.width - pad;
    if (rect.left < pad) left = pad;
    if (rect.bottom > vh - pad) top = vh - rect.height - pad;
    if (rect.top < pad) top = pad;
    el.style.left = left + "px";
    el.style.top = top + "px";
  }
  const DOI_REGEX = /10\.\d{4,}\/[^\s"'<>]+/gi;
  function extractDOIFromResult(container) {
    const seen = new Set();
    const candidates = [];
    const add = (raw) => {
      const normalized = raw.toLowerCase().trim().replace(/#.*$/, "").split("?")[0];
      if (normalized.length < 10 || seen.has(normalized)) return;
      seen.add(normalized);
      candidates.push(normalized);
    };
    const scanText = (str) => {
      if (!str) return;
      DOI_REGEX.lastIndex = 0;
      let match;
      while ((match = DOI_REGEX.exec(str)) !== null) add(match[0]);
    };
    const snippetEl = container.querySelector(".gs_rs");
    if (snippetEl) scanText(text(snippetEl));
    const authorVenueEl = container.querySelector(".gs_a");
    if (authorVenueEl) scanText(text(authorVenueEl));
    const links = container.querySelectorAll("a[href]");
    for (const a of links) {
      const href = a.getAttribute("href") || "";
      const m = href.match(/10\.\d{4,}\/[^\s"'<>?#]+/i);
      if (m) add(m[0]);
    }
    if (candidates.length === 0) scanText(text(container));
    return candidates[0] || null;
  }
  function text(el) {
    return (el?.innerText || "").replace(/\s+/g, " ").trim();
  }
  function escapeHtml(s) {
    const t = String(s ?? "");
    return t
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }
  /** Abstract/snippet cue phrases (regex): bold for visual salience, no LLM. */
  const SNIPPET_CUE_PATTERNS = [
    /\bWe propose\b/gi,
    /\bWe evaluate\b/gi,
    /\bWe find that\b/gi,
    /\bUsing\s+.{1,40}?\s+dataset\b/gi,
    /\bWe show that\b/gi,
    /\bWe demonstrate\b/gi,
    /\bOur results?\s+(?:show|suggest|indicate)\b/gi,
    /\bIn this paper\b/gi
  ];
  function applySnippetCueEmphasis(snippetText) {
    if (!snippetText || typeof snippetText !== "string") return "";
    let out = escapeHtml(snippetText);
    for (const re of SNIPPET_CUE_PATTERNS) {
      out = out.replace(re, (match) => `<span class="su-snippet-cue">${match}</span>`);
    }
    return out;
  }
  // What Scholar wrote on a row (search results, then author profiles), and the links in it.
  const SCHOLAR_TEXT = ".gs_rt, .gs_a, .gs_rs, .gs_fma, .gsc_a_at, .gsc_a_t > .gs_gray";
  const OUR_UI = ".su-quality, .su-row-links, .su-artifact-badge, .su-external, .su-claim-chips, .su-repro-signals, .su-search-action-grid";
  function scholarLinks(container) {
    return [...container.querySelectorAll(".gs_rt a[href], .gs_rs a[href], .gs_fma a[href], .gs_ggs a[href], .gs_or_ggsm a[href]")].filter((a) => !a.closest(OUR_UI));
  }
  /**
   * Detect code/data artifact mentions in snippet and links (GitHub, Zenodo, OSF, etc.).
   * Returns { code: boolean, data: boolean }.
   */
  function detectArtifacts(container) {
    const codePatterns = [
      /github\.com/i, /gitlab\.com/i, /bitbucket\.org/i,
      /\bcode\s+repository\b/i, /\breplication\s+package\b/i,
      /\bcode\s+available\b/i, /\bsource\s+code\b/i, /\bsoftware\s+availability\b/i,
      // Shared host list from src/common/repro-signals.js (adds Hugging Face).
      ...(reproSignalsMod ? reproSignalsMod.CODE_HOST_REGEXES : [])
    ];
    const dataPatterns = [
      /zenodo\.org/i, /osf\.io/i, /figshare\.com/i, /\bopen\s+science\s+framework\b/i,
      /\bdataset\b/i, /\bsupplementary\s+(?:material|data|information)?\b/i,
      /\bdata\s+availability\b/i, /\bdata\s+available\b/i, /\bdata\s+and\s+code\b/i,
      /\breplication\s+data\b/i,
      // Shared host list from src/common/repro-signals.js (adds Dryad, Dataverse, Kaggle).
      ...(reproSignalsMod ? reproSignalsMod.DATA_HOST_REGEXES : [])
    ];
    // Scholar's own title, byline and snippet, never the whole row: our badges carry a "Report it on GitHub" link, and
    // reading it gave every ranked result a "Code" link to our own issue form.
    const haystack = [];
    for (const el of container.querySelectorAll(SCHOLAR_TEXT)) haystack.push(text(el));
    for (const a of scholarLinks(container)) haystack.push(a.getAttribute("href") || "");
    const joined = haystack.join(" ");
    const code = codePatterns.some((p) => p.test(joined));
    const data = dataPatterns.some((p) => p.test(joined));
    return { code, data };
  }
  // --- External signals (no-key APIs) ---
  const EXTERNAL_SIGNAL_TTLS = {
    crossref: 30 * 24 * 60 * 60 * 1000,
    opencitations: 30 * 24 * 60 * 60 * 1000,
    opencitations_coci: 30 * 24 * 60 * 60 * 1000,
    datacite: 90 * 24 * 60 * 60 * 1000,
    unpaywall: 30 * 24 * 60 * 60 * 1000,
    openalex: 30 * 24 * 60 * 60 * 1000,
    topdecile: 30 * 24 * 60 * 60 * 1000,
    arxiv: 60 * 24 * 60 * 60 * 1000,
    epmc: 30 * 24 * 60 * 60 * 1000,
    ncbi: 30 * 24 * 60 * 60 * 1000,
    ror: 180 * 24 * 60 * 60 * 1000,
    dblp: 90 * 24 * 60 * 60 * 1000,
    dblp_sparql: 7 * 24 * 60 * 60 * 1000,
    s2: 30 * 24 * 60 * 60 * 1000
  };
  // A lookup that failed for a reason that may pass (offline, rate limit, server error, timeout) is
  // remembered for this long, not for the 30 to 180 days above. "Not found" (404, 410) and real
  // answers keep the long TTL. Before, any failure was cached as "no data" for the full TTL, so one
  // 429 or a dropped connection hid a paper's open-access, funder and DataCite badges for months.
  const EXTERNAL_SIGNAL_ERROR_TTL_MS = 10 * 60 * 1000;
  // Cached answers older than this shape are fetched again. Crossref 2: hasUpdate reads updated-by, not update-to.
  // arXiv 2: carries the repositories named in the abstract and comments.
  const EXTERNAL_SIGNAL_MIN_VERSION = { crossref: 2, arxiv: 2 };
  let externalFetchFailures = 0;
  function noteExternalFetchFailure(error) {
    if (/\bHTTP (404|410)\b/.test(String(error || ""))) return; // a definite "not found"
    externalFetchFailures += 1;
  }
  // 3: works carry OpenAlex's fwci, and title matches cached under the old loose rule are dropped.
  // 4: works carry their type and field-year citation percentile. Version 3 matches are still right, so those are
  //    refreshed by OpenAlex ID (free) instead of searched for again (paid from the daily allowance).
  const OPENALEX_CACHE_VERSION = 4;
  const OPENALEX_MATCH_VERSION = 3;
  const OPENALEX_RATE_LIMIT_TTL_MS = 15 * 60 * 1000;
  let externalSignalCache = null;
  let externalSignalSaveTimer = null;
  const externalSignalInFlight = new Map();
  const externalSignalQueue = [];
  let externalSignalActive = 0;
  const openalexWorkInFlight = new Map();
  let openalexRateLimitUntil = 0;
  function markOpenAlexRateLimited() {
    openalexRateLimitUntil = Date.now() + OPENALEX_RATE_LIMIT_TTL_MS;
  }
  function isOpenAlexRateLimited() {
    return Date.now() < openalexRateLimitUntil;
  }
  let trajectoryVenueExpectedSaveTimer = null;
  let localCohortCacheSaveTimer = null;
  const EXTERNAL_SIGNAL_CONCURRENCY = 2;
  const EXTERNAL_SIGNAL_DELAY_MS = 500;
  const EXTERNAL_SIGNAL_PROVIDER_LIMITS = {
    arxiv: { minDelay: 3100 },
    ncbi: { minDelay: 400 },
    epmc: { minDelay: 500 },
    unpaywall: { minDelay: 600 },
    ror: { minDelay: 800 },
    dblp: { minDelay: 700 },
    dblp_sparql: { minDelay: 1600 },
    s2: { minDelay: 900 },
    crossref: { minDelay: 400 },
    opencitations: { minDelay: 600 },
    opencitations_coci: { minDelay: 700 },
    datacite: { minDelay: 600 },
    openalex: { minDelay: 700 }
  };
  const externalSignalProviderNext = new Map();
  let externalSignalReapplyTimer = null;
  function normalizeDoi(doi) {
    if (!doi) return null;
    let d = String(doi).trim().toLowerCase();
    d = d.replace(/^https?:\/\/(dx\.)?doi\.org\//, "");
    d = d.replace(/^doi:\s*/i, "");
    return d || null;
  }
  function makeExternalKey(prefix, raw) {
    const v = String(raw || "").trim();
    if (!v) return null;
    const clean = v.toLowerCase();
    return prefix ? `${prefix}:${clean}` : clean;
  }
  function externalFetchDeps() {
    return {
      fetchImpl: (u, o) => fetch(u, o),
      sendMessage: (m) => chrome.runtime.sendMessage(m),
      noteFailure: noteExternalFetchFailure,
      onOpenAlexRateLimited: markOpenAlexRateLimited
    };
  }
  function fetchExternalJson(url, { timeoutMs = 10000, headers = null, preferBackground = true } = {}) {
    if (!fetchExternalBody) return Promise.resolve(null);
    return fetchExternalBody(url, { responseType: "json", timeoutMs, headers, preferBackground }, externalFetchDeps());
  }
  function fetchExternalText(url, { timeoutMs = 10000, headers = null, preferBackground = true } = {}) {
    if (!fetchExternalBody) return Promise.resolve(null);
    return fetchExternalBody(url, { responseType: "text", timeoutMs, headers, preferBackground }, externalFetchDeps());
  }
  async function ensureExternalSignalCacheLoaded() {
    if (externalSignalCache) return externalSignalCache;
    externalSignalCache = await getExternalSignalCache();
    return externalSignalCache;
  }
  function getExternalSignalEntry(key, provider) {
    if (!key || !provider || !externalSignalCache) return null;
    const entry = externalSignalCache[key]?.[provider];
    if (!entry || typeof entry !== "object") return null;
    const ttl = entry.err ? EXTERNAL_SIGNAL_ERROR_TTL_MS : (EXTERNAL_SIGNAL_TTLS[provider] || EXTERNAL_SIGNAL_TTLS.crossref);
    const minVersion = EXTERNAL_SIGNAL_MIN_VERSION[provider];
    if (minVersion && entry.data && (Number(entry.data.v) || 1) < minVersion) return null;
    const ts = Number(entry.ts) || 0;
    if (ts && Date.now() - ts > ttl) return null;
    return entry;
  }
  function scheduleExternalSignalSave() {
    if (externalSignalSaveTimer) return;
    externalSignalSaveTimer = setTimeout(() => {
      externalSignalSaveTimer = null;
      if (externalSignalCache) {
        // The save merges with what other tabs stored; take in their lookups so this tab does not ask again.
        setExternalSignalCache(externalSignalCache).then((merged) => {
          if (!merged || !externalSignalCache) return;
          for (const [key, providers] of Object.entries(merged)) {
            if (!externalSignalCache[key]) externalSignalCache[key] = providers;
          }
        }).catch(() => {});
      }
    }, 8000); // the whole cache is rewritten each time, so batch lookups that finish close together
  }
  function setExternalSignalEntry(key, provider, data, { transient = false } = {}) {
    if (!key || !provider) return;
    if (!externalSignalCache) externalSignalCache = {};
    if (!externalSignalCache[key]) externalSignalCache[key] = {};
    externalSignalCache[key][provider] = { ts: Date.now(), data: data == null ? null : data, ...(transient ? { err: 1 } : {}) };
    scheduleExternalSignalSave();
  }
  function scheduleExternalSignalReapply() {
    if (externalSignalReapplyTimer) return;
    externalSignalReapplyTimer = setTimeout(() => {
      externalSignalReapplyTimer = null;
      try {
        const { results, isAuthorProfile } = scanResults();
        if (!isAuthorProfile) applyResultFilters(results, window.suState);
      } catch (_) {}
    }, 250);
  }
  async function fetchCrossrefSignal(doi) {
    const url = `https://api.crossref.org/works/${encodeURIComponent(doi)}?mailto=scholar-extension@local`;
    const data = await fetchExternalJson(url, { timeoutMs: 12000 });
    if (!data) return null;
    const msg = data?.message || {};
    const hasLicense = Array.isArray(msg.license) && msg.license.length > 0;
    const hasFullText = Array.isArray(msg.link) && msg.link.length > 0;
    const hasFunder = Array.isArray(msg.funder) && msg.funder.length > 0;
    // updated-by is on the paper that a correction, retraction or other notice updates; update-to is on the
    // notice itself. Reading update-to marked the notices as "Updated" and never the corrected papers.
    const hasUpdate = Array.isArray(msg["updated-by"]) && msg["updated-by"].length > 0;
    const funderNames = Array.isArray(msg.funder)
      ? msg.funder.map((f) => f?.name || "").filter(Boolean)
      : [];
    const awardNumbers = Array.isArray(msg.funder)
      ? msg.funder.flatMap((f) => Array.isArray(f?.award) ? f.award : []).map((a) => String(a || "")).filter(Boolean)
      : [];
    return { v: 2, hasLicense, hasFullText, hasFunder, hasUpdate, funderNames, awardNumbers };
  }
  async function fetchOpenCitationsSignal(doi) {
    const url = `https://opencitations.net/index/coci/api/v1/citations/${encodeURIComponent(doi)}`;
    const data = await fetchExternalJson(url, { timeoutMs: 12000 });
    if (!data) return null;
    const count = Array.isArray(data) ? data.length : 0;
    return { count };
  }
  async function fetchDataCiteSignal(doi) {
    const url = `https://api.datacite.org/dois/${encodeURIComponent(doi)}`;
    const data = await fetchExternalJson(url, { timeoutMs: 12000 });
    if (!data) return null;
    const rel = data?.data?.attributes?.relatedIdentifiers || [];
    const hasDataset = rel.some((r) => String(r?.resourceTypeGeneral || "").toLowerCase() === "dataset");
    const hasSoftware = rel.some((r) => String(r?.resourceTypeGeneral || "").toLowerCase() === "software");
    return { hasDataset, hasSoftware };
  }
  async function fetchUnpaywallSignal(doi) {
    const url = `https://api.unpaywall.org/v2/${encodeURIComponent(doi)}?email=scholar-extension@local`;
    const data = await fetchExternalJson(url, { timeoutMs: 12000 });
    if (!data) return null;
    const best = data?.best_oa_location || {};
    const isOa = !!data?.is_oa;
    const oaStatus = String(data?.oa_status || "").toLowerCase();
    const hostType = String(best?.host_type || "");
    const version = String(best?.version || "");
    const license = String(best?.license || "");
    const bestOaUrl = best?.url || data?.oa_locations?.[0]?.url || "";
    const bestOaUrlPdf = best?.url_for_pdf || data?.oa_locations?.[0]?.url_for_pdf || "";
    return {
      isOa,
      oaStatus,
      hostType,
      version,
      license,
      bestOaUrl,
      bestOaUrlPdf
    };
  }
  async function fetchArxivSignal(lookup) {
    const raw = typeof lookup === "string" ? lookup : (lookup?.id || "");
    const id = String(raw || "").replace(/^arxiv:/i, "").trim();
    if (!id) return null;
    const url = `https://export.arxiv.org/api/query?id_list=${encodeURIComponent(id)}`;
    const xml = await fetchExternalText(url, { timeoutMs: 15000 });
    if (!xml) return null;
    const doc = new DOMParser().parseFromString(xml, "text/xml");
    const entry = doc.querySelector("entry");
    if (!entry) return null;
    const idText = entry.querySelector("id")?.textContent || "";
    const idMatch = idText.match(/arxiv\.org\/abs\/([^v]+)(v\d+)?/i);
    const version = idMatch?.[2] || "";
    const published = entry.querySelector("published")?.textContent || "";
    const updated = entry.querySelector("updated")?.textContent || "";
    const primaryCategory = entry.querySelector("arxiv\\:primary_category")?.getAttribute("term")
      || entry.getElementsByTagName("arxiv:primary_category")?.[0]?.getAttribute("term")
      || "";
    const categories = Array.from(entry.querySelectorAll("category"))
      .map((c) => c.getAttribute("term"))
      .filter(Boolean);
    const code = codeRepoMod?.reposInArxivRecord({
      summary: entry.querySelector("summary")?.textContent || "",
      comment: entry.getElementsByTagName("arxiv:comment")?.[0]?.textContent || ""
    }) || [];
    return { v: 2, id, version, primaryCategory, categories, published, updated, code };
  }
  async function fetchEpmcSignal(lookup) {
    let doi = null;
    let pmid = null;
    let pmcid = null;
    if (lookup && typeof lookup === "object") {
      doi = lookup.doi || null;
      pmid = lookup.pmid || null;
      pmcid = lookup.pmcid || null;
    } else if (typeof lookup === "string") {
      const raw = lookup.trim();
      if (raw.startsWith("pmid:")) pmid = raw.slice(5);
      else if (raw.startsWith("pmcid:")) pmcid = raw.slice(6);
      else if (raw.startsWith("doi:")) doi = raw.slice(4);
      else doi = raw;
    }
    let query = "";
    if (pmid) query = `EXT_ID:${pmid} AND SRC:MED`;
    else if (pmcid) query = `PMCID:${pmcid}`;
    else if (doi) query = `DOI:${doi}`;
    if (!query) return null;
    const url = `https://www.ebi.ac.uk/europepmc/webservices/rest/search?query=${encodeURIComponent(query)}&format=json`;
    const data = await fetchExternalJson(url, { timeoutMs: 15000, preferBackground: false });
    if (!data) return null;
    const result = data?.resultList?.result?.[0] || null;
    if (!result) return null;
    const isOpenAccess = String(result?.isOpenAccess || "").toLowerCase() === "y";
    const pmidOut = result?.pmid || pmid || "";
    const pmcidOut = result?.pmcid || pmcid || "";
    const citationCount = Number(result?.citedByCount) || 0;
    const referenceCount = Number(result?.referenceCount) || 0;
    const fullTextUrls = Array.isArray(result?.fullTextUrlList?.fullTextUrl)
      ? result.fullTextUrlList.fullTextUrl.map((u) => u?.url).filter(Boolean)
      : [];
    return {
      pmid: pmidOut,
      pmcid: pmcidOut,
      isOpenAccess,
      citationCount,
      referenceCount,
      fullTextUrls
    };
  }
  async function fetchNcbiSignal(lookup) {
    let pmid = null;
    if (lookup && typeof lookup === "object") {
      pmid = lookup.pmid || null;
    } else if (typeof lookup === "string") {
      const raw = lookup.trim();
      pmid = raw.startsWith("pmid:") ? raw.slice(5) : raw;
    }
    if (!pmid) return null;
    const url = `https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi?db=pubmed&id=${encodeURIComponent(pmid)}&retmode=xml`;
    const xml = await fetchExternalText(url, { timeoutMs: 15000 });
    if (!xml) return null;
    const doc = new DOMParser().parseFromString(xml, "text/xml");
    const meshTerms = Array.from(doc.querySelectorAll("MeshHeading DescriptorName"))
      .map((el) => (el.textContent || "").trim())
      .filter(Boolean);
    const publicationTypes = Array.from(doc.querySelectorAll("PublicationTypeList PublicationType"))
      .map((el) => (el.textContent || "").trim())
      .filter(Boolean);
    return { pmid, meshTerms, publicationTypes };
  }
  async function fetchRorSignal(lookup) {
    const q = String(lookup || "").trim();
    if (!q) return null;
    const url = `https://api.ror.org/organizations?query=${encodeURIComponent(q)}`;
    const data = await fetchExternalJson(url, { timeoutMs: 12000 });
    if (!data) return null;
    const item = Array.isArray(data?.items) ? data.items[0] : null;
    if (!item || !item.organization) return null;
    const score = Number(item.score) || 0;
    if (score && score < 0.8) return null;
    return {
      id: item.organization.id || "",
      name: item.organization.name || "",
      country: item.organization.country?.country_name || "",
      score
    };
  }
  async function fetchDblpAuthorSignal(lookup) {
    const name = String(lookup || "").trim();
    if (!name) return null;
    const url = `https://dblp.org/search/author/api?q=${encodeURIComponent(name)}&format=json`;
    const data = await fetchExternalJson(url, { timeoutMs: 12000 });
    const hit = data?.result?.hits?.hit?.[0]?.info || null;
    if (!hit) return null;
    return {
      url: hit.url || "",
      name: hit.author || name
    };
  }
  async function fetchDblpSparqlSignal(lookup) {
    let pid = "";
    if (typeof lookup === "string") {
      const m = lookup.match(/dblp\.org\/pid\/([^?#]+)/i);
      if (m) pid = m[1];
      else pid = lookup;
    } else if (lookup && typeof lookup === "object") {
      pid = lookup.pid || "";
    }
    pid = String(pid || "").replace(/\.html?$/i, "").replace(/\/$/, "");
    if (!pid) return null;
    const authorUri = `https://dblp.org/pid/${pid}`;
    const query = `SELECT (COUNT(?pub) AS ?count) WHERE { ?pub <https://dblp.org/rdf/schema#authoredBy> <${authorUri}> . }`;
    const url = `https://sparql.dblp.org/sparql?query=${encodeURIComponent(query)}&format=application/sparql-results+json`;
    const data = await fetchExternalJson(url, { timeoutMs: 15000, preferBackground: false });
    const countRaw = data?.results?.bindings?.[0]?.count?.value;
    const count = Number(countRaw) || 0;
    return { pid, count };
  }
  async function fetchSemanticScholarSignal(doi) {
    if (!doi) return null;
    const url = `https://api.semanticscholar.org/graph/v1/paper/DOI:${encodeURIComponent(doi)}?fields=paperId,fieldsOfStudy,influentialCitationCount,abstract`;
    const data = await fetchExternalJson(url, { timeoutMs: 12000 });
    if (!data) return null;
    const fields = Array.isArray(data?.fieldsOfStudy) ? data.fieldsOfStudy : [];
    const influential = Number(data?.influentialCitationCount) || 0;
    return {
      paperId: data?.paperId || "",
      fields,
      influential
    };
  }
  function normalizeOpenAlexId(id) {
    if (!id) return null;
    const raw = String(id).trim();
    const match = raw.match(/W\d+/i);
    if (match) return match[0].toUpperCase();
    return raw;
  }
  function normalizeOpenAlexAuthorId(id) {
    if (!id) return null;
    const raw = String(id).trim();
    const match = raw.match(/A\d+/i);
    if (match) return match[0].toUpperCase();
    return raw;
  }
  function formatOpenAlexUrl(url) {
    try {
      const u = new URL(url);
      if (!u.searchParams.has("mailto")) u.searchParams.set("mailto", "scholar-extension@local");
      const key = window.suState?.settings?.openalexApiKey;
      if (key && !u.searchParams.has("api_key")) u.searchParams.set("api_key", key);
      return u.toString();
    } catch {
      return url;
    }
  }
  function compactOpenAlexWork(work) {
    if (!work || typeof work !== "object") return null;
    const authorships = Array.isArray(work.authorships) ? work.authorships : [];
    const authors = authorships.map((a) => ({
      id: a?.author?.id || "",
      name: a?.author?.display_name || "",
      institutions: Array.isArray(a?.institutions)
        ? a.institutions.map((i) => i?.display_name || "").filter(Boolean)
        : []
    })).filter((a) => a.name);
    const grants = Array.isArray(work.grants)
      ? work.grants.map((g) => ({
          funder: g?.funder_display_name || g?.funder || "",
          award: g?.award_id || g?.award || ""
        })).filter((g) => g.funder || g.award)
      : [];
    const concepts = Array.isArray(work.concepts)
      ? work.concepts
          .filter((c) => c && c.display_name)
          .map((c) => ({ id: c.id || "", name: c.display_name, score: Number(c.score) || 0 }))
      : [];
    return {
      id: work.id || "",
      openalexId: normalizeOpenAlexId(work.id || ""),
      openalexCacheVersion: OPENALEX_CACHE_VERSION,
      title: work.display_name || work.title || "",
      year: work.publication_year || null,
      doi: normalizeDoi(work.doi || ""),
      url: work.id || work?.primary_location?.landing_page_url || "",
      citedByCount: Number(work.cited_by_count) || 0,
      referencedWorks: Array.isArray(work.referenced_works) ? work.referenced_works : [],
      relatedWorks: Array.isArray(work.related_works) ? work.related_works : [],
      citedByApi: work.cited_by_api_url || "",
      hostVenue: work?.host_venue?.display_name || work?.primary_location?.source?.display_name || "",
      hostVenueId: work?.host_venue?.id || work?.primary_location?.source?.id || work?.locations?.[0]?.source?.id || "",
      countsByYear: Array.isArray(work?.counts_by_year) ? work.counts_by_year : [],
      type: work.type || "",
      citationPercentile: Number.isFinite(work?.citation_normalized_percentile?.value)
        ? {
            value: work.citation_normalized_percentile.value,
            top10: work.citation_normalized_percentile.is_in_top_10_percent
          }
        : null,
      fwci: Number.isFinite(work?.fwci) ? work.fwci : null,
      oaStatus: String(work?.open_access?.oa_status || "").toLowerCase() || null,
      authors,
      grants,
      concepts
    };
  }
  function normalizeTitleForMatch(title) {
    return String(title || "")
      .toLowerCase()
      .normalize("NFD").replace(/[\u0300-\u036f]/g, "")
      .replace(/[^a-z0-9\s]/g, " ")
      .replace(/\s+/g, " ")
      .trim();
  }
  function looksLikeDoi(raw) {
    const d = normalizeDoi(raw);
    return !!(d && /^10\.\d{4,9}\/\S+$/i.test(d));
  }
  function titleSimilarity(a, b) {
    const aTokens = new Set(normalizeTitleForMatch(a).split(" ").filter(Boolean));
    const bTokens = new Set(normalizeTitleForMatch(b).split(" ").filter(Boolean));
    if (!aTokens.size || !bTokens.size) return 0;
    let inter = 0;
    for (const t of aTokens) if (bTokens.has(t)) inter += 1;
    const union = new Set([...aTokens, ...bTokens]).size;
    return union ? inter / union : 0;
  }
  function decodeOpenAlexAbstract(index) {
    if (!index || typeof index !== "object") return null;
    let maxPos = -1;
    for (const positions of Object.values(index)) {
      if (!Array.isArray(positions)) continue;
      for (const pos of positions) {
        if (Number.isFinite(pos) && pos > maxPos) maxPos = pos;
      }
    }
    if (maxPos < 0 || maxPos > 20000) return null;
    const words = new Array(maxPos + 1);
    for (const [word, positions] of Object.entries(index)) {
      if (!Array.isArray(positions)) continue;
      for (const pos of positions) {
        if (Number.isFinite(pos) && pos >= 0 && pos <= maxPos) words[pos] = word;
      }
    }
    const text = words.filter(Boolean).join(" ");
    return text.length > 50 ? text : null;
  }
  async function fetchOpenAlexAbstractForTitle(title, year, authorName) {
    const q = String(title || "").trim();
    if (!q) return null;
    const params = new URLSearchParams();
    params.set("search", q);
    params.set("per_page", "5");
    params.set("select", "display_name,publication_year,authorships,abstract_inverted_index");
    if (year) {
      const y = Number(year);
      if (Number.isFinite(y) && y > 1500) {
        params.set("filter", `from_publication_date:${y}-01-01,to_publication_date:${y}-12-31`);
      }
    }
    const url = formatOpenAlexUrl(`https://api.openalex.org/works?${params.toString()}`);
    const data = await fetchExternalJson(url, { timeoutMs: 15000, preferBackground: false });
    const results = Array.isArray(data?.results) ? data.results : [];
    // Only a work whose title matches counts; year and author break ties (src/common/openalex-match.js).
    const best = pickOpenAlexWork(results, q, year, authorName);
    if (!best) return null;
    return decodeOpenAlexAbstract(best.abstract_inverted_index);
  }
  async function fetchOpenAlexWorkById(id) {
    const norm = normalizeOpenAlexId(id);
    if (!norm) return null;
    const cacheKey = makeExternalKey("openalex", norm);
    const cached = getExternalSignalEntry(cacheKey, "openalex");
    if (cached?.data && cached.data.openalexCacheVersion >= OPENALEX_CACHE_VERSION) return cached.data || null;
    const url = formatOpenAlexUrl(`https://api.openalex.org/works/${encodeURIComponent(norm)}`);
    const data = await fetchExternalJson(url, { timeoutMs: 15000, preferBackground: false });
    const compact = compactOpenAlexWork(data);
    if (compact) setExternalSignalEntry(cacheKey, "openalex", compact);
    return compact || null;
  }
  async function fetchOpenAlexWorkByDoi(doi) {
    const norm = normalizeDoi(doi);
    if (!norm) return null;
    const cacheKey = makeExternalKey("openalex", norm);
    const cached = getExternalSignalEntry(cacheKey, "openalex");
    if (cached?.data && cached.data.openalexCacheVersion >= OPENALEX_CACHE_VERSION) return cached.data || null;
    const url = formatOpenAlexUrl(`https://api.openalex.org/works/https://doi.org/${encodeURIComponent(norm)}`);
    const data = await fetchExternalJson(url, { timeoutMs: 15000, preferBackground: false });
    const compact = compactOpenAlexWork(data);
    if (compact) setExternalSignalEntry(cacheKey, "openalex", compact);
    return compact || null;
  }
  async function fetchOpenAlexAuthorById(id) {
    const norm = normalizeOpenAlexAuthorId(id);
    if (!norm) return null;
    const url = formatOpenAlexUrl(`https://api.openalex.org/authors/${encodeURIComponent(norm)}`);
    const data = await fetchExternalJson(url, { timeoutMs: 15000, preferBackground: false });
    return data || null;
  }
  async function fetchOpenAlexAuthorFirstYear(id) {
    const norm = normalizeOpenAlexAuthorId(id);
    if (!norm) return null;
    const params = new URLSearchParams();
    params.set("filter", `author.id:${norm}`);
    params.set("sort", "publication_year:asc");
    params.set("per_page", "1");
    params.set("select", "publication_year");
    const url = formatOpenAlexUrl(`https://api.openalex.org/works?${params.toString()}`);
    const data = await fetchExternalJson(url, { timeoutMs: 15000, preferBackground: false });
    const year = Number(data?.results?.[0]?.publication_year) || null;
    return year;
  }
  async function searchOpenAlexWorkByTitle(title, year, authorName) {
    const q = String(title || "").trim();
    if (!q) return null;
    const params = new URLSearchParams();
    params.set("search", q);
    params.set("per_page", "5");
    if (year) {
      const y = Number(year);
      if (Number.isFinite(y) && y > 1500) {
        params.set("filter", `from_publication_date:${y}-01-01,to_publication_date:${y}-12-31`);
      }
    }
    const url = formatOpenAlexUrl(`https://api.openalex.org/works?${params.toString()}`);
    const data = await fetchExternalJson(url, { timeoutMs: 15000, preferBackground: false });
    const results = Array.isArray(data?.results) ? data.results : [];
    // Only a work whose title matches counts; year and author break ties (src/common/openalex-match.js).
    const best = pickOpenAlexWork(results, q, year, authorName);
    if (!best) return null;
    return compactOpenAlexWork(best);
  }
  async function fetchOpenAlexWorkForPaper(paper, authorName) {
    if (!paper) return null;
    const cacheKey = buildOpenAlexKeyForPaper(paper);
    let matchedId = "";
    if (cacheKey) {
      const cached = getExternalSignalEntry(cacheKey, "openalex");
      if (cached?.data?.openalexCacheVersion >= OPENALEX_MATCH_VERSION) matchedId = cached.data.openalexId || "";
      if (cached?.data && cached.data.openalexCacheVersion >= OPENALEX_CACHE_VERSION) return cached.data || null;
      const inflight = openalexWorkInFlight.get(cacheKey);
      if (inflight) return await inflight;
    }
    const fetchPromise = (async () => {
      if (matchedId) {
        const refreshed = await fetchOpenAlexWorkById(matchedId);
        if (refreshed) return refreshed;
      }
      const doiCandidate = paper.doi || paper.url || "";
      const doi = normalizeDoi(doiCandidate);
      if (looksLikeDoi(doi)) {
        const byDoi = await fetchOpenAlexWorkByDoi(doi);
        if (byDoi) return byDoi;
      }
      const title = paper.title || "";
      const year = Number(paper.year) || null;
      const found = await searchOpenAlexWorkByTitle(title, year, authorName);
      if (!found) return null;
      let work = found;
      if (!work.countsByYear?.length || !work.hostVenueId) {
        const byId = await fetchOpenAlexWorkById(work.openalexId || work.id);
        if (byId) work = byId;
      }
      return work;
    })();
    if (cacheKey) openalexWorkInFlight.set(cacheKey, fetchPromise);
    let work;
    try {
      work = await fetchPromise;
    } finally {
      if (cacheKey) openalexWorkInFlight.delete(cacheKey);
    }
    if (cacheKey) setExternalSignalEntry(cacheKey, "openalex", work);
    return work;
  }
  function pickFirstAuthorName(paper) {
    if (!paper) return "";
    const authors = parseAuthors((paper.authorsVenue || "").split(" - ")[0] || paper.authorsVenue || "");
    return authors && authors.length ? authors[0] : "";
  }
  function buildOpenAlexKeyForPaper(paper) {
    if (!paper) return null;
    const doi = normalizeDoi(paper.doi || paper.url || "");
    if (doi) return makeExternalKey("openalex", doi);
    const title = normalizeTitleForMatch(paper.title || "");
    if (!title) return null;
    const year = Number(paper.year) || "";
    const hash = hashString(`${title}|${year}`);
    return makeExternalKey("openalex", `title:${hash}`);
  }
  async function fetchOpenAlexSignalForPaper(lookup) {
    const paper = lookup?.paper || null;
    const authorName = lookup?.authorName || "";
    if (!paper) return null;
    return await fetchOpenAlexWorkForPaper(paper, authorName);
  }
  function scoreOpenAlexConcept(concept, name) {
    if (!concept || !name) return 0;
    const display = String(concept.display_name || concept.displayName || "").trim();
    if (!display) return 0;
    const target = String(name || "").trim().toLowerCase();
    const displayLower = display.toLowerCase();
    if (displayLower === target) return 1;
    if (displayLower.replace(/s$/i, "") === target.replace(/s$/i, "")) return 0.95;
    return titleSimilarity(display, name);
  }
  async function fetchOpenAlexConceptByName(name) {
    const q = String(name || "").trim();
    if (!q) return null;
    const params = new URLSearchParams();
    params.set("search", q);
    params.set("per_page", "5");
    const url = formatOpenAlexUrl(`https://api.openalex.org/concepts?${params.toString()}`);
    const data = await fetchExternalJson(url, { timeoutMs: 15000, preferBackground: false });
    const results = Array.isArray(data?.results) ? data.results : [];
    if (!results.length) return null;
    let best = results[0];
    let bestScore = scoreOpenAlexConcept(best, q);
    for (const cand of results.slice(1)) {
      const score = scoreOpenAlexConcept(cand, q);
      if (score > bestScore) {
        bestScore = score;
        best = cand;
      }
    }
    if (bestScore < 0.2) return null;
    return {
      id: best.id || "",
      displayName: best.display_name || best.displayName || q
    };
  }
  async function getOpenAlexConceptInfo(name) {
    const cache = await getPopPeerCache();
    const key = String(name || "").trim().toLowerCase();
    if (!key) return null;
    const existing = cache.concepts?.[key];
    if (existing && existing.id && existing.ts && (Date.now() - existing.ts < POP_CONCEPT_TTL_MS)) {
      return existing;
    }
    const fetched = await fetchOpenAlexConceptByName(name);
    if (!fetched) return null;
    const entry = { id: fetched.id, displayName: fetched.displayName, ts: Date.now() };
    cache.concepts[key] = entry;
    schedulePopPeerCacheSave();
    return entry;
  }
  function extractOpenAlexAuthorYearBounds(author) {
    const years = Array.isArray(author?.counts_by_year)
      ? author.counts_by_year.map((c) => Number(c?.year)).filter((y) => Number.isFinite(y))
      : [];
    if (!years.length) return { firstYear: null, lastYear: null };
    return {
      firstYear: Math.min(...years),
      lastYear: Math.max(...years)
    };
  }
  function compactOpenAlexAuthor(author) {
    if (!author || typeof author !== "object") return null;
    const { firstYear, lastYear } = extractOpenAlexAuthorYearBounds(author);
    const stats = author?.summary_stats || {};
    return {
      id: author.id || "",
      name: author.display_name || "",
      worksCount: Number(author.works_count) || 0,
      citedByCount: Number(author.cited_by_count) || 0,
      hIndex: Number(stats.h_index) || null,
      i10Index: Number(stats.i10_index) || null,
      institution: author.last_known_institution?.display_name || "",
      firstYear,
      lastYear,
      orcid: author.orcid || ""
    };
  }
  async function fetchOpenAlexWorksPage({ conceptId, year, perPage = 200, page = 1 }) {
    if (!conceptId || !year) return { results: [], error: "Missing concept or year" };
    const params = new URLSearchParams();
    params.set("filter", `concepts.id:${conceptId},publication_year:${year}`);
    params.set("per_page", String(perPage));
    params.set("page", String(page));
    params.set("select", "authorships,publication_year");
    const url = formatOpenAlexUrl(`https://api.openalex.org/works?${params.toString()}`);
    const data = await fetchExternalJson(url, { timeoutMs: 15000 });
    if (!data) return { results: [], error: "OpenAlex request failed" };
    const results = Array.isArray(data?.results) ? data.results : [];
    return { results, error: null };
  }
  function collectCandidateAuthorsFromWorks(works, map) {
    for (const work of works || []) {
      const authorships = Array.isArray(work?.authorships) ? work.authorships : [];
      for (const auth of authorships) {
        const author = auth?.author || {};
        const rawId = author.id || "";
        if (!rawId) continue;
        const id = normalizeOpenAlexAuthorId(rawId);
        if (!id) continue;
        const name = author.display_name || author.name || "";
        const existing = map.get(id);
        if (existing) {
          existing.count += 1;
          if (name && name.length > (existing.name || "").length) existing.name = name;
        } else {
          map.set(id, { id, name, count: 1 });
        }
      }
    }
  }
  async function fetchCandidateAuthorsFromWorks(concepts, years, opts = {}) {
    const perPage = Number(opts.perPage) || 200;
    const pagesPerYear = Number(opts.pagesPerYear) || 1;
    const authorMap = new Map();
    let scannedWorks = 0;
    let requests = 0;
    for (const concept of concepts || []) {
      if (!concept?.id) continue;
      for (const year of years || []) {
        for (let page = 1; page <= pagesPerYear; page += 1) {
          const res = await fetchOpenAlexWorksPage({ conceptId: concept.id, year, perPage, page });
          requests += 1;
          if (res.error) return { authors: [], scannedWorks, requests, error: res.error };
          const works = Array.isArray(res.results) ? res.results : [];
          scannedWorks += works.length;
          collectCandidateAuthorsFromWorks(works, authorMap);
        }
      }
    }
    const authors = Array.from(authorMap.values());
    authors.sort((a, b) => b.count - a.count);
    return { authors, scannedWorks, requests, error: null };
  }
  async function fetchOpenCitationsCociList(doi) {
    const norm = normalizeDoi(doi);
    if (!norm) return null;
    const cacheKey = makeExternalKey("coci", norm);
    const cached = getExternalSignalEntry(cacheKey, "opencitations_coci");
    if (cached) return cached.data || null;
    const url = `https://opencitations.net/index/coci/api/v1/citations/${encodeURIComponent(norm)}`;
    const data = await fetchExternalJson(url, { timeoutMs: 15000 });
    if (!data) return null;
    const citing = Array.isArray(data) ? data.map((d) => normalizeDoi(d?.citing || "")).filter(Boolean) : [];
    setExternalSignalEntry(cacheKey, "opencitations_coci", citing);
    return citing;
  }
  function enqueueExternalSignalFetch(key, provider, fetcher, lookup) {
    if (!key || !provider || typeof fetcher !== "function") return;
    const inflightKey = `${provider}|${key}`;
    if (externalSignalInFlight.has(inflightKey)) return;
    externalSignalInFlight.set(inflightKey, true);
    externalSignalQueue.push({ key, provider, fetcher, inflightKey, lookup: lookup || key });
    pumpExternalSignalQueue();
  }
  function providerReadyAt(provider) {
    const next = externalSignalProviderNext.get(provider);
    return Number.isFinite(next) ? next : 0;
  }
  function markProviderUsed(provider) {
    const minDelay = EXTERNAL_SIGNAL_PROVIDER_LIMITS[provider]?.minDelay || EXTERNAL_SIGNAL_DELAY_MS;
    externalSignalProviderNext.set(provider, Date.now() + minDelay);
  }
  function pickNextExternalJob() {
    if (!externalSignalQueue.length) return null;
    const now = Date.now();
    let soonest = null;
    for (let i = 0; i < externalSignalQueue.length; i++) {
      const job = externalSignalQueue[i];
      const readyAt = providerReadyAt(job.provider);
      if (now >= readyAt) {
        externalSignalQueue.splice(i, 1);
        return job;
      }
      if (soonest == null || readyAt < soonest) soonest = readyAt;
    }
    if (soonest != null) {
      const delay = Math.max(50, soonest - now);
      setTimeout(pumpExternalSignalQueue, delay);
    }
    return null;
  }
  function pumpExternalSignalQueue() {
    if (externalSignalActive >= EXTERNAL_SIGNAL_CONCURRENCY) return;
    const job = pickNextExternalJob();
    if (!job) return;
    externalSignalActive += 1;
    markProviderUsed(job.provider);
    (async () => {
      try {
        const failuresBefore = externalFetchFailures;
        const data = await job.fetcher(job.lookup);
        // Empty because the request failed (not because nothing exists): remember it only briefly.
        setExternalSignalEntry(job.key, job.provider, data, { transient: data == null && externalFetchFailures > failuresBefore });
      } catch {
        setExternalSignalEntry(job.key, job.provider, null, { transient: true });
      } finally {
        externalSignalActive -= 1;
        externalSignalInFlight.delete(job.inflightKey);
        if (job.provider === "arxiv") showArxivCode(job.key);
        scheduleExternalSignalReapply();
        setTimeout(pumpExternalSignalQueue, EXTERNAL_SIGNAL_DELAY_MS);
        pumpExternalSignalQueue();
      }
    })();
  }
  function extractArxivIdFromUrl(url) {
    const u = String(url || "");
    const m = u.match(/arxiv\.org\/(?:abs|pdf)\/([0-9.]+)(?:v\d+)?/i);
    if (m) return m[1];
    const m2 = u.match(/arxiv-vanity\.com\/papers\/([0-9.]+)(?:v\d+)?/i);
    if (m2) return m2[1];
    return null;
  }
  function extractArxivIdFromResult(container) {
    if (!container) return null;
    const links = Array.from(container.querySelectorAll("a[href]"));
    for (const a of links) {
      const href = a.getAttribute("href") || "";
      const found = extractArxivIdFromUrl(href);
      if (found) return found;
    }
    const doi = extractDOIFromResult(container);
    if (doi) {
      const d = String(doi).toLowerCase();
      const m = d.match(/10\.48550\/arxiv\.([0-9.]+)/i);
      if (m) return m[1];
    }
    const snippet = getSnippetText(container);
    const sm = snippet.match(/arxiv[:\s]*([0-9.]+)(v\d+)?/i);
    if (sm) return sm[1];
    return null;
  }
  function extractPubmedIdFromResult(container) {
    if (!container) return null;
    const links = Array.from(container.querySelectorAll("a[href]"));
    for (const a of links) {
      const href = a.getAttribute("href") || "";
      const m = href.match(/pubmed\.ncbi\.nlm\.nih\.gov\/(\d+)/i) || href.match(/ncbi\.nlm\.nih\.gov\/pubmed\/(\d+)/i);
      if (m) return m[1];
    }
    return null;
  }
  function extractPmcIdFromResult(container) {
    if (!container) return null;
    const links = Array.from(container.querySelectorAll("a[href]"));
    for (const a of links) {
      const href = a.getAttribute("href") || "";
      const m = href.match(/ncbi\.nlm\.nih\.gov\/pmc\/articles\/(PMC\d+)/i);
      if (m) return m[1];
    }
    return null;
  }
  /**
   * Detect funding mentions in snippet/abstract text (e.g. from .gs_rs).
   * Returns { label, type: 'government'|'industry'|'unknown', excerpt } or null.
   */
  // Hoisted constants for detectFunding — built once, not on every call
  const _FUNDING_GOV_PATTERNS = [
    /\b(?:supported|funded)\s+by\s+(?:the\s+)?(?:NIH|NSF|NIH\/NIAID|NIEHS|NCI)\b/i,
    /\b(?:NIH|NSF)\s+grant\s*#?\s*\w+/i,
    /\bGrant\s*#?\s*\w+.*?(?:NIH|NSF|DOE|FDA|CDC)\b/i,
    /\b(?:European\s+Research\s+Council|ERC)\s+(?:Grant|funding)\b/i,
    /\bHorizon\s+(?:2020|Europe)\b/i,
    /\bWellcome\s+(?:Trust|Foundation)\b/i,
    /\b(?:UKRI|MRC|BBSRC|EPSRC)\b/i,
    /\b(?:supported|funded)\s+in\s+part\s+by\s+(?:the\s+)?(?:NIH|NSF|government)\b/i,
    /\bgovernment\s+funding\b/i,
    /\b(?:NIH|NSF|DOE|FDA)\s+(?:award|grant)\b/i
  ];
  const _FUNDING_INDUSTRY_NAMES = [
    "Google", "Microsoft", "Meta", "Facebook", "Amazon", "Apple", "IBM",
    "Pfizer", "Johnson\\s*&\\s*Johnson", "Merck", "Novartis", "Roche",
    "AstraZeneca", "Bayer", "Sanofi", "GSK", "GlaxoSmithKline", "Eli\\s+Lilly",
    "Bristol-Myers", "BMS", "AbbVie", "Amgen", "Gilead", "Moderna",
    "OpenAI", "Anthropic", "NVIDIA", "Intel", "Qualcomm"
  ];
  const _FUNDING_INDUSTRY_PATTERN = new RegExp(
    "\\b(?:supported|funded|sponsored|grant from)\\s+(?:by\\s+)?(?:the\\s+)?(" +
    _FUNDING_INDUSTRY_NAMES.join("|") + ")\\b",
    "i"
  );
  const _FUNDING_INDUSTRY_ONLY = new RegExp("\\b(" + _FUNDING_INDUSTRY_NAMES.join("|") + ")\\b", "i");
  const _FUNDING_GENERIC_PATTERNS = [
    /\b(?:supported|funded)\s+by\s+.{5,80}/gi,
    /\bsponsored\s+by\s+.{5,80}/gi,
    /\bGrant\s*#?\s*[\w-]+/gi,
    /\bGrant\s+[Nn]o\.?\s*[\w-]+/gi,
    /\b(?:Acknowledgments?|Acknowledgements?)\s*[.:]\s*.{10,200}/gi,
    /\b(?:Funding|Funder)s?\s*[.:]\s*.{10,200}/gi
  ];
  function detectFunding(snippetText) {
    const t = String(snippetText || "").trim();
    if (!t) return null;
    const excerptLen = 120;
    const takeExcerpt = (str) =>
      str.length <= excerptLen ? str : str.slice(0, excerptLen).trim() + "…";
    const govPatterns = _FUNDING_GOV_PATTERNS;
    const industryPattern = _FUNDING_INDUSTRY_PATTERN;
    const industryOnly = _FUNDING_INDUSTRY_ONLY;
    const genericPatterns = _FUNDING_GENERIC_PATTERNS;
    let type = "unknown";
    let excerpt = "";
    for (const p of govPatterns) {
      const m = t.match(p);
      if (m) {
        type = "government";
        excerpt = takeExcerpt(m[0]);
        break;
      }
    }
    if (!excerpt && industryPattern.test(t)) {
      type = "industry";
      const m = t.match(industryPattern);
      excerpt = m ? takeExcerpt(m[0]) : takeExcerpt(t.match(industryOnly)?.[0] || t.slice(0, excerptLen));
    }
    if (!excerpt) {
      for (const p of genericPatterns) {
        const m = t.match(p);
        if (m) {
          excerpt = takeExcerpt(m[0]);
          break;
        }
      }
    }
    if (!excerpt) return null;
    const label =
      type === "government"
        ? "Government funding"
        : type === "industry"
          ? "Industry funding"
          : "Funding mentioned";
    return { label, type, excerpt };
  }
  function tryGetHref(el) {
    const href = el?.getAttribute?.("href") || "";
    if (!href) return null;
    try {
      return new URL(href, window.location.href).toString();
    } catch {
      return null;
    }
  }
  function isHttpUrl(url) {
    if (!url) return false;
    try {
      const u = new URL(url, window.location.href);
      return u.protocol === "http:" || u.protocol === "https:";
    } catch {
      return false;
    }
  }
  function parseYear(s) {
    const m = String(s || "").match(/\b(19\d{2}|20\d{2})\b/);
    return m ? Number(m[1]) : null;
  }
  function findFlLinks(gsR) {
    // Every .gs_fl block in the row: the first one is usually the PDF column, the link bar comes after it.
    const links = Array.from(gsR.querySelectorAll(".gs_fl a"));
    const out = { citedByUrl: null, versionsUrl: null, relatedUrl: null };
    for (const a of links) {
      const t = text(a);
      const u = tryGetHref(a);
      if (!u) continue;
      // By address first, which works in every interface language; English text as the fallback.
      const kind = scholarRowLinkKind(a.getAttribute("href"));
      if (kind === "cited" || (!kind && /^Cited by\b/i.test(t))) out.citedByUrl = u;
      else if (kind === "versions" || (!kind && /^All \d+ versions\b/i.test(t))) out.versionsUrl = u;
      else if (kind === "related" || (!kind && /^Related articles\b/i.test(t))) out.relatedUrl = u;
    }
    return out;
  }
  /**
   * Best PDF URL for this result: publisher PDF > arXiv/SSRN/author .pdf > null (then use title+pdf search).
   * Returns { url, label } or null.
   */
  function getBestPdfUrl(container) {
    const links = Array.from(container.querySelectorAll("a[href]"));
    let publisherPdf = null;
    let anyPdf = null;
    let arxivAbs = null;
    let ssrnId = null;
    const unwrapScholarUrl = (href) => {
      if (!href) return "";
      const m = href.match(/[?&]q=([^&]+)/i);
      if (m) {
        try {
          return decodeURIComponent(m[1]);
        } catch {
          return m[1];
        }
      }
      return href;
    };
    const normalizeHref = (href) => {
      const unwrapped = unwrapScholarUrl(href);
      if (!unwrapped) return "";
      try {
        const u = new URL(unwrapped, window.location.href);
        if (u.protocol !== "http:" && u.protocol !== "https:") return "";
        return u.toString();
      } catch {
        return "";
      }
    };
    for (const a of links) {
      const rawHref = (a.getAttribute("href") || "").trim();
      const href = normalizeHref(rawHref);
      if (!href || href.startsWith("#")) continue;
      const linkText = text(a).trim().replace(/\s+/g, " ");
      const isPdfLink = /\.pdf(\?|#|$)/i.test(href);
      const isPdfLabel = /^\[?\s*PDF\s*\]?$/i.test(linkText);
      const inPdfBox = !!a.closest(".gs_or_ggsm, .gs_ggs") && !isQuickReadLink(a);
      if (isPdfLabel || inPdfBox || (isPdfLink && a.closest(".gs_rt"))) {
        publisherPdf = href;
        break;
      }
      if (isPdfLink) anyPdf = anyPdf || href;
      const arxivM = href.match(/arxiv\.org\/abs\/([^/?#]+)/i);
      if (arxivM) arxivAbs = arxivM[1];
      const ssrnM = href.match(/ssrn\.com\/abstract=(\d+)/i) || href.match(/papers\.ssrn\.com\/sol3\/papers\.cfm\?abstract_id=(\d+)/i);
      if (ssrnM) ssrnId = ssrnId || ssrnM[1];
    }
    if (publisherPdf) return { url: publisherPdf, label: "Publisher PDF" };
    if (anyPdf) return { url: anyPdf, label: "PDF" };
    const doi = normalizeDoi(extractDOIFromResult(container));
    if (doi) {
      const unpay = getExternalSignalEntry(doi, "unpaywall")?.data || {};
      const oaPdf = unpay.bestOaUrlPdf || "";
      const oaUrl = unpay.bestOaUrl || "";
      if (oaPdf && isHttpUrl(oaPdf)) return { url: oaPdf, label: "Free legal copy (PDF)" };
      if (oaUrl && isHttpUrl(oaUrl)) return { url: oaUrl, label: "Free legal copy" };
    }
    if (arxivAbs) return { url: `https://arxiv.org/pdf/${arxivAbs}.pdf`, label: "arXiv PDF" };
    if (ssrnId) return { url: `https://papers.ssrn.com/sol3/Delivery.cfm?abstractid=${ssrnId}&type=2`, label: "SSRN" };
    return null;
  }
  const STOPWORDS = new Set(["the", "a", "an", "and", "or", "but", "of", "in", "on", "at", "to", "for", "with", "by", "from", "as", "is", "was", "are", "were", "been", "be", "have", "has", "had", "do", "does", "did", "this", "that", "these", "those", "it", "its"]);
  const TOPIC_TOKEN_STOPWORDS = new Set([
    ...STOPWORDS,
    "using", "based", "approach", "approaches", "analysis", "model", "models", "framework",
    "study", "studies", "toward", "towards", "via", "new", "results", "evidence",
    "case", "cases", "effect", "effects", "method", "methods", "system", "systems",
    "data", "dataset", "datasets", "paper", "papers", "survey", "review"
  ]);
  function addTitleTokens(map, title) {
    if (!map || !title) return;
    const rawTokens = String(title).match(/[A-Za-z0-9]+/g);
    if (!rawTokens) return;
    for (const tok of rawTokens) {
      const lower = tok.toLowerCase();
      if (lower.length < 2) continue;
      if (TOPIC_TOKEN_STOPWORDS.has(lower)) continue;
      if (/^\d+$/.test(lower)) continue;
      const existing = map.get(lower);
      if (existing) {
        existing.count++;
        const hasUpper = /[A-Z]/.test(tok);
        if (hasUpper && !/[A-Z]/.test(existing.display || "")) {
          existing.display = tok;
        } else if (tok.length > (existing.display || "").length) {
          existing.display = tok;
        }
      } else {
        map.set(lower, { count: 1, display: tok });
      }
    }
  }
  function normalizeTitleForGrouping(title) {
    if (!title || typeof title !== "string") return "";
    const t = title
      .toLowerCase()
      .replace(/[^\w\s]/g, " ")
      .replace(/\s+/g, " ")
      .trim();
    return t
      .split(/\s+/)
      .filter((w) => w.length > 0 && !STOPWORDS.has(w))
      .join(" ");
  }
  function extractDOIFromText(textValue) {
    if (!textValue) return null;
    DOI_REGEX.lastIndex = 0;
    const m = DOI_REGEX.exec(String(textValue));
    return m ? m[0] : null;
  }
  // Reading-queue entries carry title, link and searchQuery (not the result fields buildMinimalBibTeX reads). This
  // used to share that function's name, and the later declaration replaced it, so queue exports lost their link.
  function buildQueueItemBibTeX(item) {
    const keyBase = normalizeTitleForGrouping(item.title || "paper").split(" ").slice(0, 4).join("");
    const key = (keyBase || "paper") + String(Date.now()).slice(-4);
    const title = escapeBibTeX(item.title || "Untitled");
    const url = item.link || "";
    const note = item.searchQuery ? `Search query: ${item.searchQuery}` : "";
    return `@misc{${key},
  title = {${title}},
  howpublished = {\\url{${url}}},
  note = {${note}}
}`;
  }
  async function getBibTeXForQueueItem(item) {
    const doi = extractDOIFromText(item.link) || extractDOIFromText(item.title);
    if (doi) {
      const enc = encodeURIComponent(doi);
      const url = `https://api.crossref.org/works/${enc}/transform/application/x-bibtex`;
      try {
        const res = await chrome.runtime.sendMessage({ action: "fetchBib", url });
        if (res?.ok && res.body) return res.body;
      } catch {}
    }
    return buildQueueItemBibTeX(item);
  }
  function csvEscape(value) {
    // Titles and queries come from Scholar, where anyone can publish a document titled "=HYPERLINK(...)": a leading
    // = + - @ tab or CR would run as a formula in Excel or Sheets, so text cells get a leading apostrophe. Numbers stay.
    let s = String(value ?? "");
    if (typeof value !== "number" && /^[=+\-@\t\r]/.test(s)) s = `'${s}`;
    if (/[",\r\n]/.test(s)) return `"${s.replace(/"/g, '""')}"`;
    return s;
  }
  /** Venue tier for version ordering: 3 = journal, 2 = conference, 1 = preprint, 0 = other. */
  function getVenueTier(venue) {
    const v = String(venue || "").toLowerCase();
    if (isPreprintVenue(venue)) return 1;
    if (/\bjournal\b|transactions|quarterly|review\b|science\b/.test(v)) return 3;
    if (/\bconference\b|proceedings|workshop\b|symposium\b/.test(v)) return 2;
    return 0;
  }
  /**
   * Reading load label: skim (≤5 pp or preprint), read (6–15 or conference), deep read (16+ or journal).
   * Uses stored page count from PDF metadata when available (after user clicks PDF).
   */
  /** Sort key for "best" version by user preference (higher = show first). */
  function versionSortKey(tier, order) {
    if (order === "preprint-first") return tier === 1 ? 4 : tier === 2 ? 3 : tier === 3 ? 2 : 1;
    if (order === "conference-first") return tier === 2 ? 4 : tier === 3 ? 3 : tier === 1 ? 2 : 1;
    return tier; // journal-first: 3 > 2 > 1 > 0
  }
  /** DOM-only: show/hide result rows by state.filters (year range, venue, has PDF, min citations, author, artifacts, quality). */
  function applyResultFiltersToRows(rows, state) {
    const f = state.filters || {};
    const showAdvancedFilters = state?.settings?.showAdvancedFilters !== false;
    const yearMin = f.yearMin ? parseInt(f.yearMin, 10) : null;
    const yearMax = f.yearMax ? parseInt(f.yearMax, 10) : null;
    const venueKw = (f.venueKeyword || "").trim().toLowerCase();
    const hasPdf = !!f.hasPdf;
    const hasQuickRead = !!f.hasQuickRead;
    const hasCode = !!f.hasCode;
    const qualityFilter = (f.qualityFilter || "").trim();
    const hasFullText = !!f.hasFullText;
    const hasFunding = !!f.hasFunding;
    const hasOpenCitations = !!f.hasOpenCitations;
    const hasDatasetDoi = !!f.hasDatasetDoi;
    const hasSoftwareDoi = !!f.hasSoftwareDoi;
    const hasUpdates = !!f.hasUpdates;
    const hasOa = !!f.hasOa;
    const hasPreprint = !!f.hasPreprint;
    const hasPubmed = !!f.hasPubmed;
    const hasPmc = !!f.hasPmc;
    const hasMesh = !!f.hasMesh;
    const minCite = f.minCitations ? parseInt(f.minCitations, 10) : null;
    const authorKw = (f.authorMatch || "").trim().toLowerCase();
    const maxCite = showAdvancedFilters && f.maxCitations ? parseInt(f.maxCitations, 10) : null;
    const minCitesPerYear = showAdvancedFilters && f.minCitesPerYear ? parseFloat(f.minCitesPerYear) : null;
    const inflMin = showAdvancedFilters && f.minInfluential ? parseInt(f.minInfluential, 10) : null;
    const inflMax = showAdvancedFilters && f.maxInfluential ? parseInt(f.maxInfluential, 10) : null;
    const affiliationKw = showAdvancedFilters ? (f.affiliationContains || "").trim().toLowerCase() : "";
    const funderKw = showAdvancedFilters ? (f.funderContains || "").trim().toLowerCase() : "";
    const anyActive =
      yearMin != null ||
      yearMax != null ||
      venueKw.length > 0 ||
      hasPdf ||
      hasQuickRead ||
      hasCode ||
      qualityFilter.length > 0 ||
      hasFullText ||
      hasFunding ||
      hasOpenCitations ||
      hasDatasetDoi ||
      hasSoftwareDoi ||
      hasUpdates ||
      hasOa ||
      hasPreprint ||
      hasPubmed ||
      hasPmc ||
      hasMesh ||
      (minCite != null && !isNaN(minCite)) ||
      authorKw.length > 0 ||
      (showAdvancedFilters && ((maxCite != null && !isNaN(maxCite)) ||
        (minCitesPerYear != null && !isNaN(minCitesPerYear)) ||
        (inflMin != null && !isNaN(inflMin)) ||
        (inflMax != null && !isNaN(inflMax)) ||
        affiliationKw.length > 0 ||
        funderKw.length > 0));
    if (!anyActive) {
      if (state._hadActiveFilters) {
        for (const r of rows) r.classList.remove("su-filtered-out");
        state._hadActiveFilters = false;
      }
      return;
    }
    state._hadActiveFilters = true;
    for (const r of rows) {
      if (r.style.display === "none") continue; // e.g. author-page filter
      let paper;
      try {
        paper = getCachedPaperFast(r);
        const needsDeepScan = (!paper.authorsVenue || paper.authorsVenue.includes("…")) && (venueKw.length > 0 || authorKw.length > 0);
        if (needsDeepScan) {
          paper = getCachedPaperFull(r);
        }
        if (state?.venueCache && paper?.clusterId) {
          const cachedVenue = state.venueCache.get(paper.clusterId);
          if (cachedVenue && cachedVenue.length > (paper.venue?.length || 0)) {
            paper = { ...paper, venue: cachedVenue };
          }
        }
      } catch {
        r.classList.add("su-filtered-out");
        continue;
      }
      const year = paper.year != null ? parseYear(String(paper.year)) : null;
      if (yearMin != null && !isNaN(yearMin) && (year == null || year < yearMin)) {
        r.classList.add("su-filtered-out");
        continue;
      }
      if (yearMax != null && !isNaN(yearMax) && (year == null || year > yearMax)) {
        r.classList.add("su-filtered-out");
        continue;
      }
      if (venueKw.length > 0) {
        const venue = (paper.venue || "").toLowerCase();
        if (!venue.includes(venueKw)) {
          r.classList.add("su-filtered-out");
          continue;
        }
      }
      if (hasPdf && !getBestPdfUrl(r)) {
        r.classList.add("su-filtered-out");
        continue;
      }
      // Rows where Scholar offers its Quick read link (signed-in users only; the link is Google's, we only look for it).
      if (hasQuickRead && !Array.from(r.querySelectorAll(".gs_or_ggsm a, .gs_ggs a")).some(isQuickReadLink)) {
        r.classList.add("su-filtered-out");
        continue;
      }
      if (hasCode) {
        const cachedCode = r.dataset.suArtifactCode;
        let code = cachedCode === "1";
        if (cachedCode == null) {
          const artifacts = detectArtifacts(r);
          code = !!artifacts.code;
          r.dataset.suArtifactCode = code ? "1" : "0";
        }
        // Read each time: the arXiv record can arrive after the row was first checked.
        if (!code) code = arxivCodeFor(r, state).length > 0;
        if (hasCode && !code) {
          r.classList.add("su-filtered-out");
          continue;
        }
      }
      if (qualityFilter) {
        if (!paperMatchesFilter(paper, qualityFilter, state)) {
          r.classList.add("su-filtered-out");
          continue;
        }
      }
      if (hasFullText || hasFunding || hasOpenCitations || hasDatasetDoi || hasSoftwareDoi || hasUpdates || hasOa || funderKw.length > 0 || (showAdvancedFilters && ((inflMin != null && !isNaN(inflMin)) || (inflMax != null && !isNaN(inflMax))))) {
        let doi = paper.doi || extractDOIFromResult(r);
        doi = normalizeDoi(doi);
        if (!doi) {
          r.classList.add("su-filtered-out");
          continue;
        }
        const crossrefEntry = getExternalSignalEntry(doi, "crossref");
        const ocEntry = getExternalSignalEntry(doi, "opencitations");
        const dcEntry = getExternalSignalEntry(doi, "datacite");
        const unpayEntry = getExternalSignalEntry(doi, "unpaywall");
        const needsInfl = showAdvancedFilters && ((inflMin != null && !isNaN(inflMin)) || (inflMax != null && !isNaN(inflMax)));
        const s2Entry = needsInfl ? getExternalSignalEntry(doi, "s2") : null;
        if (!crossrefEntry) enqueueExternalSignalFetch(doi, "crossref", fetchCrossrefSignal, doi);
        if (!ocEntry) enqueueExternalSignalFetch(doi, "opencitations", fetchOpenCitationsSignal, doi);
        if (!dcEntry) enqueueExternalSignalFetch(doi, "datacite", fetchDataCiteSignal, doi);
        if (!unpayEntry) enqueueExternalSignalFetch(doi, "unpaywall", fetchUnpaywallSignal, doi);
        if (needsInfl && !s2Entry) enqueueExternalSignalFetch(doi, "s2", fetchSemanticScholarSignal, doi);
        const crossref = crossrefEntry?.data || {};
        const openCites = ocEntry?.data || {};
        const datacite = dcEntry?.data || {};
        const unpay = unpayEntry?.data || {};
        const s2 = s2Entry?.data || {};
        if (hasFullText && !crossref.hasFullText) {
          r.classList.add("su-filtered-out");
          continue;
        }
        if (hasFunding && !crossref.hasFunder) {
          r.classList.add("su-filtered-out");
          continue;
        }
        if (hasUpdates && !crossref.hasUpdate) {
          r.classList.add("su-filtered-out");
          continue;
        }
        if (hasOpenCitations && !(openCites.count > 0)) {
          r.classList.add("su-filtered-out");
          continue;
        }
        if (hasDatasetDoi && !datacite.hasDataset) {
          r.classList.add("su-filtered-out");
          continue;
        }
        if (hasSoftwareDoi && !datacite.hasSoftware) {
          r.classList.add("su-filtered-out");
          continue;
        }
        if (hasOa && !unpay.isOa) {
          r.classList.add("su-filtered-out");
          continue;
        }
        if (funderKw.length > 0) {
          const funders = Array.isArray(crossref.funderNames) ? crossref.funderNames : [];
          const awards = Array.isArray(crossref.awardNumbers) ? crossref.awardNumbers : [];
          const hay = `${funders.join(" ")} ${awards.join(" ")}`.toLowerCase();
          if (!hay || !hay.includes(funderKw)) {
            r.classList.add("su-filtered-out");
            continue;
          }
        }
        if (needsInfl) {
          const infl = Number(s2.influential) || 0;
          if ((inflMin != null && !isNaN(inflMin) && infl < inflMin) || (inflMax != null && !isNaN(inflMax) && infl > inflMax)) {
            r.classList.add("su-filtered-out");
            continue;
          }
        }
      }
      if (hasPreprint) {
        const arxivId = extractArxivIdFromResult(r);
        if (!arxivId) {
          r.classList.add("su-filtered-out");
          continue;
        }
        const arxivKey = makeExternalKey("arxiv", arxivId);
        const arxivEntry = arxivKey ? getExternalSignalEntry(arxivKey, "arxiv") : null;
        if (!arxivEntry) enqueueExternalSignalFetch(arxivKey, "arxiv", fetchArxivSignal, arxivId);
      }
      if (hasPubmed || hasPmc || hasMesh) {
        const pmid = extractPubmedIdFromResult(r);
        const pmcid = extractPmcIdFromResult(r);
        const doi = normalizeDoi(paper.doi || extractDOIFromResult(r));
        const epmcKey = doi || (pmid ? makeExternalKey("pmid", pmid) : (pmcid ? makeExternalKey("pmcid", pmcid) : null));
        if (!epmcKey) {
          r.classList.add("su-filtered-out");
          continue;
        }
        const epmcEntry = getExternalSignalEntry(epmcKey, "epmc");
        if (!epmcEntry) enqueueExternalSignalFetch(epmcKey, "epmc", fetchEpmcSignal, { doi, pmid, pmcid });
        const epmc = epmcEntry?.data || {};
        const pmidVal = pmid || epmc.pmid;
        const pmcidVal = pmcid || epmc.pmcid;
        if (hasPubmed && !pmidVal) {
          r.classList.add("su-filtered-out");
          continue;
        }
        if (hasPmc && !(pmcidVal || epmc.isOpenAccess)) {
          r.classList.add("su-filtered-out");
          continue;
        }
        if (hasMesh) {
          const ncbiEntry = getExternalSignalEntry(epmcKey, "ncbi");
          if (pmidVal && !ncbiEntry) enqueueExternalSignalFetch(epmcKey, "ncbi", fetchNcbiSignal, { pmid: pmidVal });
          const mesh = ncbiEntry?.data?.meshTerms || [];
          if (!mesh.length) {
            r.classList.add("su-filtered-out");
            continue;
          }
        }
      }
      if (minCite != null && !isNaN(minCite)) {
        const cite = getCitationCountFromResult(r);
        if (cite == null || cite < minCite) {
          r.classList.add("su-filtered-out");
          continue;
        }
      }
      if (maxCite != null && !isNaN(maxCite)) {
        const cite = getCitationCountFromResult(r);
        if (cite == null || cite > maxCite) {
          r.classList.add("su-filtered-out");
          continue;
        }
      }
      if (minCitesPerYear != null && !isNaN(minCitesPerYear)) {
        const cite = getCitationCountFromResult(r);
        const vel = computeVelocityValue(cite, year);
        const velValue = vel?.velocity;
        if (velValue == null || velValue < minCitesPerYear) {
          r.classList.add("su-filtered-out");
          continue;
        }
      }
      if (authorKw.length > 0) {
        const authors = (paper.authorsVenue || "").toLowerCase();
        if (!authors.includes(authorKw)) {
          r.classList.add("su-filtered-out");
          continue;
        }
      }
      if (affiliationKw.length > 0) {
        const openalexKey = buildOpenAlexKeyForPaper(paper);
        if (!openalexKey) {
          r.classList.add("su-filtered-out");
          continue;
        }
        const oaEntry = getExternalSignalEntry(openalexKey, "openalex");
        if (!oaEntry) enqueueExternalSignalFetch(openalexKey, "openalex", fetchOpenAlexSignalForPaper, { paper, authorName: pickFirstAuthorName(paper) });
        const oa = oaEntry?.data || {};
        const affils = Array.isArray(oa.authors)
          ? oa.authors.flatMap((a) => Array.isArray(a.institutions) ? a.institutions : []).join(" ").toLowerCase()
          : "";
        if (!affils || !affils.includes(affiliationKw)) {
          r.classList.add("su-filtered-out");
          continue;
        }
      }
      r.classList.remove("su-filtered-out");
    }
  }
  function applyResultFilters(results, state) {
    applyResultFiltersToRows(results, state);
  }
  function applyVersionGrouping(results, state) {
    if (!results.length) return;
    const groupVersions = !!state.settings?.groupVersions;
    const order = state.settings?.versionOrder || "journal-first";
    const clearGrouping = () => {
      for (const r of results) {
        r.classList.remove("su-version-grouped-hidden");
        r.removeAttribute("data-su-group-id");
        r.removeAttribute("data-su-group-best");
        const chev = r.querySelector(".su-version-chevron");
        if (chev) chev.remove();
      }
    };
    if (!groupVersions) {
      clearGrouping();
      return;
    }
    const groups = new Map(); // normalizedTitle -> [{ el, paper, tier, sortKey }]
    for (const r of results) {
      if (r.style.display === "none") continue;
      let paper;
      try {
        paper = getCachedPaperFast(r);
        if (!paper.venue || paper.venue.includes("…")) {
          paper = getCachedPaperFull(r);
        }
        if (state?.venueCache && paper?.clusterId) {
          const cachedVenue = state.venueCache.get(paper.clusterId);
          if (cachedVenue && cachedVenue.length > (paper.venue?.length || 0)) {
            paper = { ...paper, venue: cachedVenue };
          }
        }
      } catch {
        continue;
      }
      const norm = normalizeTitleForGrouping(paper.title);
      if (!norm || norm.length < 4) continue;
      const tier = getVenueTier(paper.venue);
      const sortKey = versionSortKey(tier, order);
      if (!groups.has(norm)) groups.set(norm, []);
      groups.get(norm).push({ el: r, paper, tier, sortKey });
    }
    clearGrouping();
    for (const [, entries] of groups) {
      if (entries.length <= 1) continue;
      entries.sort((a, b) => b.sortKey - a.sortKey);
      const best = entries[0];
      const others = entries.slice(1);
      const groupId = "g-" + Math.random().toString(36).slice(2, 10);
      best.el.setAttribute("data-su-group-id", groupId);
      best.el.setAttribute("data-su-group-best", "1");
      for (const { el } of others) {
        el.setAttribute("data-su-group-id", groupId);
        el.classList.add("su-version-grouped-hidden");
      }
      const chevron = document.createElement("button");
      chevron.type = "button";
      chevron.className = "su-version-chevron";
      chevron.setAttribute("aria-label", `Show ${entries.length} versions`);
      chevron.title = `${entries.length} versions (click to expand)`;
      chevron.textContent = "▶";
      chevron.dataset.groupId = groupId;
      chevron.dataset.expanded = "0";
      const titleArea = best.el.querySelector(".gs_rt") || best.el.querySelector(".gs_ri") || best.el;
      if (titleArea) {
        titleArea.style.position = "relative";
        titleArea.insertBefore(chevron, titleArea.firstChild);
      }
      chevron.addEventListener("click", (e) => {
        e.preventDefault();
        e.stopPropagation();
        const expanded = chevron.dataset.expanded === "1";
        chevron.dataset.expanded = expanded ? "0" : "1";
        chevron.textContent = expanded ? "▶" : "▼";
        const id = chevron.dataset.groupId;
        for (const r of results) {
          if (r.getAttribute("data-su-group-id") === id && !r.hasAttribute("data-su-group-best")) {
            r.classList.toggle("su-version-grouped-hidden", expanded);
          }
        }
      });
    }
  }
  /** Citation count of a search result (.gs_r): the number in its "Cited by" link, found by address in any language. */
  function getCitationCountFromResult(gsR) {
    const fl = gsR?.querySelector(".gs_fl");
    if (!fl) return null;
    // Any link in the row, by address: a row has two .gs_fl blocks (the PDF column comes first), and the text differs by language.
    for (const a of gsR.querySelectorAll("a")) {
      if (scholarRowLinkKind(a.getAttribute("href")) === "cited") return citedByCount(text(a));
    }
    for (const a of fl.querySelectorAll("a")) {
      const t = text(a).trim();
      if (!/^Cited by\b/i.test(t)) continue;
      const m = t.match(/Cited by\s+([\d,]+)/i);
      if (!m) return null;
      const num = parseInt(m[1].replace(/,/g, ""), 10);
      return isNaN(num) ? null : num;
    }
    // Fallback: scan any links in the row
    for (const a of gsR.querySelectorAll("a")) {
      const t = text(a).trim();
      if (!/^Cited by\b/i.test(t)) continue;
      const m = t.match(/Cited by\s+([\d,]+)/i);
      if (!m) continue;
      const num = parseInt(m[1].replace(/,/g, ""), 10);
      return isNaN(num) ? null : num;
    }
    // Fallback: scan row text
    const rowText = text(gsR);
    const m = rowText.match(/Cited by\s+([\d,]+)/i);
    if (!m) return null;
    const num = parseInt(m[1].replace(/,/g, ""), 10);
    return isNaN(num) ? null : num;
  }
  function median(list) {
    if (!Array.isArray(list) || list.length === 0) return null;
    const sorted = list.slice().sort((a, b) => a - b);
    const mid = Math.floor(sorted.length / 2);
    return sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
  }
  function formatPct(value, { decimals = 0, fallback = "—" } = {}) {
    if (!Number.isFinite(value)) return fallback;
    const sign = value > 0 ? "+" : value < 0 ? "" : "";
    const rounded = decimals > 0 ? value.toFixed(decimals) : Math.round(value).toString();
    return `${sign}${rounded}%`;
  }
  function computeCitationAcceleration(history) {
    if (!Array.isArray(history) || history.length < 3) return null;
    const sorted = history.slice().sort((a, b) => new Date(a.date) - new Date(b.date));
    const [a, b, c] = sorted.slice(-3);
    const t1 = new Date(a.date).getTime();
    const t2 = new Date(b.date).getTime();
    const t3 = new Date(c.date).getTime();
    const m1 = (t2 - t1) / (1000 * 60 * 60 * 24 * 30.4375);
    const m2 = (t3 - t2) / (1000 * 60 * 60 * 24 * 30.4375);
    if (m1 <= 0 || m2 <= 0) return null;
    const rate1 = (Number(b.citations) - Number(a.citations)) / m1;
    const rate2 = (Number(c.citations) - Number(b.citations)) / m2;
    if (!Number.isFinite(rate1) || !Number.isFinite(rate2)) return null;
    const acceleration = rate2 - rate1;
    if (Math.abs(acceleration) < 0.05) return null;
    return { acceleration, rate1, rate2, months1: m1, months2: m2 };
  }
  function updateCitationSnapshotInMemory(state, clusterId, citations, date, opts = {}) {
    if (!state?.citationSnapshots || !clusterId) return;
    const entry = state.citationSnapshots[clusterId] && typeof state.citationSnapshots[clusterId] === "object"
      ? state.citationSnapshots[clusterId]
      : {};
    let history = Array.isArray(entry.history) ? entry.history.slice() : [];
    if (entry.citations != null && entry.date && history.length === 0) {
      history.push({ citations: Number(entry.citations), date: entry.date });
    }
    const next = { citations: Number(citations), date: date || new Date().toISOString() };
    const last = history[history.length - 1];
    if (!last || last.citations !== next.citations || last.date !== next.date) {
      history.push(next);
    }
    history = history.slice(-3);
    const spike = opts.spike ? next : entry.spike;
    state.citationSnapshots[clusterId] = { citations: next.citations, date: next.date, history, ...(spike ? { spike } : {}) };
  }
  function computeHalfLifeYearFromYears(years) {
    if (!Array.isArray(years) || years.length === 0) return null;
    const sorted = years.map((y) => Number(y)).filter((y) => Number.isFinite(y)).sort((a, b) => a - b);
    if (!sorted.length) return null;
    const mid = Math.floor(sorted.length / 2);
    return sorted.length % 2 ? sorted[mid] : Math.round((sorted[mid - 1] + sorted[mid]) / 2);
  }
  function computeHalfLifeFromCountsByYear(counts) {
    if (!Array.isArray(counts) || counts.length === 0) return null;
    const rows = counts
      .map((c) => ({ year: Number(c?.year), count: Number(c?.cited_by_count) || 0 }))
      .filter((c) => Number.isFinite(c.year) && c.count >= 0)
      .sort((a, b) => a.year - b.year);
    if (!rows.length) return null;
    const total = rows.reduce((s, r) => s + r.count, 0);
    if (total <= 0) return null;
    let cumulative = 0;
    for (const r of rows) {
      cumulative += r.count;
      if (cumulative >= total / 2) return r.year;
    }
    return rows[rows.length - 1].year;
  }
  function computeAccelerationFromCountsByYear(counts, windowSize = 3) {
    if (!Array.isArray(counts) || counts.length < 2) return null;
    const rows = counts
      .map((c) => ({ year: Number(c?.year), count: Number(c?.cited_by_count) || 0 }))
      .filter((c) => Number.isFinite(c.year))
      .sort((a, b) => a.year - b.year);
    if (rows.length < 2) return null;
    const window = rows.slice(-Math.max(2, windowSize));
    const n = window.length;
    const xMean = (n - 1) / 2;
    let yMean = 0;
    for (const r of window) yMean += r.count;
    yMean /= n;
    let num = 0;
    let den = 0;
    for (let i = 0; i < n; i++) {
      const dx = i - xMean;
      const dy = window[i].count - yMean;
      num += dx * dy;
      den += dx * dx;
    }
    if (den === 0) return null;
    const slope = num / den;
    if (!Number.isFinite(slope)) return null;
    return { acceleration: slope, years: n };
  }
  /**
   * Velocity = citations per year since publication.
   * Returns formatted string (e.g. "25/yr") or null if not computable.
   */
  function computeVelocity(citations, year) {
    if (citations == null || citations < 0) return null;
    const y = year != null ? parseYear(String(year)) : null;
    if (y == null) return null;
    const currentYear = new Date().getFullYear();
    const yearsAgo = Math.max(1, currentYear - y);
    const velocity = citations / yearsAgo;
    if (!Number.isFinite(velocity)) return null;
    const display = velocity >= 10 ? Math.round(velocity) : velocity.toFixed(1);
    return `${display}/yr`;
  }
  function computeVelocityValue(citations, year) {
    if (citations == null || citations < 0) return null;
    const y = year != null ? parseYear(String(year)) : null;
    if (y == null) return null;
    const currentYear = new Date().getFullYear();
    const yearsAgo = Math.max(1, currentYear - y);
    const velocity = citations / yearsAgo;
    if (!Number.isFinite(velocity)) return null;
    return { velocity, yearsAgo };
  }
  function getVelocityBucket(yearsAgo) {
    if (yearsAgo <= 3) return "early";
    if (yearsAgo <= 7) return "mid";
    return "late";
  }
  function getAccelerationArrow(velocity, yearsAgo, bucketAverages) {
    if (!velocity || !yearsAgo || !bucketAverages) return null;
    const bucket = getVelocityBucket(yearsAgo);
    const avg = bucketAverages[bucket];
    if (!avg || !Number.isFinite(avg) || avg <= 0) return null;
    const ratio = velocity / avg;
    if (ratio >= 1.1) return { arrow: "↑", label: "accelerating", level: "up" };
    if (ratio <= 0.9) return { arrow: "↓", label: "decelerating", level: "down" };
    return null;
  }
  const SPARSE_LOCAL_COHORT_MIN = 5;
  const SPARSE_LOCAL_COHORT_MAX_SAMPLE_REQUESTS = 3;
  const LOCAL_COHORT_CACHE_SAMPLE_LIMIT = 24;
  function normalizeCohortSample(sample) {
    if (!sample || typeof sample !== "object") return null;
    const id = String(sample.id || "").trim();
    const citations = Number(sample.citations);
    const citesPerYear = Number(sample.citesPerYear);
    if (!id || !Number.isFinite(citations) || citations < 0) return null;
    return {
      id,
      citations,
      citesPerYear: Number.isFinite(citesPerYear) && citesPerYear >= 0 ? citesPerYear : null,
      observedAt: Number(sample.observedAt) || Date.now()
    };
  }
  function buildCohortEntry(samples, minCohort, extra = {}) {
    const sampleMap = new Map();
    for (const rawSample of Array.isArray(samples) ? samples : []) {
      const sample = normalizeCohortSample(rawSample);
      if (!sample) continue;
      const existing = sampleMap.get(sample.id);
      if (!existing || sample.observedAt >= existing.observedAt) {
        sampleMap.set(sample.id, sample);
      }
    }
    const normalizedSamples = Array.from(sampleMap.values())
      .sort((a, b) => (b.observedAt || 0) - (a.observedAt || 0))
      .slice(0, LOCAL_COHORT_CACHE_SAMPLE_LIMIT);
    const citations = normalizedSamples.map((sample) => sample.citations);
    const citesPerYear = normalizedSamples.map((sample) => sample.citesPerYear).filter((value) => Number.isFinite(value));
    return {
      medianCites: citations.length ? median(citations) : null,
      medianCitesPerYear: citesPerYear.length ? median(citesPerYear) : null,
      n: normalizedSamples.length,
      minCohort,
      samples: normalizedSamples,
      updatedAt: normalizedSamples.reduce((acc, sample) => Math.max(acc, sample.observedAt || 0), 0),
      ...extra
    };
  }
  function mergeCohortEntries(primary, secondary, minCohort, extra = {}) {
    if (!primary && !secondary) return null;
    const samples = [
      ...(Array.isArray(primary?.samples) ? primary.samples : []),
      ...(Array.isArray(secondary?.samples) ? secondary.samples : [])
    ];
    if (!samples.length) return null;
    return buildCohortEntry(samples, minCohort, {
      sampled: !!(primary?.sampled || secondary?.sampled),
      persisted: !!(primary?.persisted || secondary?.persisted),
      ...extra
    });
  }
  function getLocalCohortKeyForPaper(paper) {
    if (!paper) return "";
    const year = paper?.year != null ? parseYear(String(paper.year)) : null;
    if (!year || year < 1500) return "";
    const venueRaw = (paper.venue || extractVenueFromAuthorsVenue(paper.authorsVenue) || "").trim();
    if (!venueRaw) return "";
    const venueNorm = normalizeVenueName(venueRaw);
    if (!venueNorm) return "";
    return `${venueNorm}|${year}`;
  }
  function buildLocalCohortExpected(results, isAuthorProfile, minCohort = 5) {
    const buckets = new Map();
    for (const r of results) {
      if (r.style.display === "none") continue;
      let paper;
      try {
        paper = isAuthorProfile ? getCachedAuthorPaper(r) : getCachedPaperFast(r);
      } catch {
        continue;
      }
      const year = paper?.year != null ? parseYear(String(paper.year)) : null;
      if (!year || year < 1500) continue;
      const citationsRaw = isAuthorProfile ? getCachedAuthorCitationCount(r) : getCitationCountFromResult(r);
      const citations = citationsRaw == null ? 0 : citationsRaw;
      if (citations < 0) continue;
      const venueRaw = (paper?.venue || extractVenueFromAuthorsVenue(paper?.authorsVenue) || "").trim();
      if (!venueRaw) continue;
      const venueNorm = normalizeVenueName(venueRaw);
      if (!venueNorm) continue;
      const key = `${venueNorm}|${year}`;
      const entry = buckets.get(key) || [];
      const vel = computeVelocityValue(citations, year);
      const sampleId = paper.clusterId || paper.key || `${paper.title || ""}|${paper.year || ""}|${paper.url || ""}`;
      entry.push({
        id: sampleId,
        citations: Number(citations) || 0,
        citesPerYear: vel?.velocity != null ? vel.velocity : null,
        observedAt: Date.now()
      });
      buckets.set(key, entry);
    }
    const expected = new Map();
    for (const [key, samples] of buckets.entries()) {
      const n = samples.length;
      if (!n) continue;
      expected.set(key, buildCohortEntry(samples, minCohort, { sourceKind: "local" }));
    }
    return expected;
  }
  function getLocalExpectedForPaper(paper, state) {
    if (!paper || !state?.localCohortExpected) return null;
    const key = getLocalCohortKeyForPaper(paper);
    if (!key) return null;
    const baseEntry = state.localCohortExpected.get(key) || null;
    const persistentEntry = state.localCohortPersistent?.[key] ? { ...state.localCohortPersistent[key], persisted: true } : null;
    const sampledEntry = state.localCohortSampleCache?.get?.(key) || null;
    const minCohort = Number(state.settings?.emergingScoreMinCohort) || baseEntry?.minCohort || persistentEntry?.minCohort || sampledEntry?.minCohort || 5;
    const localMerged = mergeCohortEntries(baseEntry, persistentEntry, minCohort, { sourceKind: "local" });
    const entry = mergeCohortEntries(localMerged, sampledEntry, minCohort, {
      sourceKind: sampledEntry ? "sampled" : "local"
    });
    if (!entry) return null;
    if (entry.n < minCohort) return { ...entry, insufficient: true };
    return entry;
  }
  function getSparseLocalCohortSampleUrl(isAuthorProfile) {
    try {
      const url = new URL(window.location.href);
      if (isAuthorProfile) {
        if (!/^\/citations\b/.test(url.pathname)) return null;
        const pageSize = Math.max(1, parseInt(url.searchParams.get("pagesize") || "20", 10) || 20);
        const cstart = Math.max(0, parseInt(url.searchParams.get("cstart") || "0", 10) || 0);
        const nextStart = cstart > 0 ? Math.max(0, cstart - pageSize) : cstart + pageSize;
        if (nextStart === cstart) return null;
        url.searchParams.set("cstart", String(nextStart));
        url.searchParams.set("pagesize", String(pageSize));
        return url.toString();
      }
      if (!url.pathname.includes("/scholar")) return null;
      const start = Math.max(0, parseInt(url.searchParams.get("start") || "0", 10) || 0);
      const nextStart = start > 0 ? Math.max(0, start - 10) : start + 10;
      if (nextStart === start) return null;
      url.searchParams.set("start", String(nextStart));
      return url.toString();
    } catch {
      return null;
    }
  }
  async function fetchScholarHtml(url) {
    if (!url) return null;
    try {
      const res = await chrome.runtime.sendMessage({ action: "fetchSnippet", url });
      return res?.ok && typeof res.html === "string" ? res.html : null;
    } catch {
      return null;
    }
  }
  function collectSparseLocalCohortSample(doc, targetKey, isAuthorProfile) {
    if (!doc || !targetKey) return null;
    const rows = Array.from(doc.querySelectorAll(isAuthorProfile ? ".gsc_a_tr" : ".gs_r"));
    if (!rows.length) return null;
    const samples = [];
    for (const row of rows) {
      let paper;
      try {
        paper = isAuthorProfile ? extractPaperFromAuthorProfile(row) : extractPaperFromResultFast(row);
      } catch {
        continue;
      }
      if (!paper || getLocalCohortKeyForPaper(paper) !== targetKey) continue;
      const dedupeKey = paper.clusterId || paper.key || `${paper.title || ""}|${paper.year || ""}|${paper.url || ""}`;
      const citationCount = isAuthorProfile ? extractCitationCount(row) : getCitationCountFromResult(row);
      const citationsValue = citationCount == null ? 0 : Number(citationCount);
      if (!Number.isFinite(citationsValue) || citationsValue < 0) continue;
      const vel = computeVelocityValue(citationsValue, paper.year);
      samples.push({
        id: dedupeKey,
        citations: citationsValue,
        citesPerYear: vel?.velocity != null ? vel.velocity : null,
        observedAt: Date.now()
      });
    }
    return samples.length ? buildCohortEntry(samples, SPARSE_LOCAL_COHORT_MIN, { sampled: true, sourceKind: "sampled" }) : null;
  }
  async function fetchSparseLocalCohortSamplePage(sampleUrl, state) {
    if (!sampleUrl || !state) return null;
    if (!state.localCohortSamplePageCache) state.localCohortSamplePageCache = new Map();
    if (state.localCohortSamplePageCache.has(sampleUrl)) {
      return state.localCohortSamplePageCache.get(sampleUrl);
    }
    if ((Number(state.localCohortSampleRequestCount) || 0) >= SPARSE_LOCAL_COHORT_MAX_SAMPLE_REQUESTS) {
      return null;
    }
    state.localCohortSampleRequestCount = (Number(state.localCohortSampleRequestCount) || 0) + 1;
    const request = fetchScholarHtml(sampleUrl).catch(() => null);
    state.localCohortSamplePageCache.set(sampleUrl, request);
    return request;
  }
  async function maybeExpandLocalCohortForPaper(paper, state, isAuthorProfile) {
    if (!paper || !state) return getLocalExpectedForPaper(paper, state);
    const key = getLocalCohortKeyForPaper(paper);
    if (!key) return null;
    const current = getLocalExpectedForPaper(paper, state);
    if ((current?.n || 0) >= SPARSE_LOCAL_COHORT_MIN) return current;
    // Reading neighbouring Scholar pages is opt-in: each one is an extra Scholar request the user did not make.
    if (!state.settings?.emergingSampleScholarPages) return current;
    if (!state.localCohortSampleAttempts) state.localCohortSampleAttempts = new Set();
    if (!state.localCohortSampleInFlight) state.localCohortSampleInFlight = new Map();
    if (!state.localCohortSampleCache) state.localCohortSampleCache = new Map();
    if (state.localCohortSampleAttempts.has(key)) {
      const inflight = state.localCohortSampleInFlight.get(key);
      if (inflight) await inflight.catch(() => null);
      return getLocalExpectedForPaper(paper, state);
    }
    const sampleUrl = getSparseLocalCohortSampleUrl(isAuthorProfile);
    if (!sampleUrl) return current;
    state.localCohortSampleAttempts.add(key);
    const promise = (async () => {
      const html = await fetchSparseLocalCohortSamplePage(sampleUrl, state);
      if (!html) return null;
      const doc = new DOMParser().parseFromString(html, "text/html");
      const sampled = collectSparseLocalCohortSample(doc, key, isAuthorProfile);
      if (sampled) state.localCohortSampleCache.set(key, sampled);
      return sampled;
    })().finally(() => {
      state.localCohortSampleInFlight.delete(key);
    });
    state.localCohortSampleInFlight.set(key, promise);
    await promise.catch(() => null);
    return getLocalExpectedForPaper(paper, state);
  }
  function mergeLocalCohortPersistentEntry(existing, next, minCohort) {
    const sampleMap = new Map();
    for (const sample of Array.isArray(existing?.samples) ? existing.samples : []) {
      const normalized = normalizeCohortSample(sample);
      if (normalized) sampleMap.set(normalized.id, normalized);
    }
    for (const sample of Array.isArray(next?.samples) ? next.samples : []) {
      const normalized = normalizeCohortSample(sample);
      if (!normalized) continue;
      const current = sampleMap.get(normalized.id);
      if (!current) {
        sampleMap.set(normalized.id, normalized);
        continue;
      }
      if (current.citations !== normalized.citations || current.citesPerYear !== normalized.citesPerYear) {
        sampleMap.set(normalized.id, normalized);
      }
    }
    const merged = buildCohortEntry(Array.from(sampleMap.values()), minCohort, { sourceKind: "local", persisted: true });
    if (!merged || !merged.samples.length) return existing || null;
    return {
      samples: merged.samples,
      updatedAt: merged.updatedAt || Date.now()
    };
  }
  function sameCohortSamples(a, b) {
    const left = Array.isArray(a) ? a : [];
    const right = Array.isArray(b) ? b : [];
    if (left.length !== right.length) return false;
    for (let i = 0; i < left.length; i++) {
      const ls = left[i];
      const rs = right[i];
      if (!ls || !rs) return false;
      if (
        ls.id !== rs.id ||
        ls.citations !== rs.citations ||
        ls.citesPerYear !== rs.citesPerYear ||
        ls.observedAt !== rs.observedAt
      ) {
        return false;
      }
    }
    return true;
  }
  function scheduleLocalCohortCacheSave(state) {
    if (localCohortCacheSaveTimer) return;
    localCohortCacheSaveTimer = setTimeout(() => {
      localCohortCacheSaveTimer = null;
      if (state?.localCohortPersistent) {
        setLocalCohortCache(state.localCohortPersistent).catch(() => {});
      }
    }, 1500);
  }
  function persistLocalCohortObservations(state) {
    if (!state?.settings?.showEmergingScore || !state.localCohortExpected || !(state.localCohortExpected instanceof Map)) return;
    if (!state.localCohortPersistent || typeof state.localCohortPersistent !== "object") {
      state.localCohortPersistent = {};
    }
    const currentKeys = Array.isArray(state.currentResultKeys) ? state.currentResultKeys : [];
    const signature = [
      state.currentPageKey || location.pathname || "",
      currentKeys.length,
      currentKeys.slice(0, 5).join(","),
      currentKeys.slice(-5).join(",")
    ].join("|");
    if (signature && state.localCohortPersistSignature === signature) return;
    const minCohort = Number(state.settings?.emergingScoreMinCohort) || SPARSE_LOCAL_COHORT_MIN;
    let changed = false;
    for (const [key, entry] of state.localCohortExpected.entries()) {
      const current = state.localCohortPersistent[key] || null;
      const merged = mergeLocalCohortPersistentEntry(current, entry, minCohort);
      if (!sameCohortSamples(merged?.samples, current?.samples)) {
        state.localCohortPersistent[key] = merged;
        changed = true;
      }
    }
    state.localCohortPersistSignature = signature;
    if (changed) scheduleLocalCohortCacheSave(state);
  }
  const EMERGING_PREFETCH_MAX_ROWS = 3;
  const EMERGING_PREFETCH_MAX_OPENALEX = 2;
  const EMERGING_PREFETCH_IDLE_MIN_MS = 12;
  const EMERGING_PREFETCH_TIMEOUT_MS = 2500;
  function canSpendLatencyBudget(state, deadline) {
    if (document.hidden) return false;
    if (navigator.connection?.saveData) return false;
    if (state?.criticalRenderUntil && performance.now() < state.criticalRenderUntil && !deadline?.didTimeout) return false;
    if (deadline && typeof deadline.timeRemaining === "function" && deadline.timeRemaining() < EMERGING_PREFETCH_IDLE_MIN_MS && !deadline.didTimeout) {
      return false;
    }
    return true;
  }
  async function warmEmergingDataForPaper(paper, state, isAuthorProfile, allowOpenAlexPrefetch) {
    if (!paper || !state?.settings?.showEmergingScore) return;
    const dataSource = state.settings.emergingScoreDataSource || "hybrid";
    const allowLocal = dataSource !== "openalex";
    const allowOpenAlexExpected = dataSource !== "local";
    let localEntry = allowLocal ? getLocalExpectedForPaper(paper, state) : null;
    if (allowLocal && (localEntry?.n || 0) < SPARSE_LOCAL_COHORT_MIN) {
      localEntry = await maybeExpandLocalCohortForPaper(paper, state, isAuthorProfile);
    }
    if (!allowOpenAlexExpected || !allowOpenAlexPrefetch || isOpenAlexRateLimited()) return;
    const shouldWarmOpenAlex = dataSource === "openalex" || !localEntry || localEntry.insufficient;
    if (!shouldWarmOpenAlex) return;
    const year = paper?.year != null ? parseYear(String(paper.year)) : null;
    if (!year || year < 1500) return;
    const authorName = pickFirstAuthorName(paper);
    const oaWork = await fetchOpenAlexWorkForPaper(paper, authorName);
    if (oaWork?.hostVenueId) {
      await fetchOpenAlexVenueYearStats(oaWork.hostVenueId, year, state);
    }
  }
  function scheduleEmergingPrefetch(rows, state, isAuthorProfile) {
    if (!state?.settings?.showEmergingScore || !Array.isArray(rows) || rows.length === 0) return;
    if (state.emergingPrefetchScheduled) return;
    const visibleRows = rows.filter((row) => row && row.isConnected && row.dataset.suInView === "1").slice(0, 10);
    if (!visibleRows.length) return;
    state.emergingPrefetchScheduled = true;
    const runner = async (deadline) => {
      state.emergingPrefetchScheduled = false;
      if (!canSpendLatencyBudget(state, deadline)) {
        if (!deadline?.didTimeout) scheduleEmergingPrefetch(visibleRows, state, isAuthorProfile);
        return;
      }
      if (!state.emergingPrefetchSeen) state.emergingPrefetchSeen = new Set();
      let warmed = 0;
      let openalexBudget = EMERGING_PREFETCH_MAX_OPENALEX;
      for (const row of visibleRows) {
        if (warmed >= EMERGING_PREFETCH_MAX_ROWS) break;
        if (!canSpendLatencyBudget(state, deadline)) break;
        let paper;
        try {
          paper = isAuthorProfile ? getCachedAuthorPaper(row) : getCachedPaperFast(row);
        } catch {
          continue;
        }
        const key = getLocalCohortKeyForPaper(paper) || paper?.key || "";
        if (!key || state.emergingPrefetchSeen.has(key)) continue;
        const localEntry = getLocalExpectedForPaper(paper, state);
        const dataSource = state.settings.emergingScoreDataSource || "hybrid";
        const likelyBenefit = dataSource === "openalex" || !localEntry || localEntry.insufficient || (localEntry.n < SPARSE_LOCAL_COHORT_MIN);
        if (!likelyBenefit) continue;
        state.emergingPrefetchSeen.add(key);
        const allowOpenAlexPrefetch = openalexBudget > 0;
        await warmEmergingDataForPaper(paper, state, isAuthorProfile, allowOpenAlexPrefetch);
        if (allowOpenAlexPrefetch) openalexBudget -= 1;
        warmed += 1;
      }
    };
    if (typeof requestIdleCallback === "function") {
      requestIdleCallback((deadline) => { runner(deadline).catch(() => {}); }, { timeout: EMERGING_PREFETCH_TIMEOUT_MS });
    } else {
      setTimeout(() => { runner({ didTimeout: true, timeRemaining: () => EMERGING_PREFETCH_IDLE_MIN_MS }).catch(() => {}); }, 1200);
    }
  }
  const TRAJECTORY_EXPECTED_TTL_MS = 30 * 24 * 60 * 60 * 1000;
  const TRAJECTORY_EXPECTED_SAMPLE_LIMIT = 200;
  function getTrajectoryExpectedEntry(state, key) {
    if (!state?.trajectoryVenueExpected || !key) return null;
    const entry = state.trajectoryVenueExpected[key];
    if (!entry || typeof entry !== "object") return null;
    if (entry.updatedAt && Date.now() - entry.updatedAt > TRAJECTORY_EXPECTED_TTL_MS) return null;
    return entry;
  }
  function scheduleTrajectoryExpectedSave(state) {
    if (trajectoryVenueExpectedSaveTimer) return;
    trajectoryVenueExpectedSaveTimer = setTimeout(() => {
      trajectoryVenueExpectedSaveTimer = null;
      if (state?.trajectoryVenueExpected) {
        setTrajectoryVenueExpectedCache(state.trajectoryVenueExpected).catch(() => {});
      }
    }, 1500);
  }
  function setTrajectoryExpectedEntry(state, key, entry) {
    if (!state || !key) return;
    if (!state.trajectoryVenueExpected || typeof state.trajectoryVenueExpected !== "object") {
      state.trajectoryVenueExpected = {};
    }
    state.trajectoryVenueExpected[key] = entry;
    scheduleTrajectoryExpectedSave(state);
  }
  async function fetchOpenAlexVenueYearStats(venueId, year, state) {
    if (!venueId || !year) return null;
    const key = `${venueId}|${year}`;
    const cached = getTrajectoryExpectedEntry(state, key);
    if (cached) return cached;
    const params = new URLSearchParams();
    params.set("filter", `primary_location.source.id:${venueId},from_publication_date:${year}-01-01,to_publication_date:${year}-12-31`);
    params.set("per_page", String(TRAJECTORY_EXPECTED_SAMPLE_LIMIT));
    params.set("select", "cited_by_count,publication_year");
    const url = formatOpenAlexUrl(`https://api.openalex.org/works?${params.toString()}`);
    const data = await fetchExternalJson(url, { timeoutMs: 15000 });
    const results = Array.isArray(data?.results) ? data.results : [];
    if (!results.length) return null;
    const citations = results.map((r) => Number(r?.cited_by_count) || 0);
    const yearNow = new Date().getFullYear();
    const citesPerYear = results.map((r) => {
      const y = Number(r?.publication_year) || year;
      const yearsAgo = Math.max(1, yearNow - y);
      return (Number(r?.cited_by_count) || 0) / yearsAgo;
    });
    const entry = {
      medianCites: median(citations),
      medianCitesPerYear: median(citesPerYear),
      n: results.length,
      source: "openalex",
      updatedAt: Date.now()
    };
    setTrajectoryExpectedEntry(state, key, entry);
    return entry;
  }
  async function fetchOpenAlexCitingYears(openalexWork) {
    const citedByApi = openalexWork?.citedByApi;
    if (!citedByApi) return null;
    const cacheKey = makeExternalKey("openalex_cites", citedByApi);
    const cached = getExternalSignalEntry(cacheKey, "openalex_cites");
    if (cached && cached.data) return cached.data;
    let url = formatOpenAlexUrl(`${citedByApi}?per_page=200&select=publication_year`);
    const years = [];
    let pages = 0;
    let cursor;
    while (url && pages < 5) {
      const res = await fetchExternalJson(url, { timeoutMs: 15000, preferBackground: false });
      const results = Array.isArray(res?.results) ? res.results : [];
      for (const r of results) {
        if (r?.publication_year) years.push(Number(r.publication_year));
      }
      pages += 1;
      cursor = res?.meta?.next_cursor;
      if (!cursor || cursor === "null") break;
      url = formatOpenAlexUrl(`${citedByApi}?per_page=200&select=publication_year&cursor=${encodeURIComponent(cursor)}`);
    }
    const payload = { years, sampled: years.length };
    setExternalSignalEntry(cacheKey, "openalex_cites", payload);
    return payload;
  }
  /**
   * Color for age-bias heatmap: bright blue (≤2 years) → muted gray (≥10 years).
   * Returns CSS hex color. year is numeric; yearsAgo = currentYear - year.
   */
  function ageBiasColor(yearsAgo) {
    if (yearsAgo == null || yearsAgo < 0) return "#9aa0a6"; // unknown → gray
    const brightBlue = { r: 26, g: 115, b: 232 };
    const mutedGray = { r: 154, g: 160, b: 166 };
    const t = yearsAgo <= 2 ? 0 : yearsAgo >= 10 ? 1 : (yearsAgo - 2) / 8;
    const r = Math.round(brightBlue.r + t * (mutedGray.r - brightBlue.r));
    const g = Math.round(brightBlue.g + t * (mutedGray.g - brightBlue.g));
    const b = Math.round(brightBlue.b + t * (mutedGray.b - brightBlue.b));
    return `#${r.toString(16).padStart(2, "0")}${g.toString(16).padStart(2, "0")}${b.toString(16).padStart(2, "0")}`;
  }
  function extractClusterIdFromUrl(u) {
    if (!u) return null;
    try {
      const url = new URL(u);
      const cites = url.searchParams.get("cites");
      if (cites) return cites;
      const q = url.searchParams.get("q");
      if (q && /^info:([^:]+):scholar\.google\.com/.test(q)) return q.match(/^info:([^:]+):scholar\.google\.com/)[1];
      return null;
    } catch {
      return null;
    }
  }
  /** Get the Scholar cite popup URL for a result (for lazy venue lookup). */
  function getCiteUrlForResult(container, paper) {
    const clusterId = paper?.clusterId || (container && extractClusterIdFromUrl(findFlLinks(container).citedByUrl)) || container?.getAttribute("data-cid") || null;
    if (!clusterId) return null;
    return `${window.location.origin}/scholar?q=info:${encodeURIComponent(clusterId)}:scholar.google.com/&output=cite&scirp=0&hl=en`;
  }
  /** Parse venue name from Scholar citation popup HTML (#gs_citt italics). */
  function parseVenueFromCiteHtml(html) {
    if (!html || typeof html !== "string") return null;
    try {
      const parser = new DOMParser();
      const doc = parser.parseFromString(html, "text/html");
      const citt = doc.querySelector("#gs_citt");
      if (!citt) return null;
      const italics = citt.querySelectorAll("i");
      for (const el of italics) {
        const t = (el.textContent || "").trim();
        if (t.length > 3) return t;
      }
      return null;
    } catch {
      return null;
    }
  }
  /** Escape BibTeX special characters (braces, backslash). */
  // Same rules as escapeBibText in src/common/bibtex.js (this classic script cannot import it): Scholar text is
  // plain, so backslashes are dropped, unbalanced braces removed, and the characters LaTeX treats specially escaped.
  function escapeBibTeX(s) {
    let t = String(s || "").replace(/\s+/g, " ").trim();
    let depth = 0;
    for (const ch of t) {
      if (ch === "{") depth++;
      else if (ch === "}" && --depth < 0) break;
    }
    if (depth !== 0) t = t.replace(/[{}]/g, "");
    return t.replace(/\\/g, "").replace(/([&%#_$])/g, "\\$1");
  }
  /** Build a minimal BibTeX entry from paper when Scholar export is unavailable. */
  function buildMinimalBibTeX(paper) {
    const author = (paper.authorsVenue || "").split(/\s*[-–—]\s*/)[0].trim() || "Unknown";
    const year = paper.year || new Date().getFullYear();
    const key = `${author.replace(/\W+/g, "").slice(0, 20)}${year}`;
    const title = escapeBibTeX(paper.title) || "Unknown";
    const url = paper.url ? `\\url{${paper.url}}` : "";
    const lines = [
      `@misc{${key},`,
      `  author = {${escapeBibTeX(author)}},`,
      `  title = {${title}},`,
      `  year = {${year}}`
    ];
    if (url) lines.push(`  note = {${url}}`);
    lines.push("}");
    return lines.join("\n");
  }
  function extractAuthorsList(authorsVenue) {
    const raw = String(authorsVenue || "").split(/\s*[-–—]\s*/)[0] || "";
    const cleaned = raw.replace(/\u2026/g, "").trim();
    if (!cleaned) return [];
    let parts = cleaned.split(/\s*,\s*/).map((p) => p.trim()).filter(Boolean);
    if (parts.length <= 1 && /\s+and\s+/i.test(cleaned)) {
      parts = cleaned.split(/\s+and\s+/i).map((p) => p.trim()).filter(Boolean);
    }
    return parts.length ? parts : [cleaned];
  }
  function formatAuthorNameApa(name) {
    const clean = String(name || "").replace(/\s+/g, " ").trim();
    if (!clean) return "";
    if (/et al\.?$/i.test(clean)) return clean.replace(/\s+et al\.?$/i, " et al.");
    const parts = clean.split(" ").filter(Boolean);
    if (parts.length === 1) return clean;
    const last = parts.pop();
    const initials = parts.map((p) => p[0]?.toUpperCase() + ".").join(" ").trim();
    return initials ? `${last}, ${initials}` : last;
  }
  function formatAuthorsApa(list) {
    if (!list || !list.length) return "Unknown";
    const formatted = list.map(formatAuthorNameApa).filter(Boolean);
    if (formatted.length === 1) return formatted[0];
    if (formatted.length === 2) return `${formatted[0]} & ${formatted[1]}`;
    return `${formatted.slice(0, -1).join(", ")}, & ${formatted[formatted.length - 1]}`;
  }
  function formatAuthorNameMla(name, isFirst) {
    const clean = String(name || "").replace(/\s+/g, " ").trim();
    if (!clean) return "";
    if (/et al\.?$/i.test(clean)) return clean.replace(/\s+et al\.?$/i, " et al.");
    if (!isFirst) return clean;
    const parts = clean.split(" ").filter(Boolean);
    if (parts.length === 1) return clean;
    const last = parts.pop();
    const first = parts.join(" ");
    return `${last}, ${first}`.trim();
  }
  function formatAuthorsMla(list) {
    if (!list || !list.length) return "Unknown";
    const formatted = list.map((n, i) => formatAuthorNameMla(n, i === 0)).filter(Boolean);
    if (formatted.length === 1) return formatted[0];
    if (formatted.length === 2) return `${formatted[0]} and ${formatted[1]}`;
    return `${formatted[0]}, et al.`;
  }
  function formatInlineCitationText(paper) {
    if (!paper) return "";
    const title = (paper.title || "Untitled").trim();
    const yearMatch = String(paper.year || "").match(/\d{4}/);
    const year = yearMatch ? yearMatch[0] : "n.d.";
    const venue = (paper.venue || extractVenueFromAuthorsVenue(paper.authorsVenue) || "").trim();
    const authors = extractAuthorsList(paper.authorsVenue);
    const apaAuthors = formatAuthorsApa(authors);
    const apaParts = [
      `${apaAuthors} (${year}).`,
      title ? `${title}.` : "",
      venue ? `${venue}.` : ""
    ].filter(Boolean);
    const apa = apaParts.join(" ").replace(/\.\./g, ".");
    const mlaAuthors = formatAuthorsMla(authors);
    const mlaParts = [
      mlaAuthors ? `${mlaAuthors}.` : "",
      title ? `"${title}."` : "",
      venue ? `${venue},` : "",
      year ? `${year}.` : ""
    ].filter(Boolean);
    const mla = mlaParts.join(" ").replace(/\.\./g, ".");
    const bib = buildMinimalBibTeX(paper);
    return `APA: ${apa}\nMLA: ${mla}\nBibTeX:\n${bib}`.trim();
  }
  function attachInlineCitationTooltip(el, paper) {
    if (!el || !paper) return;
    const text = formatInlineCitationText(paper);
    if (!text) return;
    attachFloatingTooltip(el, text);
    if (el.__suFloatingTooltip) el.__suFloatingTooltip.classList.add("su-cite-tooltip");
  }
  /** Fetch a URL via the background script (works for scholar.googleusercontent.com .bib URLs). */
  // Copy Bib tries up to four requests in turn (Crossref, then Scholar's BibTeX link, cite page and file). Without a
  // limit one stalled server leaves the button on "…" for minutes; 8 s each, as the service worker's fetches do.
  function fetchBibStep(url, options = {}) {
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), 8000);
    return fetch(url, { ...options, signal: ctrl.signal }).finally(() => clearTimeout(timer));
  }
  async function fetchBibViaBackground(url) {
    try {
      const res = await chrome.runtime.sendMessage({ action: "fetchBib", url });
      if (res?.ok && res.body && /@\s*\w+\s*\{/.test(res.body)) return res.body.trim();
    } catch {
      // ignore
    }
    return null;
  }
  /** Extract one full BibTeX entry (handles nested braces) from text starting at @. */
  function extractOneBibTeXEntry(text) {
    const start = text.search(/@\s*\w+\s*\{/);
    if (start < 0) return null;
    let depth = 0;
    let i = text.indexOf("{", start);
    if (i < 0) return null;
    for (; i < text.length; i++) {
      const c = text[i];
      if (c === "{" && (i === 0 || text[i - 1] !== "\\")) depth++;
      else if (c === "}" && (i === 0 || text[i - 1] !== "\\")) {
        depth--;
        if (depth === 0) return text.slice(start, i + 1).trim();
      }
    }
    return null;
  }
  /**
   * Get BibTeX for a result: try Crossref by DOI (full metadata), then Scholar link/cite page,
   * else minimal entry. Uses background script for .bib URLs; Crossref works on author pages when DOI is present.
   */
  // Returns { bib, source, doi }: source is "crossref", "scholar" or "minimal" (built from the result row).
  async function findBibTeXForPaper(paper, container) {
    const resolveUrl = (href, base) => {
      if (!href) return null;
      try {
        return new URL(href, base || window.location.href).href;
      } catch {
        return href;
      }
    };
    let doi = container ? extractDOIFromResult(container) : null;
    if (!doi && paper.url) {
      const m = String(paper.url).match(/10\.\d{4,}\/[^\s"'<>?#]+/i);
      if (m) doi = m[0].toLowerCase().trim();
    }
    // 0) Crossref API by DOI (full BibTeX with pages, full names) – works on author page when DOI is present
    if (doi) {
      try {
        const enc = encodeURIComponent(doi);
        const r = await fetchBibStep(`https://api.crossref.org/works/${enc}/transform/application/x-bibtex`, {
          headers: { Accept: "application/x-bibtex" }
        });
        if (r.ok) {
          const body = await r.text();
          if (body && /@\s*\w+\s*\{/.test(body)) return { bib: body.trim(), source: "crossref", doi };
        }
      } catch {
        // fall through
      }
    }
    // Resolve cluster ID: from paper first, then from "Cited by" link in container (author profile rows use same cites= param)
    let clusterId = paper.clusterId;
    if (!clusterId && container) {
      const citeLink = container.querySelector('a[href*="cites="]');
      if (citeLink) clusterId = extractClusterIdFromUrl(tryGetHref(citeLink));
    }
    // 1) Look for existing BibTeX link in the result row (when user has "Show links to import into BibTeX")
    if (container) {
      const bibLink = container.querySelector('a[href*="scholar.bib"], a[href*="bibtex"]');
      const byText = Array.from(container.querySelectorAll("a")).find(
        (a) => /import into bibtex|bibtex/i.test(text(a))
      );
      const href = (bibLink || byText)?.getAttribute?.("href");
      if (href) {
        const absUrl = resolveUrl(href);
        const body = await fetchBibViaBackground(absUrl);
        if (body) return { bib: body, source: "scholar", doi };
        try {
          const r = await fetchBibStep(absUrl);
          if (r.ok) {
            const body2 = await r.text();
            if (/@\s*\w+\s*\{/.test(body2)) return { bib: body2.trim(), source: "scholar", doi };
          }
        } catch {
          // fall through
        }
      }
    }
    // 2) Fetch cite page and parse for BibTeX link or raw text
    if (clusterId) {
      const citeUrl = `https://scholar.google.com/scholar?q=info:${clusterId}:scholar.google.com/&output=cite`;
      try {
        const r = await fetchBibStep(citeUrl);
        if (!r.ok) throw new Error("Cite page failed");
        const html = await r.text();
        const doc = new DOMParser().parseFromString(html, "text/html");
        const bibAnchor = doc.querySelector('a[href*="scholar.bib"]') ||
          Array.from(doc.querySelectorAll("a")).find((a) => /import into bibtex|bibtex/i.test(a.textContent || ""));
        const bibHref = bibAnchor?.getAttribute?.("href");
        if (bibHref) {
          const bibUrl = resolveUrl(bibHref, citeUrl);
          const body = await fetchBibViaBackground(bibUrl);
          if (body) return { bib: body, source: "scholar", doi };
          try {
            const bibRes = await fetchBibStep(bibUrl);
            if (bibRes.ok) {
              const body2 = await bibRes.text();
              if (/@\s*\w+\s*\{/.test(body2)) return { bib: body2.trim(), source: "scholar", doi };
            }
          } catch {
            // fall through
          }
        }
        const textarea = doc.querySelector("textarea");
        if (textarea) {
          const raw = (textarea.value || textarea.textContent || "").trim();
          const entry = extractOneBibTeXEntry(raw);
          if (entry) return { bib: entry, source: "scholar", doi };
        }
        const pre = doc.querySelector("pre");
        if (pre) {
          const raw = (pre.textContent || "").trim();
          const entry = extractOneBibTeXEntry(raw);
          if (entry) return { bib: entry, source: "scholar", doi };
        }
        const bodyHtml = doc.body?.innerHTML || "";
        const bodyText = doc.body?.innerText || "";
        for (const raw of [bodyHtml, bodyText]) {
          const entry = extractOneBibTeXEntry(raw);
          if (entry) return { bib: entry, source: "scholar", doi };
        }
        // 3) Try direct .bib URL from cluster ID (Scholar sometimes injects the link via JS)
        const directBibUrl = `https://scholar.googleusercontent.com/scholar.bib?q=info:${clusterId}:scholar.google.com/&output=citation`;
        const body = await fetchBibViaBackground(directBibUrl);
        if (body) return { bib: body, source: "scholar", doi };
      } catch {
        // fall through to fallback
      }
    }
    return { bib: buildMinimalBibTeX(paper), source: "minimal", doi };
  }
  function clearBibAuthorNotice(host) {
    host?.querySelector?.(":scope > .su-bib-author-notice")?.remove();
  }
  /** Crossref's author list for a DOI (same request as the Crossref signal), or null. */
  async function fetchCrossrefAuthors(doi) {
    const url = `https://api.crossref.org/works/${encodeURIComponent(doi)}?mailto=scholar-extension@local`;
    const data = await fetchExternalJson(url, { timeoutMs: 8000 });
    const authors = data?.message?.author;
    return Array.isArray(authors) ? authors : null;
  }
  async function checkBibAuthorsWithCrossref(bib, doi, host) {
    if (!host) return;
    const authors = await fetchCrossrefAuthors(doi);
    if (!authors || !authors.length) return;
    const mod = await importModuleWithRetry("dist/common/bibtex.js");
    const check = mod.checkBibAuthorsAgainstCrossref(bib, authors);
    if (!check.flagged) return;
    clearBibAuthorNotice(host);
    const notice = document.createElement("div");
    notice.className = "su-bib-author-notice";
    notice.setAttribute("role", "status");
    const msg = document.createElement("span");
    msg.className = "su-bib-author-notice-text";
    msg.textContent = "Scholar may be missing an author.";
    const detail = [];
    if (check.missing > 0) detail.push(`Crossref lists ${check.crossrefCount} authors, the BibTeX has ${check.bibCount}.`);
    if (check.truncated.length) detail.push(`Shortened name: ${check.truncated.join(", ")}.`);
    msg.title = detail.join(" ");
    const fix = document.createElement("button");
    fix.type = "button";
    fix.className = "su-bib-author-notice-btn";
    fix.textContent = "Fix authors";
    fix.title = "Replace the author field with Crossref's list and copy the BibTeX again";
    fix.addEventListener("click", async (ev) => {
      ev.stopPropagation();
      try {
        await navigator.clipboard.writeText(mod.fixBibAuthors(bib, authors));
        msg.textContent = "Authors fixed from Crossref. BibTeX copied.";
        msg.title = "";
        fix.remove();
      } catch {
        msg.textContent = "Could not copy. Try again.";
      }
    });
    const close = document.createElement("button");
    close.type = "button";
    close.className = "su-bib-author-notice-close";
    close.textContent = "\u00d7";
    close.setAttribute("aria-label", "Dismiss");
    close.addEventListener("click", (ev) => { ev.stopPropagation(); notice.remove(); });
    notice.append(msg, fix, close);
    host.appendChild(notice);
  }
  function computeKey({ clusterId, url, title, authors, year }) {
    if (clusterId) return `cid:${clusterId}`;
    if (url) return `url:${url}`;
    const norm = [title, authors, year]
      .map((x) =>
        String(x || "")
          .toLowerCase()
          .replace(/[^a-z0-9]+/g, " ")
          .trim()
      )
      .filter(Boolean)
      .join("|");
    return `fp:${norm.slice(0, 200)}`;
  }
  function extractPaperFromResult(gsR, opts = {}) {
    const allowCrossResult = opts.allowCrossResult !== false;
    const deepScan = opts.deepScan !== false;
    const titleEl = gsR.querySelector(".gs_rt");
    const titleLink = titleEl?.querySelector("a");
    const title = text(titleEl).replace(/^\[[^\]]+\]\s*/g, "").trim();
    const url = tryGetHref(titleLink);
    // Try to find authors/venue - might be in .gs_a or other locations for multi-version papers
    // For multi-version papers, the structure can be different - try multiple strategies
    let authorsVenueEl = gsR.querySelector(".gs_a");
    let authorsVenue = "";
    // Strategy 1: Try .gs_a directly in the result
    if (authorsVenueEl) {
      authorsVenue = text(authorsVenueEl);
    }
    // Strategy 2: For multi-version papers, look in .gs_ri nested structure
    if (!authorsVenue) {
      const gsRi = gsR.querySelector(".gs_ri");
      if (gsRi) {
        authorsVenueEl = gsRi.querySelector(".gs_a");
        if (authorsVenueEl) {
          authorsVenue = text(authorsVenueEl);
        }
      }
    }
    // Strategy 3: If venue is truncated or missing, try to find it from other *versions of the same paper* only.
    // (Do not borrow from a different paper, or stitched rows would all get the first row's badge.)
    const flLinks = findFlLinks(gsR);
    const gsRClusterId = extractClusterIdFromUrl(flLinks.citedByUrl) || gsR.getAttribute("data-cid") || null;
    const gsRDataCid = gsR.getAttribute("data-cid");
    if (allowCrossResult && (!authorsVenue || authorsVenue.includes("…") || authorsVenue.length < 20)) {
      const parent = gsR.closest("#gs_res_ccl_mid, #gs_res_ccl");
      if (parent) {
        const allResults = Array.from(parent.querySelectorAll(".gs_r"));
        for (const otherResult of allResults) {
          if (otherResult === gsR) continue;
          const otherCid = otherResult.getAttribute("data-cid");
          const otherCited = findFlLinks(otherResult).citedByUrl;
          const otherClusterId = extractClusterIdFromUrl(otherCited) || otherCid || null;
          const samePaper = (gsRClusterId && gsRClusterId === otherClusterId) ||
            (gsRDataCid && gsRDataCid === otherCid);
          if (!samePaper) continue;
          const otherVenueEl = otherResult.querySelector(".gs_a") ||
            otherResult.querySelector(".gs_ri .gs_a");
          if (otherVenueEl) {
            const otherVenue = text(otherVenueEl);
            if (otherVenue && !otherVenue.includes("…") &&
                otherVenue.length > (authorsVenue?.length || 0) &&
                (otherVenue.includes("Journal") || otherVenue.includes("Conference") ||
                 otherVenue.match(/,\s*(19|20)\d{2}/))) {
              authorsVenue = otherVenue;
              authorsVenueEl = otherVenueEl;
              break;
            }
          }
        }
      }
    }
    // Strategy 4: Look for text patterns that suggest author/venue info
    if (deepScan && (!authorsVenue || authorsVenue.includes("…"))) {
      // Try to find text that looks like "Author - Journal, Year" or "Journal, Year"
      const allElements = Array.from(gsR.querySelectorAll("div, span, p"));
      for (const el of allElements) {
        const txt = text(el);
        // Look for patterns: contains " - " or contains ", 20XX" or ", 19XX"
        if (txt && (txt.includes(" - ") || /,\s*(19|20)\d{2}/.test(txt))) {
          // Check if it's a reasonable length and contains journal-like info
          if (txt.length > 15 && txt.length < 300 && !txt.includes("Cited by") && !txt.includes("…")) {
            authorsVenue = txt;
            authorsVenueEl = el;
            break;
          }
        }
      }
    }
    // Strategy 5: Extract from the entire result text if nothing else works
    if (deepScan && (!authorsVenue || authorsVenue.includes("…"))) {
      const fullText = text(gsR);
      // Try to extract author/venue line from full text
      const lines = fullText.split("\n").map(l => l.trim()).filter(l => l.length > 0);
      for (const line of lines) {
        if ((line.includes(" - ") || /,\s*(19|20)\d{2}/.test(line)) && 
            !line.includes("…") && !line.includes("Cited by")) {
          if (line.length > 15 && line.length < 300) {
            authorsVenue = line;
            break;
          }
        }
      }
    }
    const snippet = text(gsR.querySelector(".gs_rs"));
    const pdfLink = firstFileColumnLink(gsR.querySelectorAll(".gs_or_ggsm a, .gs_ggs a"));
    const pdfUrl = tryGetHref(pdfLink);
    const { citedByUrl, versionsUrl, relatedUrl } = flLinks;
    const clusterId =
      extractClusterIdFromUrl(citedByUrl) || gsR.getAttribute("data-cid") || null;
    const year = parseYear(authorsVenue);
    const venue = extractVenueFromAuthorsVenue(authorsVenue);
    const key = computeKey({ clusterId, url, title, authors: authorsVenue, year });
    return {
      key,
      title,
      url,
      authorsVenue,
      venue,
      year,
      snippet,
      pdfUrl,
      citedByUrl,
      versionsUrl,
      relatedUrl,
      clusterId,
      sourcePageUrl: window.location.href,
      _authorsVenueEl: authorsVenueEl
    };
  }
  function extractPaperFromResultFast(gsR) {
    return extractPaperFromResult(gsR, { allowCrossResult: false, deepScan: false });
  }
  // A profile row's title without the "Code" badge, which renderArtifactBadges puts inside the title link.
  function profileRowTitle(gscTr) {
    const titleEl = gscTr.querySelector(".gsc_a_at");
    if (!titleEl?.querySelector(".su-artifact-badge")) return text(titleEl).trim();
    const copy = titleEl.cloneNode(true);
    copy.querySelectorAll(".su-artifact-badge").forEach((el) => el.remove());
    return text(copy).trim();
  }
  function extractPaperFromAuthorProfile(gscTr) {
    // Author profile pages use .gsc_a_tr table rows
    const titleEl = gscTr.querySelector(".gsc_a_at");
    const titleLink = titleEl;
    const title = profileRowTitle(gscTr);
    const url = tryGetHref(titleLink);
    // Author profile pages structure:
    // - Title is in .gsc_a_at (within td.gsc_a_t)
    // - Authors are in div.gs_gray (first one, within td.gsc_a_t)
    // - Venue/journal info is in div.gs_gray (second one, within td.gsc_a_t)
    // - Cited by is in td.gsc_a_c
    // - Year is in td.gsc_a_y
    const titleCell = gscTr.querySelector(".gsc_a_t");
    const grayDivs = titleCell ? Array.from(titleCell.querySelectorAll("div.gs_gray")) : [];
    let authorsVenue = "";
    let authors = "";
    let venueText = "";
    if (grayDivs.length >= 1) {
      authors = text(grayDivs[0]).trim();
    }
    if (grayDivs.length >= 2) {
      venueText = text(grayDivs[1]).trim();
      // Combine authors and venue for compatibility
      authorsVenue = authors ? `${authors} - ${venueText}` : venueText;
    } else if (grayDivs.length === 1) {
      // Fallback: if only one div, try to extract from it
      authorsVenue = text(grayDivs[0]);
    }
    // Year is in .gsc_a_y
    const yearEl = gscTr.querySelector(".gsc_a_y");
    const yearText = text(yearEl);
    const year = parseYear(yearText || venueText || authorsVenue);
    // Extract venue - prefer the venueText if we found it separately
    let venue;
    if (venueText) {
      // Try extracting from the venue text directly
      venue = extractVenueFromAuthorsVenue(venueText);
      // If that doesn't work, try with the full authorsVenue
      if (!venue) {
        venue = extractVenueFromAuthorsVenue(authorsVenue);
      }
    } else {
      venue = extractVenueFromAuthorsVenue(authorsVenue);
    }
    // Cited by link is in .gsc_a_c
    const citedByCell = gscTr.querySelector(".gsc_a_c");
    const citedByLink = citedByCell?.querySelector("a.gsc_a_ac");
    const citedByUrl = tryGetHref(citedByLink);
    const clusterId = extractClusterIdFromUrl(citedByUrl);
    const key = computeKey({ clusterId, url, title, authors: authorsVenue, year });
    return {
      key,
      title,
      url,
      authorsVenue,
      venue,
      year,
      snippet: "",
      pdfUrl: null,
      citedByUrl,
      versionsUrl: null,
      relatedUrl: null,
      clusterId,
      sourcePageUrl: window.location.href,
      _venueDiv: grayDivs.length >= 2 ? grayDivs[1] : null // Store venue div for badge insertion
    };
  }
  function normalizeAuthorForHide(s) {
    return String(s || "").toLowerCase().replace(/\s+/g, " ").trim();
  }
  function shouldHide(paper, settings, qIndex, state) {
    const titleReStr = String(settings.hideTitleRegex || "").trim();
    const authorsReStr = String(settings.hideAuthorsRegex || "").trim();
    let titleRe = null;
    let authorsRe = null;
    try {
      if (titleReStr) titleRe = new RegExp(titleReStr, "i");
    } catch {}
    try {
      if (authorsReStr) authorsRe = new RegExp(authorsReStr, "i");
    } catch {}
    if (titleRe && titleRe.test(paper.title || "")) return true;
    if (authorsRe && authorsRe.test(paper.authorsVenue || "")) return true;
    if (state?.hiddenPapers?.has(paper.key)) return true;
    const venueNorm = normalizeVenueName(paper.venue);
    // A venue hidden before accents were folded is stored under its older key.
    if (venueNorm && state?.hiddenVenues?.size && (state.hiddenVenues.has(venueNorm) || state.hiddenVenues.has(legacyVenueKey(paper.venue)))) return true;
    const authorsPart = (paper.authorsVenue || "").split(/\s*[-–—]\s*/)[0] || "";
    const authors = authorsPart.split(/\s*,\s*|\s+and\s+/i).map((a) => a.trim()).filter(Boolean);
    for (const a of authors) {
      const an = normalizeAuthorForHide(a);
      if (an && state?.hiddenAuthors?.has(an)) return true;
    }
    return false;
  }
  // Wrap keyword matches in span.su-hl by splitting text nodes, so markup (hrefs, attributes) is never touched.
  function highlightTextNodes(root, regexes) {
    const walker = document.createTreeWalker(root, 4 /* NodeFilter.SHOW_TEXT */);
    const nodes = [];
    while (walker.nextNode()) nodes.push(walker.currentNode);
    for (const node of nodes) {
      const segs = splitTextByRegexes(node.nodeValue, regexes);
      if (!segs.some((s) => s.hit)) continue;
      const frag = document.createDocumentFragment();
      for (const seg of segs) {
        if (seg.hit) {
          const span = document.createElement("span");
          span.className = "su-hl";
          span.textContent = seg.text;
          frag.appendChild(span);
        } else {
          frag.appendChild(document.createTextNode(seg.text));
        }
      }
      node.replaceWith(frag);
    }
  }
  function highlightKeywords(container, state, isAuthorProfile = false) {
    const settings = state?.settings || {};
    const kws = state?.keywordHighlights || [];
    const regexes = state?.keywordHighlightRegexes || [];
    const hlKey = state?.keywordHighlightKey || "";
    const applyCue = !!settings.showSnippetCueEmphasis;
    const targetEls = isAuthorProfile
      ? [container.querySelector(".gsc_a_at")].filter(Boolean)
      : [container.querySelector(".gs_rt"), container.querySelector(".gs_rs")].filter(Boolean);
    for (const el of targetEls) {
      if (!kws.length && !applyCue) {
        if (el.__suOrigHTMLRaw !== undefined && el.dataset.suHlKey) {
          el.innerHTML = el.__suOrigHTMLRaw;
          delete el.dataset.suHlKey;
        }
        continue;
      }
      if (el.dataset.suHlKey === hlKey) continue;
      if (el.__suOrigHTMLRaw === undefined) el.__suOrigHTMLRaw = el.innerHTML;
      const isSnippet = el.classList && el.classList.contains("gs_rs");
      const hasDynamicSnippet = isSnippet && !!el.querySelector("[class*='gs_fma']");
      if (hasDynamicSnippet) {
        if (el.__suOrigHTMLRaw === undefined) el.__suOrigHTMLRaw = el.innerHTML;
        if (el.innerHTML !== el.__suOrigHTMLRaw) el.innerHTML = el.__suOrigHTMLRaw;
        el.dataset.suHlKey = hlKey;
        continue;
      }
      const baseHtml = isSnippet && applyCue
        ? applySnippetCueEmphasis(el.textContent || "")
        : el.__suOrigHTMLRaw;
      el.innerHTML = baseHtml;
      if (regexes.length) highlightTextNodes(el, regexes);
      el.dataset.suHlKey = hlKey;
    }
  }
  function createButton(label, { danger = false, act } = {}) {
    const b = document.createElement("button");
    b.type = "button";
    b.className = `su-btn${danger ? " su-danger" : ""}`;
    b.textContent = label;
    if (act) b.dataset.act = act;
    return b;
  }
  function renderLockedFeature(featureName, description) {
    return `
      <div class="su-locked-feature">
        <div class="su-locked-feature-badge">Pro</div>
        <div class="su-locked-feature-desc">${description}</div>
        <button type="button" class="su-locked-feature-trial" data-start-trial="1">Try free for ${trialDays} days</button>
        <button type="button" class="su-locked-feature-unlock" data-unlock-feature="${featureName}">Unlock</button>
      </div>
    `;
  }
  function bindIdeaLineageButton(btn, container) {
    if (!btn || btn.dataset.suLineageBound === "1") return;
    btn.dataset.suLineageBound = "1";
    btn.addEventListener("click", async (e) => {
      e.preventDefault();
      e.stopPropagation();
      const entitlement = await getEntitlementStatus();
      if (!entitlement.paid) {
        promptPro({ featureId: "citationLineage" });
        return;
      }
      const p = getCachedAuthorPaper(container) || extractPaperFromResult(container);
      if (!p) return;
      const prevText = btn.textContent;
      btn.textContent = "Loading…";
      btn.disabled = true;
      try {
        await openIdeaLineageOverlay(container, p);
      } catch (_) {
        // Ignore; overlay handles errors.
      } finally {
        btn.textContent = prevText;
        btn.disabled = false;
      }
    });
  }
  function extensionVersion() {
    try { return chrome.runtime?.getManifest?.()?.version || ""; } catch { return ""; }
  }
  /** What the popover and the "+N" rows know beyond the badge: imported file years, and the version for a report. */
  function badgeSourceMeta(state) {
    return { quartilesMeta: state?.quartilesMeta, jcrMeta: state?.jcrMeta, extensionVersion: extensionVersion() };
  }
  // ── Your own SJR quartile ──────────────────────────────────────────────────
  // Saving changes settings, which redraws every row in every tab (storage.onChanged). The redraw removes the open
  // popover, so the row the choice was made on is remembered and its note is opened again with focus in it.
  let pendingQuartileFix = null;
  function quartileFixFor(badge, state, container) {
    const fix = quartileCorrection?.(badge, state.qIndex);
    if (!fix) return null;
    fix.meta = state.quartilesMeta;
    fix.onChoose = async (quartile) => {
      try {
        await updateSettings((current) => {
          const before = current.qualityQuartiles || "";
          const after = quartile ? setQuartileRow(before, fix.key, quartile) : removeQuartileRow(before, fix.key);
          if (after === before) return null;
          pendingQuartileFix = { container, text: after };
          return { qualityQuartiles: after };
        });
      } catch (e) {
        pendingQuartileFix = null;
        throw e;
      }
    };
    return fix;
  }
  function reopenQuartileNote(container, state) {
    // Only the redraw made from the saved text: an unrelated redraw that runs first must not use this up.
    if (pendingQuartileFix?.container !== container || pendingQuartileFix.text !== (state.settings.qualityQuartiles || "")) return;
    pendingQuartileFix = null;
    let scope = container.querySelector(".su-quality .su-badge.su-quartile");
    if (scope) {
      scope.suOpenPopover?.();
    } else {
      // The new value can move the badge behind "+N".
      const more = container.querySelector(".su-quality .su-badge-more");
      more?.click();
      scope = more && openBadgePopover?.panel.querySelector(".su-badge.su-quartile")?.closest("li");
      scope?.querySelector(".su-row-choices-toggle")?.click();
    }
    scope?.querySelector(".su-badge-differs-toggle")?.click();
    const target = scope?.querySelector(".su-quartile-fix-undo") || scope?.querySelector('.su-quartile-fix button[aria-pressed="true"]');
    target?.focus({ preventScroll: true });
  }

  function createBadgeTooltip(badge, sourceMeta, correction) {
    if (!badge.metadata) return null;
    const tooltip = document.createElement("div");
    tooltip.className = "su-badge-tooltip";
    const meta = badge.metadata;
    const parts = [];
    // Add system name
    if (meta.system) {
      parts.push(`<strong>${meta.system}</strong>`);
    }
    // Add rank/quartile information
    if (meta.rank) {
      parts.push(`Rank: <strong>${meta.rank}</strong>`);
    }
    if (meta.quartile) {
      parts.push(`Quartile: <strong>${meta.quartile.toUpperCase()}</strong>`);
    }
    // Add JCR-specific metrics
    if (badge.kind === "jcr" && meta.jcrData) {
      const jcr = meta.jcrData;
      if (jcr.jif !== undefined && jcr.jif !== null) {
        parts.push(`JIF: ${parseFloat(jcr.jif).toFixed(3)}`);
      }
      if (jcr.jci !== undefined && jcr.jci !== null) {
        parts.push(`JCI: ${parseFloat(jcr.jci).toFixed(3)}`);
      }
      if (jcr.ais !== undefined && jcr.ais !== null) {
        parts.push(`AIS: ${parseFloat(jcr.ais).toFixed(3)}`);
      }
      if (jcr.fiveYJif !== undefined && jcr.fiveYJif !== null) {
        parts.push(`5-Year JIF: ${parseFloat(jcr.fiveYJif).toFixed(3)}`);
      }
      if (jcr.category) {
        parts.push(`Category: ${jcr.category}`);
      }
    }
    // Add specific metric values if available
    if (meta.jif !== undefined && meta.jif !== null) {
      parts.push(`JIF: ${parseFloat(meta.jif).toFixed(3)}`);
    }
    if (meta.jci !== undefined && meta.jci !== null) {
      parts.push(`JCI: ${parseFloat(meta.jci).toFixed(3)}`);
    }
    if (meta.ais !== undefined && meta.ais !== null) {
      parts.push(`AIS: ${parseFloat(meta.ais).toFixed(3)}`);
    }
    if (meta.fiveYJif !== undefined && meta.fiveYJif !== null) {
      parts.push(`5-Year JIF: ${parseFloat(meta.fiveYJif).toFixed(3)}`);
    }
    if (badge.kind === "h5" && meta.h5 != null) {
      parts.push(`h5-index: <strong>${meta.h5}</strong>`);
    }
    if (badge.kind === "if" && meta.impact != null) {
      const val = Number(meta.impact);
      if (Number.isFinite(val)) parts.push(`Impact Factor: <strong>${val.toFixed(1)}</strong>`);
    }
    // A prefix match can land on a different venue that shares a name start; say which entry it was so a wrong
    // badge is visible rather than silently trusted.
    if (meta.nearMatch && meta.nearMatchVetted) {
      parts.push(`<span class="su-badge-near">Listed as "${escapeHtml(meta.nearMatch)}".</span>`);
    } else if (meta.nearMatch) {
      const read = escapeHtml(meta.venueRead || "");
      parts.push(meta.nearMatchCount > 1
        ? `<span class="su-badge-near">Close match, not exact. ${meta.nearMatchCount} list entries begin with "${read}" (one is "${escapeHtml(meta.nearMatch)}") and all give this value.</span>`
        : `<span class="su-badge-near">Close match, not exact. This result's venue reads "${read}"; the list entry is "${escapeHtml(meta.nearMatch)}". If those are different venues, ignore this badge.</span>`);
    }
    // Impact factor and quartile values come from published yearly lists, not a live feed. The source table below
    // names the edition; this line says why a recent change in a journal's value will not show yet.
    if (["if", "quartile", "jcr"].includes(badge.kind)) {
      parts.push(`<span class="su-badge-near">Yearly published list, not live data. The edition is named below.</span>`);
    }
    tooltip.innerHTML = parts.join("<br>");
    // Which list, which edition, the quartile's subject category, and Scholar's venue against the matched entry.
    const source = renderBadgeExplanation?.(document, badge, sourceMeta);
    if (source) tooltip.appendChild(source);
    // Two choices: "Wrong journal matched?" opens a prefilled GitHub issue (venue strings, list, edition, rank, version
    // only); "Rank looks different elsewhere" explains in place.
    const report = source ? renderWrongMatchLink?.(document, badge, sourceMeta) : null;
    if (report) {
      tooltip.appendChild(report);
      tooltip.classList.add("su-badge-tooltip-interactive");
      const differs = renderRankDiffers?.(document, badge, {
        correction,
        onOpenOptions: () => chrome.runtime.sendMessage({ action: "openOptionsPage" }),
        // The popover grew or shrank: the badge's hover wiring places it again.
        onToggle: () => tooltip.dispatchEvent(new CustomEvent("su-popover-resize"))
      });
      if (differs) tooltip.appendChild(differs);
    }
    return tooltip;
  }
  function buildMarkdownFromRow(row, isAuthorProfile) {
    const p = isAuthorProfile ? getCachedAuthorPaper(row) : extractPaperFromResult(row);
    const snippetText = getSnippetText(row);
    const authorsPart = (p.authorsVenue || "").split(/\s*[-–—]\s*/)[0]?.trim() || "";
    const year = p.year != null ? String(p.year).replace(/\D/g, "").slice(0, 4) : "";
    const link = (p.url || "").trim() || "#";
    const title = (p.title || "Untitled").trim();
    const abstract = (snippetText || "").trim() || "";
    const lines = [
      `**Title:** [${title}](${link})`,
      `**Authors:** ${authorsPart || "—"}`,
      `**Year:** ${year || "—"}`,
      abstract ? `**Abstract:** ${abstract}` : "",
      "#tags: [[Topic]] [[Scholar]]"
    ].filter(Boolean);
    return lines.join("\n");
  }
  function ensureSearchAbstractToggle(container) {
    if (!container) return;
    const existingToggles = container.querySelectorAll(".su-abstract-toggle");
    const existingPanels = container.querySelectorAll(".su-abstract-panel");
    const existingWraps = container.querySelectorAll(".su-abstract-wrap");
    if (existingToggles.length === 1 && existingPanels.length === 1 && existingWraps.length === 1) return;
    if (existingToggles.length || existingPanels.length || existingWraps.length) {
      existingToggles.forEach((el) => el.remove());
      existingPanels.forEach((el) => el.remove());
      existingWraps.forEach((el) => el.remove());
    }
    const fma = container.querySelector(".gs_fma");
    const raw = fma ? (fma.textContent || "").trim() : "";
    const hasFmaText = raw.length >= 40;
    if (hasFmaText) fma.classList.add("su-abstract-hidden");
    const snippetEl = container.querySelector(".gs_rs");
    const snippetText = snippetEl ? (snippetEl.textContent || "").trim() : "";
    const hasSnippetText = snippetText.length >= 40;
    if (!hasFmaText && hasSnippetText) snippetEl.classList.add("su-snippet-hidden");
    const wrap = document.createElement("div");
    wrap.className = "su-abstract-wrap su-abstract-wrap-panel";
    const toggle = document.createElement("button");
    toggle.type = "button";
    toggle.className = "su-abstract-toggle su-badge";
    toggle.setAttribute("aria-expanded", "false");
    toggle.textContent = "Abstract ▾";
    const panel = document.createElement("div");
    panel.className = "su-abstract-panel";
    if (hasFmaText) panel.textContent = raw.replace(/^Abstract\s*/i, "");
    else if (hasSnippetText) panel.textContent = snippetText;
    else panel.textContent = "";
    if (hasSnippetText && !hasFmaText) panel.dataset.suSnippetFallback = "1";
    toggle.addEventListener("click", async () => {
      const isOpen = container.classList.toggle("su-abstract-open");
      toggle.setAttribute("aria-expanded", isOpen ? "true" : "false");
      toggle.textContent = isOpen ? "Abstract ▴" : "Abstract ▾";
      if (!isOpen) return;
      if (panel.textContent && panel.dataset.suFetchDone === "1") return;
      const titleLink = container.querySelector(".gs_rt a");
      let url = titleLink?.href || "";
      if (url) url = resolveScholarRedirectUrl(url);
      if (!url) {
        panel.textContent = "Abstract unavailable.";
        return;
      }
      toggle.textContent = "Abstract …";
      try {
        const res = await chrome.runtime.sendMessage({ action: "fetchSnippet", url });
        const summary = res?.ok && res.html ? parseAbstractFromHtml(res.html) : null;
        if (summary) {
          if (
            panel.dataset.suSnippetFallback === "1" &&
            summary.length > (panel.textContent || "").length + 80
          ) {
            panel.textContent = summary;
          } else if (!panel.textContent) {
            panel.textContent = summary;
          }
        } else if (!panel.textContent) {
          panel.textContent = "Abstract unavailable.";
        }
        panel.dataset.suFetchDone = "1";
        if (panel.dataset.suSnippetFallback === "1") {
          const paper = getCachedPaperFast(container) || extractPaperFromResult(container);
          const title = paper?.title || "";
          const year = Number(paper?.year) || null;
          const authorName = pickFirstAuthorName(paper);
          const oa = await fetchOpenAlexAbstractForTitle(title, year, authorName);
          if (oa && oa.length > (panel.textContent || "").length + 80) {
            panel.textContent = oa;
          }
        }
      } catch {
        if (!panel.textContent) panel.textContent = "Abstract unavailable.";
      } finally {
        toggle.textContent = "Abstract ▴";
      }
    });
    const grid = getOrCreateSearchActionGrid(container);
    if (grid) {
      placeInSearchActionGrid(grid, toggle, "abstract");
    } else {
      wrap.appendChild(toggle);
    }
    wrap.appendChild(panel);
    const quality = container.querySelector(".su-quality");
    if (quality) {
      quality.appendChild(wrap);
      return;
    }
    const snippet = container.querySelector(".gs_rs");
    if (snippet) {
      snippet.insertAdjacentElement("afterend", wrap);
      return;
    }
    const meta = container.querySelector(".gs_a");
    if (meta) {
      meta.insertAdjacentElement("afterend", wrap);
      return;
    }
    const gsRi = container.querySelector(".gs_ri");
    if (gsRi) {
      gsRi.appendChild(wrap);
      return;
    }
    container.appendChild(wrap);
  }
  // Every result gets the same action column, in the same place: the first child of the row, floated into the
  // slot where Scholar puts its file links. It used to sit inside whichever link line came first (the file column
  // on some rows, the footer on others), so it moved from row to row.
  function getOrCreateSearchActionGrid(container) {
    if (!container || !container.querySelector(".gs_ri")) return null;
    let grid = container.querySelector(":scope > .su-search-action-grid");
    if (!grid) {
      grid = document.createElement("div");
      grid.className = "su-search-action-grid";
      grid.setAttribute("role", "group");
      grid.setAttribute("aria-label", "Actions for this paper");
      // Citations a year and the Emerging line: read-only figures, as plain text under the buttons.
      const metrics = document.createElement("div");
      metrics.className = "su-row-metrics";
      grid.appendChild(metrics);
      container.insertBefore(grid, container.firstChild);
      container.classList.add("su-has-actions");
    }
    const bar = container.querySelector(".su-btnbar");
    if (bar && bar.parentElement !== grid) grid.appendChild(bar);
    if (bar) {
      for (const btn of bar.querySelectorAll(".su-btn[data-act]")) {
        placeInSearchActionGrid(grid, btn, btn.dataset.act || "");
      }
      keepAbstractBeforeMore(grid);
    }
    return grid;
  }
  // Each result shows a few actions; the rest sit in its "More" menu, with full labels, so ten results do not
  // carry a hundred buttons between them.
  const SEARCH_ACTION_GRID_SLOTS = {
    openpdf: "1 / 1",
    copybib: "1 / 2",
    abstract: "1 / 3",
    more: "1 / 4"
  };
  // Figures, not actions: they go on the text line under the buttons, in this order.
  const SEARCH_ACTION_METRIC_ORDER = { velocity: 1, spike: 2, emerging: 3 };
  const SEARCH_ACTION_MENU_ITEMS = {
    addqueue: { order: 1, label: "Add to reading queue" },
    copymd: { order: 2, label: "Copy as Markdown" },
    copydoi: { order: 3, label: "Copy DOI" },
    idealineage: { order: 4, label: "Idea lineage" },
    hide: { order: 5, label: "Hide…" },
    remove: { order: 6, label: "Remove from library" }
  };
  /** Says a short result to screen readers through one shared polite live region (buttons also change in place). */
  function announce(message) {
    let region = document.getElementById("su-live-region");
    if (!region) {
      region = document.createElement("div");
      region.id = "su-live-region";
      region.className = "su-visually-hidden";
      region.setAttribute("role", "status");
      region.setAttribute("aria-live", "polite");
      document.body.appendChild(region);
    }
    // Clear first, so the same message twice in a row is read twice.
    region.textContent = "";
    setTimeout(() => { region.textContent = message; }, 50);
  }
  let openActionMenu = null;
  function closeActionMenu({ focusToggle = false } = {}) {
    const m = openActionMenu;
    if (!m) return;
    openActionMenu = null;
    m.menu.hidden = true;
    m.toggle.closest(".gs_r")?.classList.remove("su-row-menu-open");
    m.toggle.setAttribute("aria-expanded", "false");
    document.removeEventListener("click", m.onDocClick, true);
    document.removeEventListener("keydown", m.onKey, true);
    window.removeEventListener("scroll", m.onScroll);
    if (focusToggle) m.toggle.focus();
  }
  function getOrCreateActionMenu(grid) {
    let menu = grid.querySelector(".su-action-menu");
    if (menu) return menu;
    // The toggle and the menu go inside the button bar, so the bar's one click handler still runs every action.
    const bar = grid.querySelector(".su-btnbar") || grid;
    const toggle = document.createElement("button");
    toggle.type = "button";
    toggle.className = "su-btn su-action-more";
    toggle.dataset.slot = "more";
    toggle.textContent = "More ▾";
    toggle.title = "More actions for this paper";
    toggle.setAttribute("aria-haspopup", "true");
    toggle.setAttribute("aria-expanded", "false");
    menu = document.createElement("div");
    menu.className = "su-action-menu";
    menu.hidden = true;
    menu.setAttribute("role", "group");
    menu.setAttribute("aria-label", "More actions");
    toggle.addEventListener("click", (e) => {
      e.stopPropagation();
      const wasOpen = openActionMenu?.menu === menu;
      closeActionMenu();
      closeBadgePopover();
      if (wasOpen) return;
      menu.hidden = false;
      // Lift this result above the ones after it, which otherwise paint over the open menu.
      toggle.closest(".gs_r")?.classList.add("su-row-menu-open");
      // Placed against the window, not the result: Scholar's rows stack above one another, so a menu inside one
      // row would slide under the next row's buttons.
      const r = toggle.getBoundingClientRect();
      const w = menu.offsetWidth || 200;
      menu.style.left = `${Math.max(8, Math.min(window.innerWidth - w - 8, r.right - w))}px`;
      const h = menu.offsetHeight || 200;
      menu.style.top = `${r.bottom + 4 + h > window.innerHeight - 8 ? Math.max(8, r.top - h - 4) : r.bottom + 4}px`;
      toggle.setAttribute("aria-expanded", "true");
      const onDocClick = (ev) => {
        if (menu.contains(ev.target)) {
          // An action ran. Copy actions show their result on the button for a moment before the menu closes.
          const act = ev.target?.closest?.("button[data-act]")?.dataset.act || "";
          if (/^copy/.test(act) || act === "addqueue") setTimeout(() => { if (openActionMenu?.menu === menu) closeActionMenu(); }, 900);
          else closeActionMenu();
          return;
        }
        if (ev.target !== toggle) closeActionMenu();
      };
      const onKey = (ev) => { if (ev.key === "Escape") { ev.stopPropagation(); closeActionMenu({ focusToggle: true }); } };
      const onScroll = () => closeActionMenu();
      openActionMenu = { menu, toggle, onDocClick, onKey, onScroll };
      document.addEventListener("click", onDocClick, true);
      document.addEventListener("keydown", onKey, true);
      window.addEventListener("scroll", onScroll, { passive: true, once: true });
      menu.querySelector("button:not([hidden]):not([style*='display: none'])")?.focus();
    });
    bar.appendChild(toggle);
    bar.appendChild(menu);
    placeInSearchActionGrid(grid, toggle, "more");
    return menu;
  }
  function placeInSearchActionGrid(grid, el, slotName) {
    if (!grid || !el || !slotName) return;
    const item = SEARCH_ACTION_MENU_ITEMS[slotName];
    if (item) {
      const menu = getOrCreateActionMenu(grid);
      if (el.parentElement !== menu) {
        el.textContent = item.label;
        el.dataset.menuOrder = String(item.order);
        el.classList.add("su-action-menu-item");
        el.classList.remove("su-search-grid-item", "su-btn-md", "su-queue-btn");
        el.style.gridArea = "";
        const after = Array.from(menu.children).find((c) => Number(c.dataset.menuOrder || 0) > item.order);
        menu.insertBefore(el, after || null);
      }
      return;
    }
    const metricOrder = SEARCH_ACTION_METRIC_ORDER[slotName];
    if (metricOrder) {
      const metrics = grid.querySelector(":scope > .su-row-metrics");
      if (!metrics) return;
      el.dataset.metricOrder = String(metricOrder);
      el.classList.add("su-row-metric");
      el.style.gridArea = "";
      if (el.parentElement !== metrics) {
        const after = Array.from(metrics.children).find((c) => Number(c.dataset.metricOrder || 0) > metricOrder);
        metrics.insertBefore(el, after || null);
      }
      return;
    }
    const area = SEARCH_ACTION_GRID_SLOTS[slotName];
    if (!area) return;
    if (!el.classList.contains("su-search-grid-item")) el.classList.add("su-search-grid-item");
    el.style.gridArea = area;
    if (el.parentElement !== grid && !grid.contains(el)) {
      grid.appendChild(el);
    }
    if (slotName === "abstract" || slotName === "more") keepAbstractBeforeMore(grid);
  }
  // The grid places the buttons visually; keyboard order follows the DOM, so keep Abstract just before More there too.
  function keepAbstractBeforeMore(grid) {
    const bar = grid.querySelector(":scope > .su-btnbar");
    const abstract = grid.querySelector(".su-abstract-toggle");
    if (!bar || !abstract) return;
    const more = bar.querySelector(":scope > .su-action-more");
    if (abstract.parentElement === bar && abstract.nextElementSibling === more) return;
    bar.insertBefore(abstract, more);
  }
  function resolveScholarRedirectUrl(url) {
    try {
      const u = new URL(url);
      if (!isScholarHostname(u.hostname)) return url;
      const realUrl = u.searchParams.get("url") || u.searchParams.get("q") || "";
      if (!realUrl) return url;
      try {
        return decodeURIComponent(realUrl);
      } catch {
        return realUrl;
      }
    } catch {
      return url;
    }
  }
  function parseAbstractFromHtml(html) {
    if (!html || typeof html !== "string") return null;
    try {
      const doc = new DOMParser().parseFromString(html, "text/html");
      const meta = (name, attr = "name") => doc.querySelector(`meta[${attr}="${name}"]`)?.getAttribute?.("content")?.trim();
      const scholarAbstract =
        doc.querySelector("#gsc_oci_descr") ||
        doc.querySelector(".gsc_oci_abstract") ||
        doc.querySelector("[data-attrid='description']") ||
        doc.querySelector("[data-attrid='abstract']");
      if (scholarAbstract) {
        const t = (scholarAbstract.textContent || "").trim().replace(/\s+/g, " ");
        if (t.length > 50) return t;
      }
      const citation = meta("citation_abstract");
      if (citation) return citation;
      const desc = meta("description");
      if (desc) return desc;
      const og = meta("og:description", "property");
      if (og) return og;
      const abstractEl = doc.querySelector("[id*='abstract' i], [class*='abstract' i]");
      if (abstractEl) {
        const t = (abstractEl.textContent || "").trim().replace(/\s+/g, " ");
        if (t.length > 50) return t;
      }
      return null;
    } catch {
      return null;
    }
  }
  function ensureAuthorAbstractToggle(container, state) {
    if (!container) return;
    const titleLink = container.querySelector(".gsc_a_at");
    if (!titleLink) return;
    let url = titleLink.getAttribute("href") || "";
    if (!url) return;
    if (url.startsWith("/")) {
      try {
        url = new URL(url, window.location.origin).toString();
      } catch {}
    }
    url = resolveScholarRedirectUrl(url);
    if (!url) return;
    const existingToggle = container.querySelector(".su-abstract-toggle");
    const existingPanel = container.querySelector(".su-abstract-panel");
    if (existingToggle && existingPanel) return;
    if (existingToggle) existingToggle.remove();
    if (existingPanel) existingPanel.remove();
    container.querySelectorAll(".su-abstract-wrap").forEach((el) => el.remove());
    const wrap = document.createElement("div");
    wrap.className = "su-abstract-wrap su-abstract-wrap-panel";
    const toggle = document.createElement("button");
    toggle.type = "button";
    toggle.className = "su-abstract-toggle su-badge";
    toggle.setAttribute("aria-expanded", "false");
    toggle.textContent = "Abstract ▾";
    const panel = document.createElement("div");
    panel.className = "su-abstract-panel";
    panel.textContent = "";
    if (container.dataset.suAbstractText) {
      panel.textContent = container.dataset.suAbstractText;
    }
    toggle.addEventListener("click", async () => {
      const isOpen = container.classList.toggle("su-abstract-open");
      toggle.setAttribute("aria-expanded", isOpen ? "true" : "false");
      toggle.textContent = isOpen ? "Abstract ▴" : "Abstract ▾";
      if (!isOpen) return;
      const cachedText = container.dataset.suAbstractText;
      if (cachedText) {
        const livePanel = container.querySelector(".su-abstract-panel");
        if (livePanel) livePanel.textContent = cachedText;
        toggle.textContent = "Abstract ▴";
        return;
      }
      toggle.textContent = "Abstract …";
      const updatePanel = (text) => {
        container.dataset.suAbstractText = text;
        const livePanel = container.querySelector(".su-abstract-panel");
        if (livePanel) livePanel.textContent = text;
      };
      try {
        const res = await chrome.runtime.sendMessage({ action: "fetchSnippet", url });
        const summary = res?.ok && res.html ? parseAbstractFromHtml(res.html) : null;
        updatePanel(summary || "Abstract unavailable.");
      } catch {
        updatePanel("Abstract unavailable.");
      } finally {
        toggle.textContent = "Abstract ▴";
      }
    });
    const grid = getOrCreateAuthorBadgeGrid(container);
    if (grid) {
      placeInAuthorBadgeGrid(grid, toggle, "abstract");
    } else {
      wrap.appendChild(toggle);
    }
    wrap.appendChild(panel);
    const quality = container.querySelector(".su-quality");
    if (quality) {
      quality.appendChild(wrap);
    } else {
      const titleCell = container.querySelector(".gsc_a_t");
      if (titleCell) {
        titleCell.appendChild(wrap);
      } else {
        container.appendChild(wrap);
      }
    }
  }
  // The one accent colour on a row is kept for the top grade of a list (ABS 4*, ABDC A*, VHB A+, FT50, ...): strength 1
  // in badge-prefs.js. Every other badge stays neutral.
  function isTopTierBadge(b) {
    try {
      return !!badgePrefsMod?.badgeStrength && badgePrefsMod.badgeStrength(b) >= 1;
    } catch {
      return false;
    }
  }
  /** Source and year of a ranking ("ABDC Journal Quality List 2022: rank A*"), from badge-prefs.js; "" if not loaded. */
  function rankingSourceLine(b, state) {
    try {
      const meta = { quartilesMeta: state?.quartilesMeta, jcrMeta: state?.jcrMeta };
      return badgePrefsMod?.badgeTooltip ? String(badgePrefsMod.badgeTooltip(b, meta) || "") : "";
    } catch {
      return "";
    }
  }
  /**
   * At most two ranking badges on the row, from the reader's preferred lists; the rest go behind "+N". Pre-print and
   * ACL Findings labels are facts about the paper, not rankings: they stay on the row, outside the two.
   */
  function splitRowBadges(list, state) {
    if (!badgePrefsMod?.splitBadges) return { primary: list, rest: [] };
    try {
      const key = badgePrefsMod.RANKING_PREFS_KEY || "primaryRankings";
      const prefs = state?.settings?.[key] ?? badgePrefsMod.DEFAULT_PRIMARY;
      const out = badgePrefsMod.splitBadges(list, prefs) || {};
      if (!Array.isArray(out.primary) || !Array.isArray(out.rest)) return { primary: list, rest: [] };
      return { primary: out.primary.concat(out.status || []), rest: out.rest };
    } catch {
      return { primary: list, rest: [] };
    }
  }
  function buildMoreBadgesControl(rest, hasPrimary, state) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "su-badge su-badge-more";
    const n = rest.length;
    btn.textContent = hasPrimary ? `+${n}` : `${n} ranking${n === 1 ? "" : "s"}`;
    btn.title = "Show every ranking for this venue, with its source and year";
    btn.setAttribute("aria-label", `${hasPrimary ? `${n} more` : n} ranking${n === 1 ? "" : "s"}: ${rest.map((b) => b.text).join(", ")}`);
    btn.setAttribute("aria-haspopup", "dialog");
    btn.setAttribute("aria-expanded", "false");
    btn.dataset.kinds = rest.map((b) => b.kind).join(" ");
    btn.addEventListener("click", (e) => {
      e.preventDefault();
      e.stopPropagation();
      if (openBadgePopover?.trigger === btn) closeBadgePopover({ focusTrigger: true });
      else openRankingsPopover(btn, rest, state);
    });
    return btn;
  }
  let openBadgePopover = null;
  function closeBadgePopover({ focusTrigger = false } = {}) {
    const p = openBadgePopover;
    if (!p) return;
    openBadgePopover = null;
    p.panel.hidden = true;
    p.trigger.setAttribute("aria-expanded", "false");
    document.removeEventListener("click", p.onDocClick, true);
    document.removeEventListener("keydown", p.onKey, true);
    window.removeEventListener("scroll", p.onScroll);
    if (focusTrigger && p.trigger.isConnected) p.trigger.focus();
  }
  /** The full ranking list for one row, anchored under its "+N" button. One panel serves every row. */
  function openRankingsPopover(trigger, badgesList, state) {
    closeBadgePopover();
    closeActionMenu();
    let panel = document.getElementById("su-rankings-popover");
    if (!panel) {
      panel = document.createElement("div");
      panel.id = "su-rankings-popover";
      panel.className = "su-rankings-popover";
      panel.setAttribute("role", "dialog");
      panel.tabIndex = -1;
      document.body.appendChild(panel);
    }
    panel.textContent = "";
    const venue = trigger.closest(".su-quality")?.getAttribute("data-su-venue") || "";
    panel.setAttribute("aria-label", venue ? `Rankings for ${venue}` : "Rankings for this venue");
    const heading = document.createElement("div");
    heading.className = "su-rankings-popover-title";
    heading.textContent = "All rankings";
    panel.appendChild(heading);
    const list = document.createElement("ul");
    list.className = "su-rankings-popover-list";
    const meta = badgeSourceMeta(state);
    // Under the "+N" button when it fits, else above. When neither side is tall enough (a row's choices are open), the
    // larger side, or the whole window if that is too small, capped and scrolling inside.
    const place = () => {
      const scrolled = panel.scrollTop;
      panel.style.maxHeight = "";
      // Measured from the left edge: further right, a fixed box would wrap narrower than it will be.
      panel.style.left = "8px";
      const r = trigger.getBoundingClientRect();
      const w = panel.offsetWidth || 300;
      const h = panel.offsetHeight || 200;
      panel.style.left = `${Math.max(8, Math.min(window.innerWidth - w - 8, r.left))}px`;
      const roomBelow = window.innerHeight - 8 - (r.bottom + 6);
      const roomAbove = r.top - 6 - 8;
      let below = h <= roomBelow;
      let top = below ? r.bottom + 6 : r.top - h - 6;
      if (!below && h > roomAbove) {
        below = roomBelow >= roomAbove;
        const room = Math.max(roomBelow, roomAbove);
        const roomy = room >= 240;
        top = roomy && below ? r.bottom + 6 : 8;
        panel.style.maxHeight = `${roomy ? room : window.innerHeight - 16}px`;
      }
      panel.style.top = `${top}px`;
      panel.style.transformOrigin = below ? "top left" : "bottom left";
      panel.scrollTop = scrolled;
    };
    // Place the panel again at once, then scroll inside it (never the window) to what was opened.
    const onToggle = (shown, control) => {
      place();
      if (shown.hidden) return;
      const end = shown.offsetTop + shown.offsetHeight + 8;
      if (end > panel.scrollTop + panel.clientHeight) panel.scrollTop = Math.min(control.offsetTop - 6, end - panel.clientHeight);
    };
    const host = trigger.closest(".su-quality");
    const container = host?.closest(".gs_r, tr.gsc_a_tr") || host?.parentElement;
    for (const b of badgesList) {
      const li = document.createElement("li");
      const tag = document.createElement("span");
      tag.className = `su-badge su-${b.kind}${isTopTierBadge(b) ? " su-badge-top" : ""}${b.metadata?.userCorrected ? " su-badge-corrected" : ""}`;
      tag.textContent = b.text;
      const src = document.createElement("span");
      src.className = "su-rankings-popover-source";
      src.textContent = rankingSourceLine(b, state) || b.metadata?.system || "";
      li.append(tag, src);
      const choices = renderRowChoices?.(document, b, {
        meta,
        correction: quartileFixFor(b, state, container),
        onOpenOptions: () => chrome.runtime.sendMessage({ action: "openOptionsPage" }),
        onToggle
      });
      if (choices) li.appendChild(choices);
      list.appendChild(li);
    }
    panel.appendChild(list);
    panel.hidden = false;
    panel.scrollTop = 0;
    place();
    trigger.setAttribute("aria-expanded", "true");
    trigger.setAttribute("aria-controls", panel.id);
    const onDocClick = (ev) => {
      if (panel.contains(ev.target) || ev.target === trigger) return;
      closeBadgePopover();
    };
    const onKey = (ev) => {
      if (ev.key === "Escape") {
        ev.stopPropagation();
        closeBadgePopover({ focusTrigger: true });
      } else if (ev.key === "Tab" && !ev.ctrlKey && !ev.metaKey && !ev.altKey) {
        const active = document.activeElement;
        if (active !== panel && !panel.contains(active)) return;
        // Only what is shown now; moved by hand so links are reached in every browser.
        const stops = [...panel.querySelectorAll("button, a[href]")].filter((el) => el.getClientRects().length);
        const from = active === panel ? (ev.shiftKey ? 0 : -1) : stops.indexOf(active);
        const next = stops[from + (ev.shiftKey ? -1 : 1)];
        if (next) {
          ev.preventDefault();
          next.focus();
        } else {
          // Past either end: close, put focus on the trigger, and let the Tab move on from there.
          closeBadgePopover({ focusTrigger: true });
        }
      }
    };
    // The page moved under the panel: close it, without scrolling back, and do not drop keyboard focus.
    const onScroll = () => {
      const hadFocus = panel.contains(document.activeElement);
      closeBadgePopover();
      if (hadFocus && trigger.isConnected) trigger.focus({ preventScroll: true });
    };
    openBadgePopover = { panel, trigger, onDocClick, onKey, onScroll };
    document.addEventListener("click", onDocClick, true);
    document.addEventListener("keydown", onKey, true);
    window.addEventListener("scroll", onScroll, { passive: true, once: true });
    panel.focus();
  }
  function renderQuality(container, paper, state, isAuthorProfile = false) {
    const venueKey = paper?.venue || "";
    let retracted = false;
    // Find the info element - try multiple strategies for robustness
    let info = null;
    if (isAuthorProfile) {
      const titleCell = getCachedElement(container, ".gsc_a_t");
      // For author profile pages, try to find the venue div first (must belong to this row).
      if (paper._venueDiv && container.contains(paper._venueDiv)) {
        info = paper._venueDiv;
      } else if (titleCell) {
        // Fallback: look for the venue div in the title cell
        const grayDivs = getCachedElements(titleCell, "div.gs_gray");
        if (grayDivs.length >= 2) {
          info = grayDivs[1]; // Second div contains venue info
        } else if (grayDivs.length === 1) {
          info = grayDivs[0];
        } else {
          info = titleCell; // Last resort: append inside title cell
        }
      }
    } else {
      // Strategy 1: Use the stored element from extraction only if it belongs to this container
      if (paper._authorsVenueEl && container.contains(paper._authorsVenueEl)) {
        info = paper._authorsVenueEl;
      }
      // Strategy 2: Try .gs_a first (standard location)
      if (!info) {
        info = getCachedElement(container, ".gs_a");
      }
      // Strategy 3: Try finding it in nested structures (for multi-version papers)
      if (!info) {
        const gsRi = getCachedElement(container, ".gs_ri");
        if (gsRi) {
          info = getCachedElement(gsRi, ".gs_a");
        }
      }
      // Strategy 4: Try finding by looking for elements with author/venue-like patterns
      if (!info && paper.authorsVenue) {
        // Find element that contains the venue text we extracted
        const venueText = paper.authorsVenue;
        const candidates = Array.from(container.querySelectorAll("div, span, p")).filter(el => {
          const txt = text(el);
          // Match if text is exactly the same or contains a significant portion
          return txt === venueText || 
                 (venueText.length > 20 && txt.length > 10 && 
                  (txt.includes(venueText.slice(0, Math.min(30, venueText.length))) ||
                   venueText.includes(txt.slice(0, Math.min(30, txt.length)))));
        });
        if (candidates.length > 0) {
          // Prefer elements with gs_ class names
          info = candidates.find(el => {
            const cls = el.className || "";
            return cls.includes("gs_");
          }) || candidates[0];
        }
      }
      // Strategy 5: Try finding by text pattern matching
      if (!info) {
        const candidates = Array.from(container.querySelectorAll("div, span")).filter(el => {
          const txt = text(el);
          // Look for patterns that suggest author/venue info
          return (txt.includes(" - ") || /,\s*(19|20)\d{2}/.test(txt)) && 
                 txt.length > 10 && txt.length < 300 &&
                 !txt.includes("Cited by") && !txt.includes("All") && !txt.includes("versions");
        });
        if (candidates.length > 0) {
          // Prefer elements that are likely to be the author/venue line
          info = candidates.find(el => {
            const cls = el.className || "";
            return cls.includes("gs_");
          }) || candidates[0];
        }
      }
      // Strategy 6: Last resort - try finding any .gs_a in the container (might be deeply nested)
      if (!info) {
        info = getCachedElement(container, ".gs_a");
      }
    }
    // If still no info element found, try to insert after snippet or other elements
    if (!info) {
      // Try common fallback locations - prefer elements that come after the title
      const fallback = getCachedElement(container, ".gs_rs") || getCachedElement(container, ".gs_ri") || getCachedElement(container, ".gs_fl");
      if (fallback) {
        info = fallback;
      } else {
        // Last resort: insert after title
        const titleEl = getCachedElement(container, ".gs_rt");
        if (titleEl) {
          info = titleEl;
        } else {
          // Can't find insertion point, skip rendering
          return false;
        }
      }
    }
    // Remove ALL existing quality badges to prevent duplicates
    if (openBadgePopover && container.contains(openBadgePopover.trigger)) closeBadgePopover();
    const existingBadges = getCachedElements(container, ".su-quality");
    existingBadges.forEach(badge => badge.remove());
    if (state.settings.showRetractionWatch && state.retractionBloom) {
      const doi = extractDOIFromResult(container);
      if (doi && bloomHasDoi(doi, state.retractionBloom)) retracted = true;
    }
    // Get quality badges (only if enabled), using a per-epoch cache to avoid
    // recomputing the same venue's badges for every result on the page.
    let rawBadges = [];
    if (state.settings.showQualityBadges) {
      if (state.venueQualityCache && state.venueQualityCache.has(venueKey)) {
        rawBadges = state.venueQualityCache.get(venueKey);
      } else {
        rawBadges = qualityBadgesForVenue(venueKey, state.qIndex) || [];
        if (state.venueQualityCache) state.venueQualityCache.set(venueKey, rawBadges);
      }
      const kciBadge = kciBadgeForVenue(venueKey, state.kciIndex);
      if (kciBadge) rawBadges = [...rawBadges, kciBadge];
      const tssciBadge = tssciBadgeForVenue(venueKey, state.tssciIndex);
      if (tssciBadge) rawBadges = [...rawBadges, tssciBadge];
      const customBadge = customBadgeForVenue(venueKey, state.customVenue, state.qIndex);
      if (customBadge) rawBadges = [customBadge, ...rawBadges];
    }
    const allowedKinds = state.settings.qualityBadgeKinds;
    const badges = allowedKinds && typeof allowedKinds === "object"
      ? rawBadges.filter((b) => allowedKinds[b.kind] !== false)
      : rawBadges;
    const citeUrl = !isAuthorProfile && paper ? getCiteUrlForResult(container, paper) : null;
    const showLookupButton = state.settings.showQualityBadges && !badges.length && citeUrl;
    // A venue that matched no list at all gets a quiet "Add to list" chip; saving it redraws via storage.onChanged.
    const addToList = !retracted && shouldOfferAddToList({ venue: venueKey, rawBadges, settings: state.settings, isAuthorProfile })
      ? buildAddToListControl(document, {
        venue: venueKey,
        listName: state.customVenue?.name || "",
        labels: state.customVenue?.labels || [],
        onAdd: (label) => addVenueToStoredList({ getList: getCustomVenueList, setList: setCustomVenueList }, venueKey, label)
      })
      : null;
    if (retracted) {
      const root = document.createElement("div");
      root.className = "su-quality";
      root.setAttribute("data-su-quality", "true");
      const span = document.createElement("span");
      span.className = "su-badge su-retraction-neutral";
      span.textContent = "Potential update/retraction";
      span.title = "Potential update/retraction (from Retraction Watch list). Please verify via DOI or publisher.";
      root.appendChild(span);
      if (isAuthorProfile) {
        let inserted = false;
        try {
          const titleCell = getCachedElement(container, ".gsc_a_t");
          if (info) {
            if (info.tagName === "TD") {
              info.appendChild(root);
              inserted = true;
            } else if (titleCell && titleCell.contains(info)) {
              info.insertAdjacentElement("afterend", root);
              inserted = true;
            }
          }
          if (!inserted && titleCell) {
            titleCell.appendChild(root);
            inserted = true;
          }
        } catch (_) {}
        if (!inserted) container.appendChild(root);
      } else {
        if (info) {
          try {
            info.insertAdjacentElement("afterend", root);
          } catch (e) {
            const parent = info.parentElement || container;
            if (parent) {
              parent.appendChild(root);
            }
          }
        } else {
          const snippet = container.querySelector(".gs_rs");
          if (snippet) {
            snippet.insertAdjacentElement("afterend", root);
          } else {
            container.appendChild(root);
          }
        }
      }
      return true;
    }
    // Search rows keep the badge line even when it is empty, so Save and Cite sit at the same height on every row.
    const reserveSlot = !isAuthorProfile && state.settings.showQualityBadges;
    if (!badges.length && !showLookupButton && !addToList && !reserveSlot) {
      return false;
    }
    // Create new badge container
    const root = document.createElement("div");
    root.className = "su-quality";
    root.setAttribute("data-su-quality", "true"); // Mark as quality badge
    const venueNorm = normalizeVenueName(venueKey || "");
    if (venueKey) root.setAttribute("data-su-venue", venueKey);
    if (venueNorm) root.setAttribute("data-su-venue-norm", venueNorm);
    const vhbMapRank = venueNorm ? state?.qIndex?.vhb?.get?.(venueNorm) : null;
    if (vhbMapRank) root.setAttribute("data-su-vhb-map", String(vhbMapRank));
    const vhbBadge = rawBadges.find((b) => b.kind === "vhb");
    if (vhbBadge?.text) root.setAttribute("data-su-vhb-badge", String(vhbBadge.text));
    // Short native tooltip for each badge kind (shown on hover)
    const badgeKindTitles = {
      quartile: "SCImago Journal Rank quartile: Q1 = top 25%, Q2 = next 25%, etc.",
      abdc: "ABDC Journal Quality List rank (A*, A, B, C).",
      vhb: `${listWithEdition?.("vhb") || "VHB JOURQUAL"} journal ranking (A+, A, B, C, D, E).`,
      jcr: "Clarivate JCR (Journal Citation Reports) impact quartile or indicator.",
      if: `${listWithEdition?.("if") || "Journal Impact Factor"}.`,
      ft50: "Financial Times 50 list of top journals used in business school research.",
      kci: "KCI (Korea Citation Index): whether the journal is indexed (Excellent, Listed, Candidate). Not a rank.",
      tssci: "Taiwan core journal: TSSCI (social sciences) or THCI (humanities), Tier 1 or 2.",
      utd24: "UT Dallas 24: top journals from the UTD Top 100 Business School Research Rankings.",
      core: "CORE/ICORE conference ranking (A*, A, B, C).",
      ccf: "China Computer Federation conference ranking.",
      era: `${listWithEdition?.("era") || "Excellence in Research for Australia"} listed venue.`,
      norwegian: "Norwegian Register: Level 1 or 2 journal.",
      preprint: "Pre-print server (e.g. arXiv, SSRN); not peer-reviewed journal.",
      h5: "Google Scholar 5-year h-index for this venue (from Scholar Metrics).",
      findings: "ACL Anthology Findings volume (ACL/EMNLP/NAACL/EACL): peer-reviewed and archival, but a companion track, not the main conference program."
    };
    const isValidBadgeText = (b) => {
      const t = String(b.text || "").trim();
      if (!t || t.length > 50) return false;
      switch (b.kind) {
        case "quartile": return /^Q[1-4]$/i.test(t);
        case "abdc": return /^ABDC\s+(A\*?|[BCD])$/i.test(t);
        case "vhb": return /^VHB\s+(A\+?|[BCDE])$/i.test(t);
        case "jcr": return /^(JIF|JCI|AIS|5Y)\s+Q[1-4]$/i.test(t);
        case "if": return /^IF\s+\d+(?:\.\d+)?$/i.test(t);
        case "core": return /^CORE\s+(A\*?|[ABC])$/i.test(t);
        case "ccf": return /^CCF\s+[ABC]$/i.test(t);
        case "norwegian": return /^Level\s+[12]$/i.test(t);
        case "ft50": return t === "FT50";
        case "utd24": return t === "UTD24";
        case "kci": return /^KCI( Excellent| Candidate)?$/.test(t);
        case "tssci": return /^(TSSCI|THCI|THCI\/TSSCI) Tier [12]$/.test(t);
        case "era": return t === "ERA 2023";
        case "preprint": return /^(SSRN|arXiv|bioRxiv|medRxiv|Research Square|SocArXiv|PsyArXiv|ChemRxiv|EdArXiv|OSF Preprints|Preprints\.org|Zenodo)$/i.test(t);
        case "h5": return /^h5:\s*\d+$/i.test(t);
        case "findings": return t === "ACL Findings";
        default: return true;
      }
    };
    if (state.settings.showQualityBadges) {
      // Search rows show the reader's preferred lists (at most two); the rest wait behind "+N". Profile rows keep all.
      const valid = badges.filter(isValidBadgeText);
      let primaryBadges = valid;
      let restBadges = [];
      if (!isAuthorProfile) ({ primary: primaryBadges, rest: restBadges } = splitRowBadges(valid, state));
      for (const b of primaryBadges) {
        const span = document.createElement("span");
        const extraClass = b.kind === "if" ? " su-jcr" : "";
        span.className = `su-badge su-${b.kind}${extraClass}`;
        if (!isAuthorProfile && isTopTierBadge(b)) span.classList.add("su-badge-top");
        span.textContent = b.text;
        // "(yours)" is added by the stylesheet, so the badge's text stays the bare rank for filters and exports.
        if (b.metadata?.userCorrected) span.classList.add("su-badge-corrected");
        span.title = rankingSourceLine(b, state) || badgeKindTitles[b.kind] || (b.metadata?.system ? `${b.text}: ${b.metadata.system}` : b.text);
        if (b.metadata?.nearMatch) {
          // badgeTooltip already names the near match; the older wording adds it only when that is missing.
          if (!rankingSourceLine(b, state)) span.title += b.metadata.nearMatchVetted ? ` Listed as "${b.metadata.nearMatch}".` : ` Close match, not exact: list entry "${b.metadata.nearMatch}".`;
          if (!b.metadata.nearMatchVetted) span.classList.add("su-badge-near-match");
        }
        // Add tooltip with metrics if metadata is available
        if (b.metadata) {
          const tooltip = createBadgeTooltip(b, badgeSourceMeta(state), quartileFixFor(b, state, container));
          if (tooltip) {
            span.appendChild(tooltip);
            span.style.position = "relative";
            span.style.cursor = "help";
            let hideTimer = 0;
            let setPopoverOpen = () => {};
            // Above the badge when it fits, else below. When neither side is tall enough (the popover grows with
            // "Rank looks different elsewhere"), the larger side, capped to it and scrolling.
            const placeTooltip = () => {
              tooltip.classList.remove("su-tooltip-capped");
              tooltip.style.maxHeight = "";
              tooltip.style.left = "";
              const rect = span.getBoundingClientRect();
              const height = tooltip.getBoundingClientRect().height;
              const above = rect.top - 20;
              const below = window.innerHeight - rect.bottom - 16;
              const useBelow = above < height && (below >= height || below > above);
              tooltip.style.bottom = useBelow ? "auto" : "100%";
              tooltip.style.top = useBelow ? "100%" : "auto";
              tooltip.style.marginTop = useBelow ? "8px" : "0";
              tooltip.style.marginBottom = useBelow ? "0" : "8px";
              tooltip.style.transform = "translateX(-50%)";
              tooltip.classList.toggle("su-tooltip-below", useBelow);
              const room = useBelow ? below : above;
              if (height > room) {
                tooltip.style.maxHeight = `${Math.max(120, room)}px`;
                tooltip.classList.add("su-tooltip-capped");
              }
              // Measuring forces layout, so the popover is kept on screen at once, not a frame later.
              const tr = tooltip.getBoundingClientRect();
              const vw = window.innerWidth;
              const pad = 8;
              if (tr.right > vw - pad) {
                tooltip.style.left = ((vw - pad - rect.left) - tr.width) + "px";
                tooltip.style.transform = "none";
              } else if (tr.left < pad) {
                tooltip.style.left = (pad - rect.left) + "px";
                tooltip.style.transform = "none";
              }
            };
            const openPopover = () => {
              clearTimeout(hideTimer);
              setPopoverOpen(true);
              tooltip.style.display = "block";
              placeTooltip();
            };
            tooltip.addEventListener("su-popover-resize", () => {
              placeTooltip();
              // In a capped popover the note opens below the fold: bring it up to the button.
              const differs = tooltip.querySelector(".su-badge-differs");
              if (differs && !differs.querySelector(".su-badge-differs-note").hidden) tooltip.scrollTop = differs.offsetTop - 6;
            });
            const closePopover = () => {
              clearTimeout(hideTimer);
              tooltip.style.display = "none";
              setPopoverOpen(false);
            };
            span.addEventListener("mouseenter", openPopover);
            span.addEventListener("mouseleave", () => {
              // A short delay lets the pointer cross the gap into the popover to reach its links and buttons.
              clearTimeout(hideTimer);
              hideTimer = setTimeout(() => {
                // An open note can move the popover away from a still pointer: while it is being used, keep it.
                if (tooltip.contains(document.activeElement) && tooltip.querySelector(".su-badge-differs-note:not([hidden])")) return;
                closePopover();
              }, 250);
            });
            setPopoverOpen = makeBadgePopoverAccessible(span, tooltip, { open: openPopover, close: closePopover });
            span.suOpenPopover = openPopover;
          }
        }
        root.appendChild(span);
      }
      if (restBadges.length) root.appendChild(buildMoreBadgesControl(restBadges, primaryBadges.length > 0, state));
    }
    if (showLookupButton) {
      const lookupBtn = document.createElement("button");
      lookupBtn.type = "button";
      lookupBtn.className = "su-venue-lookup-btn";
      lookupBtn.textContent = "Find ranking";
      lookupBtn.title = "Scholar shortened this venue's name. Click to read the full name from the citation and look up its ranking.";
      lookupBtn.setAttribute("aria-label", "Find ranking for this venue");
      lookupBtn.addEventListener("click", async (e) => {
        e.preventDefault();
        e.stopPropagation();
        if (lookupBtn.disabled) return;
        lookupBtn.disabled = true;
        lookupBtn.textContent = "…";
        try {
          const res = await chrome.runtime.sendMessage({ action: "fetchSnippet", url: citeUrl });
          const venue = res?.ok && res?.html ? parseVenueFromCiteHtml(res.html) : null;
          if (venue && paper.clusterId && state.venueCache) {
            state.venueCache.set(paper.clusterId, venue);
          }
          delete container.dataset.suProcessed;
          delete container.dataset.suFastKey;
          await ensureResultUI(container, state, isAuthorProfile);
        } catch {
          lookupBtn.disabled = false;
          lookupBtn.textContent = "Find ranking";
        }
      });
      root.appendChild(lookupBtn);
    }
    if (addToList) root.appendChild(addToList);
    if (!root.childElementCount) root.classList.add("su-quality-empty");
    // For author profile pages, insert after the .gsc_a_c element
    // For search results, insert after .gs_a or fallback element
    if (isAuthorProfile) {
      // Author profile rows are table-based. Prefer inserting within the title cell
      // to avoid invalid table structures.
      let inserted = false;
      try {
        const titleCell = getCachedElement(container, ".gsc_a_t");
        if (info) {
          if (info.tagName === "TD") {
            info.appendChild(root);
            inserted = true;
          } else if (titleCell && titleCell.contains(info)) {
            // Insert right after the venue/author line when possible.
            info.insertAdjacentElement("afterend", root);
            inserted = true;
          }
        }
        if (!inserted && titleCell) {
          titleCell.appendChild(root);
          inserted = true;
        }
      } catch (_) {}
      if (!inserted) container.appendChild(root);
    } else {
      // For search results, insert after the info element
      if (info) {
        try {
          info.insertAdjacentElement("afterend", root);
        } catch (e) {
          // If insertion fails, try appending to container or parent
          const parent = info.parentElement || container;
          if (parent) {
            parent.appendChild(root);
          }
        }
      } else {
        // No info element found - try to insert in a reasonable location
        // Try after snippet, or after title, or just append to container
        const snippet = container.querySelector(".gs_rs");
        if (snippet) {
          snippet.insertAdjacentElement("afterend", root);
        } else {
          const title = container.querySelector(".gs_rt");
          if (title) {
            title.insertAdjacentElement("afterend", root);
          } else {
            container.appendChild(root);
          }
        }
      }
    }
    // Final safety: ensure only one quality badge row per result
    const allBadges = container.querySelectorAll(".su-quality");
    if (allBadges.length > 1) {
      allBadges.forEach((b, idx) => { if (idx > 0) b.remove(); });
    }
    return false;
  }
  /**
   * Moves `desired` into `parent` in that order, but only if the order actually differs from `current`.
   * Re-appending rows that are already in place still fires childList mutations, which the page
   * observer reads as a structural change and answers with another full pass, which sorts again:
   * a loop for as long as a sort was switched on.
   */
  function reorderIfChanged(parent, desired, current) {
    if (desired.length === current.length && desired.every((el, i) => el === current[i])) return false;
    desired.forEach((el) => parent.appendChild(el));
    return true;
  }
  function applyAuthorSort() {
    const tbody = document.getElementById("gsc_a_b");
    if (!tbody) return;
    const rows = Array.from(tbody.querySelectorAll("tr.gsc_a_tr"));
    if (rows.length === 0) return;
    if (window.suAuthorSortByVelocity) {
      if (!window.suAuthorRowsOriginalOrder) {
        window.suAuthorRowsOriginalOrder = rows.slice();
      }
      const currentYear = new Date().getFullYear();
      const withVelocity = rows.map((tr) => {
        const paper = getCachedAuthorPaper(tr);
        const citations = getCachedAuthorCitationCount(tr);
        const yearsAgo = Math.max(1, currentYear - (paper?.year || currentYear));
        const velocity = citations != null ? citations / yearsAgo : -1;
        return { tr, velocity };
      });
      withVelocity.sort((a, b) => b.velocity - a.velocity);
      reorderIfChanged(tbody, withVelocity.map(({ tr }) => tr), rows);
    } else {
      if (window.suAuthorRowsOriginalOrder && window.suAuthorRowsOriginalOrder.length > 0) {
        const savedSet = new Set(window.suAuthorRowsOriginalOrder);
        const desired = window.suAuthorRowsOriginalOrder.concat(rows.filter((tr) => !savedSet.has(tr)));
        reorderIfChanged(tbody, desired.filter((tr) => tr.parentNode === tbody), rows);
      }
    }
  }
  /** Tag rows that carry Scholar's Quick read link so CSS can style it as a chip. */
  function markQuickRead(container) {
    const has = Array.from(container.querySelectorAll(".gs_or_ggsm a, .gs_ggs a")).some(isQuickReadLink);
    container.classList.toggle("su-has-quickread", has);
  }
  function renderVelocity(container, paper, isAuthorProfile) {
    if (!isAuthorProfile) markQuickRead(container);
    if (isAuthorProfile && window.suState?.authorFeatureToggles?.velocityBadge === false) {
      const existing = getCachedElement(container, ".su-velocity");
      if (existing) {
        const prev = existing.previousSibling;
        if (prev && prev.nodeType === Node.TEXT_NODE && prev.textContent === " ") prev.remove();
        existing.remove();
      }
      return;
    }
    const citations = isAuthorProfile
      ? getCachedAuthorCitationCount(container)
      : getCitationCountFromResult(container);
    const velocityStr = computeVelocity(citations, paper.year);
    if (!velocityStr) return;
    const velocityData = computeVelocityValue(citations, paper.year);
    const accel = velocityData
      ? getAccelerationArrow(velocityData.velocity, velocityData.yearsAgo, window.suState?.velocityBucketAvg)
      : null;
    const authorGrid = isAuthorProfile ? getOrCreateAuthorBadgeGrid(container) : null;
    const anchor = isAuthorProfile
      ? (authorGrid || getCachedElement(container, ".gsc_a_c"))
      : getCachedElement(container, ".gs_fl");
    if (!anchor) return;
    const existing = getCachedElements(container, ".su-velocity");
    existing.forEach((el) => {
      const prev = el.previousSibling;
      if (prev && prev.nodeType === Node.TEXT_NODE && prev.textContent === " ") prev.remove();
      el.remove();
    });
    const vel = document.createElement("span");
    vel.className = "su-velocity";
    vel.textContent = velocityStr;
    if (accel) {
      const accelSpan = document.createElement("span");
      accelSpan.className = `su-velocity-accel su-velocity-accel-${accel.level}`;
      accelSpan.textContent = ` ${accel.arrow}`;
      vel.appendChild(accelSpan);
    }
    vel.title = "Citations per year: total citations ÷ years since publication. Not field-normalized.";
    if (accel) {
      vel.title += ` Citation acceleration: ${accel.label} (cites/yr vs similar-age papers).`;
    }
    vel.title += ` Inputs: ${citations != null ? citations : "—"} citations over ${velocityData?.yearsAgo || "—"} years from Scholar on this page.`;
    if (isAuthorProfile && authorGrid) {
      placeInAuthorBadgeGrid(authorGrid, vel, "velocity");
      return;
    }
    const actionGrid = !isAuthorProfile ? getOrCreateSearchActionGrid(container) : null;
    if (actionGrid) {
      placeInSearchActionGrid(actionGrid, vel, "velocity");
      return;
    }
    const bar = getCachedElement(container, ".su-btnbar");
    if (bar) {
      bar.appendChild(vel);
      return;
    }
    anchor.appendChild(document.createTextNode(" "));
    anchor.appendChild(vel);
  }
  function renderCitationSpikeBadge(container, paper, state, citations, isAuthorProfile) {
    if (!state.settings.showCitationSpike || !paper?.clusterId || citations == null || citations < 0) return;
    const snap = state.citationSnapshots?.[paper.clusterId];
    const decision = citationSpikeDecision(snap, citations, new Date(), state.settings);
    // "keep": the baseline is younger than the window, so leave it alone until it is old enough to compare.
    // An entry saved before the spike badge had its own baseline gets one now, so the Emerging badge's
    // 30-day re-stamp cannot keep moving it.
    if (decision.action === "keep") {
      if (snap && !snap.spike && decision.base) {
        setCitationSpikeBaseline(paper.clusterId, decision.base).catch(() => {});
        snap.spike = { citations: decision.base.citations, date: decision.base.date };
      }
      return;
    }
    if (decision.action === "seed" || decision.action === "rebase") {
      setCitationSnapshot(paper.clusterId, citations, undefined, { spike: true }).catch(() => {});
      updateCitationSnapshotInMemory(state, paper.clusterId, citations, undefined, { spike: true });
      return;
    }
    const { pct, monthsAgo, base } = decision;
    const existing = container.querySelector(".su-citation-spike-badge");
    if (existing) existing.remove();
    const badge = document.createElement("span");
    badge.className = isAuthorProfile ? "su-citation-spike-badge su-btn" : "su-citation-spike-badge";
    badge.textContent = `↑${pct}% in ${monthsAgo}mo`;
    badge.title = `Citations increased by ${pct}% since ${monthsAgo} months ago (${base.citations} → ${citations}). Inputs: Scholar citations on this page plus the stored baseline snapshot from ${base.date || "the prior visit"}. Formula: percent change = (current - baseline) / baseline.`;
    const actionGrid = !isAuthorProfile ? getOrCreateSearchActionGrid(container) : null;
    const anchor = isAuthorProfile ? container.querySelector(".gsc_a_c") : container.querySelector(".gs_fl");
    if (actionGrid) {
      placeInSearchActionGrid(actionGrid, badge, "spike");
    } else if (anchor) {
      anchor.appendChild(document.createTextNode(" "));
      anchor.appendChild(badge);
    }
    setCitationSnapshot(paper.clusterId, citations, undefined, { spike: true }).catch(() => {});
    updateCitationSnapshotInMemory(state, paper.clusterId, citations, undefined, { spike: true });
  }
  function getOrCreateQualityContainer(container, isAuthorProfile) {
    let root = container.querySelector(".su-quality");
    if (root) return root;
    root = document.createElement("div");
    root.className = "su-quality";
    root.setAttribute("data-su-quality", "true");
    if (isAuthorProfile) {
      const titleCell = container.querySelector(".gsc_a_t");
      if (titleCell) {
        titleCell.appendChild(root);
      } else {
        container.appendChild(root);
      }
      return root;
    }
    const info = container.querySelector(".gs_a") || container.querySelector(".gs_ri .gs_a");
    if (info) {
      try {
        info.insertAdjacentElement("afterend", root);
        return root;
      } catch {}
    }
    const snippet = container.querySelector(".gs_rs");
    if (snippet) {
      snippet.insertAdjacentElement("afterend", root);
      return root;
    }
    container.appendChild(root);
    return root;
  }
  function getOrCreateAuthorBadgeGrid(container) {
    if (!container) return null;
    let grid = container.querySelector(".su-author-badge-grid");
    if (grid) {
      sizeAuthorBadgeGrid(grid, container);
      moveAuthorAbstractToggleToGrid(container, grid);
      return grid;
    }
    const yearCell = container.querySelector(".gsc_a_y");
    if (!yearCell) return null;
    grid = document.createElement("div");
    grid.className = "su-author-badge-grid";
    yearCell.appendChild(grid);
    sizeAuthorBadgeGrid(grid, container);
    moveAuthorAbstractToggleToGrid(container, grid);
    return grid;
  }
  const AUTHOR_BADGE_GRID_SLOTS = {
    abstract: { column: "1", row: "1" },
    lineage: { column: "2", row: "1" },
    // Velocity under Abstract; Emerging, when it says something, gets a row of its own so its label is not cut.
    velocity: { column: "1", row: "2" },
    emerging: { column: "1 / 3", row: "3" },
    topDecile: { column: "1 / 3", row: "4" }
  };
  function placeInAuthorBadgeGrid(grid, el, slotName) {
    if (!grid || !el) return;
    const slot = AUTHOR_BADGE_GRID_SLOTS[slotName];
    if (!slot) return;
    el.dataset.suAuthorGridSlot = slotName;
    el.style.gridColumn = slot.column;
    el.style.gridRow = slot.row;
    if (el.parentElement !== grid) grid.appendChild(el);
  }
  // The cited-by and year columns are the same width in every row of the table, but this used to
  // measure them for each row. Measuring right after another row's style write forces a fresh layout
  // each time (on a 1,000-paper profile, a thousand layouts). Measure once, reuse for a moment, and
  // measure again later in case the window was resized.
  let authorColumnWidths = null;
  let authorColumnWidthsTimer = null;
  function measureAuthorColumns(row) {
    if (authorColumnWidths) return authorColumnWidths;
    const citedCell = row.querySelector(".gsc_a_c");
    const yearCell = row.querySelector(".gsc_a_y");
    if (!citedCell || !yearCell) return null;
    const citedWidth = Math.round(citedCell.getBoundingClientRect().width);
    const yearWidth = Math.round(yearCell.getBoundingClientRect().width);
    const total = citedWidth + yearWidth;
    if (!Number.isFinite(total) || total <= 0) return null; // a hidden row measures 0: do not remember that
    authorColumnWidths = { citedWidth, total };
    clearTimeout(authorColumnWidthsTimer);
    authorColumnWidthsTimer = setTimeout(() => { authorColumnWidths = null; }, 150);
    return authorColumnWidths;
  }
  function sizeAuthorBadgeGrid(grid, row) {
    if (!grid || !row) return;
    const widths = measureAuthorColumns(row);
    if (!widths) return;
    const { citedWidth, total } = widths;
    grid.style.width = `${total}px`;
    grid.style.maxWidth = `${total}px`;
    grid.style.marginLeft = `-${citedWidth}px`;
  }
  function moveAuthorAbstractToggleToGrid(container, grid) {
    if (!container || !grid) return;
    const toggle = container.querySelector(".su-abstract-toggle");
    if (!toggle) return;
    placeInAuthorBadgeGrid(grid, toggle, "abstract");
  }
  function formatEmergingConfidenceLabel(kind) {
    if (kind === "sampled") return "Sampled";
    if (kind === "openalex") return "OpenAlex";
    if (kind === "mixed") return "Mixed";
    return "Local";
  }
  function getEmergingConfidenceKind(localEntry, useOpenAlexExpected, openalexExpected) {
    if ((useOpenAlexExpected || openalexExpected) && localEntry) return "mixed";
    if (useOpenAlexExpected || openalexExpected) return "openalex";
    if (localEntry?.sampled) return "sampled";
    return "local";
  }
  /** The Emerging line's words, from badge-prefs.js: { short, explain }, or null when there is nothing to show. */
  function emergingWording(input) {
    if (!badgePrefsMod?.emergingText || !Number.isFinite(input?.pct)) return null;
    try {
      const w = badgePrefsMod.emergingText(input);
      return w && w.short ? { short: String(w.short), explain: String(w.explain || w.short) } : null;
    } catch {
      return null;
    }
  }
  function buildEmergingTooltipHtml(data) {
    const citations = Number.isFinite(data.citations) ? data.citations : null;
    const expectedCites = Number.isFinite(data.expectedCites) ? Math.round(data.expectedCites) : null;
    const expectedPerYear = Number.isFinite(data.expectedCitesPerYear)
      ? data.expectedCitesPerYear
      : (Number.isFinite(data.expectedCites) && Number.isFinite(data.yearsAgo) && data.yearsAgo > 0
        ? data.expectedCites / data.yearsAgo
        : null);
    const relative = Number.isFinite(data.relativePct) ? formatPct(data.relativePct) : "—";
    const momentum = Number.isFinite(data.momentumPct) ? formatPct(data.momentumPct) : "—";
    const accel = data.accelText || "Not enough history";
    const halfLife = data.halfLifeYear != null ? String(data.halfLifeYear) : "—";
    const source = data.sourceLabel || "—";
    const approx = data.lowConfidence ? "~" : "";
    const confidenceKind = String(data.confidenceKind || "local");
    const confidence = formatEmergingConfidenceLabel(confidenceKind);
    const expectedLine = expectedCites != null ? `<strong>${approx}${expectedCites}</strong>` : "—";
    const expectedPerYearLine = expectedPerYear != null ? `<strong>${approx}${expectedPerYear.toFixed(1)}</strong>` : "—";
    const parts = [
      "<strong>Emerging Paper Score</strong>",
      `Citations: <strong>${citations != null ? citations : "—"}</strong>`,
      `Expected (venue/year): ${expectedLine}`,
      `Expected cites/yr: ${expectedPerYearLine}`,
      `Relative performance: <strong>${relative}</strong>`,
      `Early momentum: <strong>${momentum}</strong>`,
      `Citation acceleration: <strong>${accel}</strong>`,
      `Citation half-life: <strong>${halfLife}</strong>`,
      `<span class="su-emerging-confidence su-emerging-confidence-${confidenceKind}">Confidence: ${confidence}</span>`,
      `<span class="su-emerging-source">${source}</span>`
    ];
    parts.push(`<span class="su-emerging-explain">Formula: relative = (citations - expected) / expected; fallback momentum = (citations/yr / expected citations/yr) - 1.</span>`);
    parts.push(`<span class="su-emerging-explain">Assumptions: Scholar provides the citation count on this page; local cohorts come from pages you visited, sampled cohorts add one nearby Scholar page, and OpenAlex supplies venue/year and half-life when local evidence is thin.</span>`);
    if (data.openalexRateLimited) {
      parts.push('<span class="su-emerging-warn">OpenAlex rate limited; try again later.</span>');
    }
    return parts.join("<br>");
  }
  function getEmergingMetrics(citations, velocity, yearsAgo, expectedCites, expectedPerYear) {
    const relativePct = expectedCites != null && expectedCites > 0 ? ((citations - expectedCites) / expectedCites) * 100 : null;
    const momentumPct = expectedPerYear != null && expectedPerYear > 0 ? ((velocity / expectedPerYear) - 1) * 100 : null;
    const displayPct = Number.isFinite(relativePct) ? relativePct : (Number.isFinite(momentumPct) ? momentumPct : null);
    return { relativePct, momentumPct, displayPct, yearsAgo };
  }
  function formatLocalCohortSourceLabel(entry) {
    if (!entry) return "";
    const sampledNote = entry.sampled ? ", sampled" : "";
    const cachedNote = entry.persisted ? ", cached" : "";
    return `Local cohort (n=${entry.n}${entry.insufficient ? ", low confidence" : ""}${sampledNote}${cachedNote})`;
  }
  function renderEmergingScore(container, paper, state, isAuthorProfile) {
    if (!state?.settings?.showEmergingScore) return;
    container.querySelectorAll(".su-emerging-badge").forEach((el) => el.remove());
    if (!paper) return;
    const citationsRaw = isAuthorProfile ? getCachedAuthorCitationCount(container) : getCitationCountFromResult(container);
    const citations = citationsRaw == null ? 0 : citationsRaw;
    if (citations < 0) return;
    const year = paper?.year != null ? parseYear(String(paper.year)) : null;
    if (!year || year < 1500) return;
    const vel = computeVelocityValue(citations, year);
    if (!vel) return;
    const dataSource = state.settings.emergingScoreDataSource || "hybrid";
    const allowLocal = dataSource !== "openalex";
    const allowOpenAlexExpected = dataSource !== "local";
    const allowOpenAlexHalfLife = true;
    const allowOpenAlex = allowOpenAlexExpected || allowOpenAlexHalfLife;
    const localEntry = allowLocal ? getLocalExpectedForPaper(paper, state) : null;
    const localInsufficient = !!localEntry?.insufficient;
    const expectedCites = localEntry?.medianCites ?? null;
    let expectedPerYear = localEntry?.medianCitesPerYear ?? null;
    if (expectedPerYear == null && Number.isFinite(expectedCites) && expectedCites > 0) {
      expectedPerYear = expectedCites / vel.yearsAgo;
    }
    const { relativePct, momentumPct, displayPct } = getEmergingMetrics(
      citations,
      vel.velocity,
      vel.yearsAgo,
      expectedCites,
      expectedPerYear
    );
    // A score of about zero, or no score, says nothing: leave it out.
    if (displayPct == null || Math.round(Math.abs(displayPct)) === 0) return;
    // Plain wording from badge-prefs.js ("Cited more than peers", ...) instead of "Emerging ~-29%"; none means hide.
    let wording = emergingWording({
      pct: displayPct,
      basis: Number.isFinite(relativePct) ? "total" : "rate",
      source: "local",
      lowConfidence: localInsufficient
    });
    if (!wording) return;
    const root = isAuthorProfile
      ? getOrCreateAuthorBadgeGrid(container)
      : getOrCreateSearchActionGrid(container) || getOrCreateQualityContainer(container, isAuthorProfile);
    if (!root) return;
    const badge = document.createElement("span");
    badge.className = "su-badge su-emerging-badge";
    badge.style.position = "relative";
    badge.style.cursor = "help";
    const label = document.createElement("span");
    label.className = "su-emerging-label";
    label.textContent = wording.short;
    badge.appendChild(label);
    const tooltip = document.createElement("div");
    tooltip.className = "su-badge-tooltip";
    badge.appendChild(tooltip);
    const accel = computeCitationAcceleration(state.citationSnapshots?.[paper.clusterId]?.history);
    const accelText = accel
      ? `${accel.acceleration >= 0 ? "+" : ""}${accel.acceleration.toFixed(2)} cites/yr²`
      : "Not enough history";
    const sourceLabel = localEntry
      ? formatLocalCohortSourceLabel(localEntry)
      : allowOpenAlexExpected
        ? "OpenAlex (pending)"
        : "OpenAlex disabled";
    const initialConfidenceKind = getEmergingConfidenceKind(localEntry, false, null);
    tooltip.innerHTML = buildEmergingTooltipHtml({
      citations,
      expectedCites,
      expectedCitesPerYear: expectedPerYear,
      relativePct,
      momentumPct,
      accelText,
      halfLifeYear: null,
      sourceLabel,
      yearsAgo: vel.yearsAgo,
      confidenceKind: initialConfidenceKind,
      lowConfidence: localInsufficient,
      openalexRateLimited: isOpenAlexRateLimited()
    });
    badge.title = wording.explain;
    badge.dataset.suConfidence = initialConfidenceKind;
    const positionTooltip = () => {
      tooltip.style.display = "block";
      tooltip.style.position = "fixed";
      tooltip.style.transform = "none";
      tooltip.style.left = "0px";
      tooltip.style.top = "0px";
      tooltip.style.bottom = "auto";
      tooltip.style.marginTop = "0";
      tooltip.style.marginBottom = "0";
      const rect = badge.getBoundingClientRect();
      const tooltipRect = tooltip.getBoundingClientRect();
      const pad = 8;
      let top = rect.top - tooltipRect.height - 8;
      let placeBelow = false;
      if (top < pad) {
        top = rect.bottom + 8;
        placeBelow = true;
      }
      let left = rect.left + rect.width / 2 - tooltipRect.width / 2;
      if (left < pad) left = pad;
      if (left + tooltipRect.width > window.innerWidth - pad) {
        left = window.innerWidth - pad - tooltipRect.width;
      }
      tooltip.style.left = `${left}px`;
      tooltip.style.top = `${top}px`;
      if (placeBelow) tooltip.classList.add("su-tooltip-below");
      else tooltip.classList.remove("su-tooltip-below");
    };
    const updateTooltipFromOpenAlex = async () => {
      if (badge.dataset.suEmergingLoaded === "1") return;
      badge.dataset.suEmergingLoaded = "1";
      let sampledLocalEntry = allowLocal ? getLocalExpectedForPaper(paper, state) : null;
      if (allowLocal && (sampledLocalEntry?.n || 0) < SPARSE_LOCAL_COHORT_MIN) {
        sampledLocalEntry = await maybeExpandLocalCohortForPaper(paper, state, isAuthorProfile);
      }
      const sampledLocalInsufficient = !!sampledLocalEntry?.insufficient;
      const authorName = pickFirstAuthorName(paper);
      const oaWork = allowOpenAlex ? await fetchOpenAlexWorkForPaper(paper, authorName) : null;
      let openalexExpected = null;
      if (allowOpenAlexExpected && oaWork?.hostVenueId && year && (!sampledLocalEntry || sampledLocalInsufficient || dataSource === "openalex")) {
        openalexExpected = await fetchOpenAlexVenueYearStats(oaWork.hostVenueId, year, state);
      }
      let nextExpectedCites = sampledLocalEntry?.medianCites ?? expectedCites;
      let nextExpectedPerYear = sampledLocalEntry?.medianCitesPerYear ?? expectedPerYear;
      let nextSource = sampledLocalEntry ? formatLocalCohortSourceLabel(sampledLocalEntry) : sourceLabel;
      const useOpenAlexExpected = allowOpenAlexExpected && (!sampledLocalEntry || sampledLocalInsufficient) && openalexExpected;
      if (useOpenAlexExpected) {
        nextExpectedCites = openalexExpected.medianCites;
        nextExpectedPerYear = openalexExpected.medianCitesPerYear;
        nextSource = `OpenAlex (n=${openalexExpected.n})`;
      } else if (allowOpenAlexExpected && openalexExpected && dataSource === "openalex") {
        nextExpectedCites = openalexExpected.medianCites;
        nextExpectedPerYear = openalexExpected.medianCitesPerYear;
        nextSource = `OpenAlex (n=${openalexExpected.n})`;
      }
      if (nextExpectedPerYear == null && Number.isFinite(nextExpectedCites) && nextExpectedCites > 0) {
        nextExpectedPerYear = nextExpectedCites / vel.yearsAgo;
      }
      const nextConfidenceKind = getEmergingConfidenceKind(sampledLocalEntry, useOpenAlexExpected || (dataSource === "openalex" && !!openalexExpected), openalexExpected);
      const { relativePct: nextRelativePct, momentumPct: nextMomentumPct, displayPct: nextDisplayPct } = getEmergingMetrics(
        citations,
        vel.velocity,
        vel.yearsAgo,
        nextExpectedCites,
        nextExpectedPerYear
      );
      if (nextDisplayPct != null && (!Number.isFinite(displayPct) || dataSource === "openalex" || useOpenAlexExpected || sampledLocalEntry?.sampled)) {
        // The better estimate can say nothing (about zero): then the line goes, rather than keep a stale claim.
        wording = emergingWording({
          pct: nextDisplayPct,
          basis: Number.isFinite(nextRelativePct) ? "total" : "rate",
          source: useOpenAlexExpected || (dataSource === "openalex" && openalexExpected) ? "openalex" : "local",
          lowConfidence: !openalexExpected && sampledLocalInsufficient
        });
        if (!wording) {
          badge.remove();
          return;
        }
        label.textContent = wording.short;
      }
      let halfLifeYear = null;
      if (allowOpenAlexHalfLife && oaWork?.countsByYear?.length) {
        halfLifeYear = computeHalfLifeFromCountsByYear(oaWork.countsByYear);
      } else if (allowOpenAlexHalfLife && oaWork?.citedByApi) {
        const citing = await fetchOpenAlexCitingYears(oaWork);
        if (citing?.years) halfLifeYear = computeHalfLifeYearFromYears(citing.years);
      }
      let nextAccelText = accelText;
      if (nextAccelText === "Not enough history" && oaWork?.countsByYear?.length) {
        const accel = computeAccelerationFromCountsByYear(oaWork.countsByYear, 3);
        if (accel && Number.isFinite(accel.acceleration)) {
          nextAccelText = `${accel.acceleration >= 0 ? "+" : ""}${accel.acceleration.toFixed(2)} cites/yr² (OA ${accel.years}y)`;
        }
      }
      tooltip.innerHTML = buildEmergingTooltipHtml({
        citations,
        expectedCites: nextExpectedCites,
        expectedCitesPerYear: nextExpectedPerYear,
        relativePct: nextRelativePct,
        momentumPct: nextMomentumPct,
        accelText: nextAccelText,
        halfLifeYear,
        sourceLabel: nextSource,
        yearsAgo: vel.yearsAgo,
        confidenceKind: nextConfidenceKind,
        lowConfidence: !openalexExpected && sampledLocalInsufficient,
        openalexRateLimited: isOpenAlexRateLimited() && !openalexExpected && !halfLifeYear
      });
      badge.title = wording.explain;
      badge.dataset.suConfidence = nextConfidenceKind;
    };
    badge.addEventListener("mouseenter", () => {
      positionTooltip();
      updateTooltipFromOpenAlex().catch(() => {});
    });
    badge.addEventListener("mouseleave", () => {
      tooltip.style.display = "none";
    });
    if (isAuthorProfile && root.classList.contains("su-author-badge-grid")) {
      placeInAuthorBadgeGrid(root, badge, "emerging");
    } else if (!isAuthorProfile && root.classList.contains("su-search-action-grid")) {
      placeInSearchActionGrid(root, badge, "emerging");
    } else {
      root.appendChild(badge);
    }
    if (paper?.clusterId && state.citationSnapshots) {
      const snap = state.citationSnapshots[paper.clusterId];
      const lastDate = snap?.date ? new Date(snap.date) : null;
      const daysSince = lastDate ? (Date.now() - lastDate.getTime()) / (1000 * 60 * 60 * 24) : null;
      if (!lastDate || daysSince > 30) {
        setCitationSnapshot(paper.clusterId, citations).catch(() => {});
        updateCitationSnapshotInMemory(state, paper.clusterId, citations);
      }
    }
  }
  /**
   * Authorship heatmap: First Author = bold underline (primary); Last Author = dotted border (PI).
   * Preserves existing author links; wraps first/last in styled spans so names stay clickable.
   */
  function renderAuthorshipHeatmap(container, state, isAuthorProfile) {
    if (!state.settings.showAuthorshipHeatmap) {
      const authorEl = container.querySelector(".gs_a, .gsc_a_t div.gs_gray");
      if (authorEl?.querySelector(".su-author")) {
        // Replace the highlighted author spans with their plain text (turning the heatmap off).
        const plainText = authorEl.textContent;
        authorEl.textContent = plainText;
      }
      return;
    }
    let authorEl;
    if (isAuthorProfile) {
      const titleCell = container.querySelector(".gsc_a_t");
      const grayDivs = titleCell ? Array.from(titleCell.querySelectorAll("div.gs_gray")) : [];
      authorEl = grayDivs[0] || null;
    } else {
      authorEl = container.querySelector(".gs_ri .gs_a") || container.querySelector(".gs_a");
    }
    if (!authorEl) return;
    if (authorEl.querySelector(".su-author-first")) return; // already applied
    // Preserve clickable author links: wrap each link's content in a styled span instead of replacing DOM
    const authorLinks = authorEl.querySelectorAll('a[href*="citations"]');
    if (authorLinks.length > 0) {
      authorLinks.forEach((a, i) => {
        const span = document.createElement("span");
        span.className = "su-author";
        // Check if link text contains "*" marker (corresponding author)
        const linkText = a.textContent || "";
        const hasAsterisk = linkText.includes("*");
        if (i === 0 || hasAsterisk) span.classList.add("su-author-first");
        while (a.firstChild) span.appendChild(a.firstChild);
        a.appendChild(span);
      });
      return;
    }
    const fullText = text(authorEl);
    const dashSplit = fullText.split(/\s*[-–—]\s*/);
    const authorsPart = (dashSplit[0] || "").trim();
    const rest = dashSplit.slice(1).join(" - ").trim();
    const authors = authorsPart.split(/\s*,\s*|\s+and\s+/i).map((s) => s.trim()).filter(Boolean);
    if (authors.length === 0) return;
    const fragment = document.createDocumentFragment();
    for (let i = 0; i < authors.length; i++) {
      const span = document.createElement("span");
      span.textContent = authors[i];
      // Mark as first author if position 0 OR has "*" marker (corresponding author)
      const hasAsterisk = authors[i].includes("*");
      span.className = (i === 0 || hasAsterisk) ? "su-author su-author-first" : "su-author";
      fragment.appendChild(span);
      if (i < authors.length - 1) fragment.appendChild(document.createTextNode(", "));
    }
    if (rest) {
      fragment.appendChild(document.createTextNode(" - " + rest));
    }
    authorEl.textContent = "";
    authorEl.appendChild(fragment);
  }
  /**
   * The row's own small links (Code, Quick read), at the end of Scholar's footer line next to Save and Cite, so
   * they look and sit the same on every row. Returns null on rows without that line.
   */
  function getOrCreateRowLinks(container) {
    const footer = container.querySelector(".gs_ri > .gs_fl");
    if (!footer) return null;
    let links = footer.querySelector(":scope > .su-row-links");
    if (!links) {
      links = document.createElement("span");
      links.className = "su-row-links";
      // Scholar separates its footer links with a space; do the same so "Related articles" and "Code" do not touch.
      footer.append(" ", links);
    }
    return links;
  }
  function placeRowLink(links, el, order) {
    el.dataset.linkOrder = String(order);
    const after = Array.from(links.children).find((c) => Number(c.dataset.linkOrder || 0) > order);
    links.insertBefore(el, after || null);
  }
  /**
   * Scholar's Quick read link lives in its file column, which the action column replaces. Offer it in the footer
   * line instead, on every row that has one; the click goes to Scholar's own link, so its reader opens as before.
   */
  function renderRowLinks(container) {
    const links = getOrCreateRowLinks(container);
    if (!links) return;
    links.querySelector(".su-quickread-link")?.remove();
    const scholarLink = Array.from(container.querySelectorAll(".gs_ggs a, .gs_or_ggsm a")).find(isQuickReadLink);
    if (scholarLink) {
      const a = document.createElement("a");
      a.className = "su-row-link su-quickread-link";
      a.href = scholarLink.href;
      a.textContent = "Quick read";
      a.title = "Open Scholar's Quick read for this paper";
      a.addEventListener("click", (e) => {
        if (e.button !== 0 || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
        e.preventDefault();
        scholarLink.click();
      });
      placeRowLink(links, a, 2);
    }
    if (!links.childElementCount) {
      if (links.previousSibling?.nodeType === Node.TEXT_NODE && links.previousSibling.textContent === " ") links.previousSibling.remove();
      links.remove();
    }
  }
  /** The first link in the row that points at a repository, else the first to a code host at all, or "". */
  function findCodeUrl(container) {
    const hosts = [/github\.com/i, /gitlab\.com/i, /bitbucket\.org/i, ...(reproSignalsMod ? reproSignalsMod.CODE_HOST_REGEXES : [])];
    let other = "";
    for (const a of scholarLinks(container)) {
      const href = a.href || "";
      if (!isHttpUrl(href) || !hosts.some((h) => h.test(href))) continue;
      if (codeRepoMod?.parseRepoUrl(href)) return href;
      other ||= href;
    }
    return other;
  }
  /** Repositories the row's arXiv record names ([] until it has been looked up). Nothing is requested here. */
  function arxivCodeFor(container, state) {
    if (state?.settings?.externalSignalLookups === false) return [];
    const id = extractArxivIdFromResult(container);
    const code = id ? getExternalSignalEntry(makeExternalKey("arxiv", id), "arxiv")?.data?.code : null;
    return Array.isArray(code) ? code : [];
  }
  /**
   * Where the row's "Code" link goes and how we know: a link in the row, then a repository named in the snippet, then one
   * named in the paper's arXiv record. Null when there is none.
   */
  function findCodeSource(container, state) {
    const linked = findCodeUrl(container);
    if (linked) return { url: linked, source: "Linked in this result", others: [] };
    const named = codeRepoMod?.findReposInText(text(container.querySelector(".gs_rs"))) || [];
    const list = named.length ? named : arxivCodeFor(container, state);
    if (!list.length) return null;
    const source = named.length ? "Named in the snippet" : `Linked in the arXiv ${list[0].where === "comments" ? "comments" : "abstract"}`;
    return { url: list[0].url, source, others: list.slice(1, 4).map((r) => r.name) };
  }
  /** An arXiv record arrived: add the "Code" link to its row now, not at the next redraw. */
  function showArxivCode(key) {
    const state = window.suState;
    if (!state?.settings || state.settings.viewMode === "minimal" || !getExternalSignalEntry(key, "arxiv")?.data?.code?.length) return;
    for (const row of document.querySelectorAll(".gs_r")) {
      const id = row.querySelector(".gs_ri") && !row.querySelector(".su-retraction-neutral") ? extractArxivIdFromResult(row) : null;
      if (id && makeExternalKey("arxiv", id) === key) renderArtifactBadges(row, state);
    }
  }
  function renderArtifactBadges(container, state) {
    const shown = container.querySelector(".su-row-links > .su-artifact-badge");
    const isSearchRow = !!container.querySelector(".gs_ri");
    const titleEl = container.querySelector(".gs_rt") || container.querySelector(".gsc_a_at");
    const found = isSearchRow && state.settings.showArtifactBadge && titleEl ? findCodeSource(container, state) : null;
    // The same link as before: leave it, so a redraw does not close the card under the pointer.
    const sameKey = found ? `${found.url} ${found.source} ${state.settings.externalSignalLookups !== false}` : "";
    if (shown && found && shown.dataset.suCode === sameKey) return;
    container.querySelectorAll(".su-artifact-badge").forEach((el) => el.remove());
    if (!state.settings.showArtifactBadge || !titleEl) return;
    if (!found && !detectArtifacts(container).code) return;
    if (isSearchRow) {
      // A small link in the footer line rather than a pill on the title, which made titles wrap.
      const links = getOrCreateRowLinks(container);
      if (links) {
        const el = document.createElement(found ? "a" : "span");
        el.className = "su-row-link su-artifact-badge";
        el.textContent = "Code";
        if (found) {
          el.href = found.url;
          el.target = "_blank";
          el.rel = "noopener";
          el.dataset.suCode = sameKey;
          const repo = codeRepoMod?.parseRepoUrl(found.url);
          if (repo && codeCardMod) {
            codeCardMod.attachCodeCard(el, {
              repo, source: found.source, others: found.others, lookups: state.settings.externalSignalLookups !== false
            }, { sendMessage: (m) => chrome.runtime.sendMessage(m) });
          } else {
            el.title = `Code for this paper: ${found.url}`;
          }
        } else {
          el.title = "This result mentions code or a repository; no link to it is on this page.";
        }
        placeRowLink(links, el, 1);
        return;
      }
    }
    const wrap = document.createElement("span");
    wrap.className = "su-artifact-badge";
    wrap.setAttribute("aria-label", "Code or repository link found");
    wrap.textContent = "Code";
    wrap.title = "This result links to code or a repository (for example GitHub).";
    titleEl.appendChild(wrap);
  }
  function renderExternalSignalBadges(container, state, isAuthorProfile, opts = {}) {
    const existing = container.querySelectorAll(".su-external");
    existing.forEach((el) => el.remove());
    // The Options switch for per-result lookups: off means nothing is sent for any result.
    if (state?.settings?.externalSignalLookups === false) return;
    const doiRaw = extractDOIFromResult(container);
    const doi = normalizeDoi(doiRaw);
    const arxivId = extractArxivIdFromResult(container);
    const pmid = extractPubmedIdFromResult(container);
    const pmcid = extractPmcIdFromResult(container);
    const doiKey = doi || null;
    const arxivKey = arxivId ? makeExternalKey("arxiv", arxivId) : null;
    const epmcKey = doiKey || (pmid ? makeExternalKey("pmid", pmid) : (pmcid ? makeExternalKey("pmcid", pmcid) : null));
    const crossrefEntry = doiKey ? getExternalSignalEntry(doiKey, "crossref") : null;
    const ocEntry = doiKey ? getExternalSignalEntry(doiKey, "opencitations") : null;
    const dcEntry = doiKey ? getExternalSignalEntry(doiKey, "datacite") : null;
    const unpayEntry = doiKey ? getExternalSignalEntry(doiKey, "unpaywall") : null;
    const s2Entry = doiKey ? getExternalSignalEntry(doiKey, "s2") : null;
    const arxivEntry = arxivKey ? getExternalSignalEntry(arxivKey, "arxiv") : null;
    const epmcEntry = epmcKey ? getExternalSignalEntry(epmcKey, "epmc") : null;
    const ncbiEntry = epmcKey ? getExternalSignalEntry(epmcKey, "ncbi") : null;
    if (opts.inViewport !== false) {
      if (doiKey) {
        if (!crossrefEntry) enqueueExternalSignalFetch(doiKey, "crossref", fetchCrossrefSignal, doi);
        if (!ocEntry) enqueueExternalSignalFetch(doiKey, "opencitations", fetchOpenCitationsSignal, doi);
        if (!dcEntry) enqueueExternalSignalFetch(doiKey, "datacite", fetchDataCiteSignal, doi);
        if (!unpayEntry) enqueueExternalSignalFetch(doiKey, "unpaywall", fetchUnpaywallSignal, doi);
        if (!s2Entry) enqueueExternalSignalFetch(doiKey, "s2", fetchSemanticScholarSignal, doi);
      }
      if (arxivKey && !arxivEntry) enqueueExternalSignalFetch(arxivKey, "arxiv", fetchArxivSignal, arxivId);
      if (epmcKey && !epmcEntry) enqueueExternalSignalFetch(epmcKey, "epmc", fetchEpmcSignal, { doi, pmid, pmcid });
      const pmidForNcbi = pmid || epmcEntry?.data?.pmid;
      if (epmcKey && pmidForNcbi && !ncbiEntry) enqueueExternalSignalFetch(epmcKey, "ncbi", fetchNcbiSignal, { pmid: pmidForNcbi });
    }
    const crossref = crossrefEntry?.data || {};
    const openCites = ocEntry?.data || {};
    const datacite = dcEntry?.data || {};
    const unpay = unpayEntry?.data || {};
    const arxiv = arxivEntry?.data || {};
    const epmc = epmcEntry?.data || {};
    const ncbi = ncbiEntry?.data || {};
    const s2 = s2Entry?.data || {};
    const badges = [];
    // Free legal copy / no free copy found; nothing while unchecked or after a failed lookup.
    const oaBadge = unpaywallBadge(unpayEntry);
    if (oaBadge) badges.push(oaBadge);
    if (crossref.hasFullText) badges.push({ text: "Full text", cls: "su-external-fulltext", title: "Full-text link detected (Crossref)" });
    if (crossref.hasFunder) badges.push({ text: "Funded", cls: "su-external-funded", title: "Funder metadata present (Crossref)" });
    if (crossref.hasUpdate) badges.push({ text: "Updated", cls: "su-external-updated", title: "Corrections/updates detected (Crossref)" });
    if (Number(openCites.count) > 0) badges.push({ text: `Open cites ${openCites.count}`, cls: "su-external-opencites", title: "Open citations from OpenCitations COCI" });
    if (datacite.hasDataset) badges.push({ text: "Dataset DOI", cls: "su-external-dataset", title: "Related dataset DOI (DataCite)" });
    if (datacite.hasSoftware) badges.push({ text: "Software DOI", cls: "su-external-software", title: "Related software DOI (DataCite)" });
    if (arxiv.id || arxivId) {
      const ver = arxiv.version ? ` ${arxiv.version}` : "";
      const cat = arxiv.primaryCategory ? ` · ${arxiv.primaryCategory}` : "";
      badges.push({ text: `arXiv${ver}`, cls: "su-external-arxiv", title: `Preprint${cat}` });
    }
    if (epmc.pmid || pmid) {
      const pm = epmc.pmid || pmid;
      const cite = epmc.citationCount ? ` · cites ${epmc.citationCount}` : "";
      badges.push({ text: "PubMed", cls: "su-external-pubmed", title: `PubMed ${pm}${cite}` });
    }
    if (epmc.pmcid || pmcid) {
      const pmc = epmc.pmcid || pmcid;
      const label = epmc.isOpenAccess ? "PMC free copy" : "PMC";
      badges.push({ text: label, cls: "su-external-pmc", title: `PubMed Central ${pmc}` });
    }
    if (Array.isArray(ncbi.meshTerms) && ncbi.meshTerms.length) {
      const top = ncbi.meshTerms.slice(0, 4).join(", ");
      badges.push({ text: "MeSH", cls: "su-external-mesh", title: `MeSH terms: ${top}` });
    }
    if (s2.paperId || (Array.isArray(s2.fields) && s2.fields.length)) {
      const fields = Array.isArray(s2.fields) && s2.fields.length ? `Fields: ${s2.fields.slice(0, 3).join(", ")}` : "";
      const infl = s2.influential ? `Influential cites: ${s2.influential}` : "";
      const tip = [fields, infl].filter(Boolean).join(" · ") || "Semantic Scholar";
      badges.push({ text: "S2", cls: "su-external-s2", title: tip });
    }
    if (!badges.length) return;
    const root = document.createElement("div");
    root.className = "su-external";
    for (const b of badges) {
      const span = document.createElement(b.href ? "a" : "span");
      if (b.href) {
        span.href = b.href;
        span.target = "_blank";
        span.rel = "noopener noreferrer";
      }
      span.className = `su-badge su-external-badge ${b.cls}`;
      span.textContent = b.text;
      if (b.title) {
        span.setAttribute("aria-label", b.title);
        span.removeAttribute("title");
        const tip = document.createElement("span");
        tip.className = "su-badge-tooltip su-external-tooltip";
        tip.textContent = b.title;
        span.appendChild(tip);
      }
      root.appendChild(span);
    }
    const qualityRow = container.querySelector(".su-quality");
    if (qualityRow) {
      qualityRow.insertAdjacentElement("afterend", root);
      return;
    }
    if (isAuthorProfile) {
      const info = container.querySelector(".gsc_a_c") || container.querySelector(".gsc_a_y");
      if (info) info.insertAdjacentElement("afterend", root);
      else container.appendChild(root);
      return;
    }
    const info = container.querySelector(".gs_a") || container.querySelector(".gs_rs") || container.querySelector(".gs_rt");
    if (info) {
      try { info.insertAdjacentElement("afterend", root); } catch { container.appendChild(root); }
    } else {
      container.appendChild(root);
    }
  }
  function getCurrentSearchQuery() {
    try {
      const u = new URL(window.location.href);
      const q = u.searchParams.get("q");
      if (q) return q.trim();
    } catch {}
    const input = document.querySelector('#gs_hdr_ts_in, input[name="q"]');
    return (input?.value ?? "").trim();
  }
  async function ensureReadingQueueSidebar() {
    const queue = await getReadingQueue();
    let root = document.getElementById("su-reading-queue-sidebar");
    if (!root) {
      root = document.createElement("div");
      root.id = "su-reading-queue-sidebar";
      root.className = "su-reading-queue-sidebar";
      document.body.appendChild(root);
    }
    if (queue.length === 0) {
      root.classList.remove("su-reading-queue-visible");
      root.innerHTML = "";
      return;
    }
    root.classList.add("su-reading-queue-visible");
    const heading = document.createElement("div");
    heading.className = "su-reading-queue-heading";
    heading.textContent = `Reading Queue (${queue.length})`;
    heading.title = "Papers you added with the + button. Click a title to open; clear all here or in the extension options.";
    const list = document.createElement("div");
    list.className = "su-reading-queue-list";
    for (const item of queue) {
      const entry = document.createElement("div");
      entry.className = "su-reading-queue-item";
      const link = document.createElement("a");
      link.href = safeHref(item.link) || "#";
      link.target = "_blank";
      link.rel = "noopener";
      link.textContent = item.title.length > 60 ? item.title.slice(0, 57) + "…" : item.title;
      link.title = item.title;
      entry.appendChild(link);
      if (item.searchQuery) {
        const query = document.createElement("div");
        query.className = "su-reading-queue-query";
        query.textContent = `“${item.searchQuery.length > 40 ? item.searchQuery.slice(0, 37) + "…" : item.searchQuery}”`;
        entry.appendChild(query);
      }
      list.appendChild(entry);
    }
    const clearBtn = document.createElement("button");
    clearBtn.type = "button";
    clearBtn.className = "su-reading-queue-clear";
    clearBtn.textContent = "Clear All";
    clearBtn.title = "Remove all items from the reading queue. You can also manage the queue in the extension options.";
    clearBtn.addEventListener("click", async () => {
      await clearReadingQueue();
      await ensureReadingQueueSidebar();
    });
    const actions = document.createElement("div");
    actions.className = "su-reading-queue-actions";
    const copyAllBibBtn = document.createElement("button");
    copyAllBibBtn.type = "button";
    copyAllBibBtn.className = "su-reading-queue-action";
    copyAllBibBtn.textContent = "Copy All BibTeX";
    copyAllBibBtn.title = "Copy BibTeX for all queued papers into the clipboard";
    const exportCsvBtn = document.createElement("button");
    exportCsvBtn.type = "button";
    exportCsvBtn.className = "su-reading-queue-action";
    exportCsvBtn.textContent = "Export CSV";
    exportCsvBtn.title = "Export the queue as a CSV spreadsheet";
    const openAllBtn = document.createElement("button");
    openAllBtn.type = "button";
    openAllBtn.className = "su-reading-queue-action";
    openAllBtn.textContent = "Open All";
    openAllBtn.title = "Open all queued papers in new tabs";
    copyAllBibBtn.addEventListener("click", async () => {
      if (queue.length === 0) return;
      const prev = copyAllBibBtn.textContent;
      copyAllBibBtn.textContent = "Copying…";
      copyAllBibBtn.disabled = true;
      try {
        const bibs = [];
        for (const item of queue) {
          const bib = await getBibTeXForQueueItem(item);
          if (bib) bibs.push(bib.trim());
        }
        const all = bibs.join("\n\n");
        await navigator.clipboard.writeText(all);
        copyAllBibBtn.textContent = "Copied!";
      } catch {
        copyAllBibBtn.textContent = "Failed";
      }
      setTimeout(() => {
        copyAllBibBtn.textContent = prev;
        copyAllBibBtn.disabled = false;
      }, 1500);
    });
    exportCsvBtn.addEventListener("click", async () => {
      if (queue.length === 0) return;
      const rows = [
        ["Title", "URL", "Search Query"],
        ...queue.map((item) => [item.title || "", item.link || "", item.searchQuery || ""])
      ];
      const csv = rows.map((r) => r.map(csvEscape).join(",")).join("\n");
      try {
        await navigator.clipboard.writeText(csv);
      } catch {}
      const blob = new Blob([csv], { type: "text/csv;charset=utf-8" });
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = "reading-queue.csv";
      document.body.appendChild(a);
      a.click();
      a.remove();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
    });
    openAllBtn.addEventListener("click", () => {
      if (queue.length === 0) return;
      if (queue.length > 10) {
        const ok = window.confirm(`Open ${queue.length} tabs?`);
        if (!ok) return;
      }
      for (const item of queue) {
        if (item.link) window.open(item.link, "_blank", "noopener");
      }
    });
    actions.appendChild(copyAllBibBtn);
    actions.appendChild(exportCsvBtn);
    actions.appendChild(openAllBtn);
    root.innerHTML = "";
    root.appendChild(heading);
    root.appendChild(list);
    root.appendChild(clearBtn);
    root.appendChild(actions);
  }
  function renderTorturedBadge(container, phrase) {
    if (container.querySelector(".su-tortured-badge")) return;
    const gsRi = container.querySelector(".gs_ri");
    const target = gsRi || container;
    const badge = document.createElement("span");
    badge.className = "su-retraction-badge su-tortured-badge";
    badge.textContent = "Tortured phrase";
    const tooltip = document.createElement("span");
    tooltip.className = "su-retraction-tooltip";
    tooltip.innerHTML = [
      `Contains &ldquo;${escapeHtml(phrase)}&rdquo; &mdash; a nonsensical paraphrase associated with paper mills and plagiarism-evasion tools.`,
      "",
      "Source: Problematic Paper Screener phrase list (Cabanac et al.)",
      '<a href="https://dbrech.irit.fr/pls/apex/f?p=9999:1" target="_blank" rel="noopener">Verify at PPS</a>'
    ].join("<br>");
    badge.appendChild(tooltip);
    badge.addEventListener("mouseenter", () => tooltip.classList.add("su-retraction-tooltip-visible"));
    badge.addEventListener("mouseleave", () => tooltip.classList.remove("su-retraction-tooltip-visible"));
    target.insertAdjacentElement("afterbegin", badge);
  }
  function renderRetractionBadge(container, state) {
    const existing = container.querySelector(".su-retraction-badge");
    if (existing) existing.remove();
    const existingLink = container.querySelector(".su-retraction-badge-link");
    if (existingLink) existingLink.remove();
    if (!state.settings.showRetractionWatch) return;
    const doi = extractDOIFromResult(container);
    const gsRi = container.querySelector(".gs_ri");
    const insertTarget = gsRi || container.querySelector(".gs_rs")?.parentElement || container;
    if (!insertTarget) return;
    const tooltip = document.createElement("span");
    tooltip.className = "su-retraction-tooltip";
    tooltip.innerHTML = [
      "This work has an update (e.g. retraction) in Crossref. Click to open the DOI page for this paper.",
      "",
      "Source: Crossref (includes Retraction Watch)",
      '<a href="https://retractionwatch.com/retraction-watch-database-user-guide/" target="_blank" rel="noopener">Verify</a>',
      " · ",
      '<a href="https://retractionwatch.com/contact/" target="_blank" rel="noopener">Report false positive</a>'
    ].join("<br>");
    let badge;
    if (doi) {
      badge = document.createElement("a");
      badge.href = "https://doi.org/" + encodeURIComponent(doi.trim());
      badge.target = "_blank";
      badge.rel = "noopener";
      badge.className = "su-retraction-badge su-retraction-badge-link";
      badge.setAttribute("aria-label", "Open DOI page for this paper (Crossref)");
      badge.textContent = "Update/retraction in Crossref";
      badge.addEventListener("click", (e) => {
        e.preventDefault();
        e.stopPropagation();
        window.open(badge.href, "_blank", "noopener");
      });
    } else {
      badge = document.createElement("span");
      badge.className = "su-retraction-badge";
      badge.setAttribute("aria-label", "Has retraction or update in Crossref");
      badge.textContent = "Update/retraction in Crossref";
    }
    badge.appendChild(tooltip);
    badge.addEventListener("mouseenter", () => { tooltip.classList.add("su-retraction-tooltip-visible"); });
    badge.addEventListener("mouseleave", () => { tooltip.classList.remove("su-retraction-tooltip-visible"); });
    const nodeToInsert = badge;
    if (gsRi) {
      gsRi.insertAdjacentElement("afterbegin", badge);
    } else {
      insertTarget.insertAdjacentElement("afterbegin", badge);
    }
  }
  // --- Quality index session cache helpers ---
  function onlyQuartilesChanged(changes) {
    if (!changes.settings || Object.keys(changes).length !== 1) return false;
    const before = { ...DEFAULT_SETTINGS, ...(changes.settings.oldValue || {}) };
    const after = { ...DEFAULT_SETTINGS, ...(changes.settings.newValue || {}) };
    return Object.keys({ ...before, ...after }).every((k) => k === "qualityQuartiles" || JSON.stringify(before[k]) === JSON.stringify(after[k]));
  }
  async function refreshState(state) {
    // Batch all storage reads into a single call
    const [storageData, persistentLocalCohort, seenData] = await Promise.all([
      batchGetStorage({
        savedPapers: {},
        settings: DEFAULT_SETTINGS,
        qualityQuartilesIndex: {},
        qualityQuartilesMeta: null,
        qualityJcrIndex: {},
        qualityJcrMeta: null,
        trajectoryVenueExpected: {},
        hiddenPapers: [],
        hiddenVenues: [],
        hiddenAuthors: [],
        customVenueList: null
      }),
      getLocalCohortCache(),
      // The opened history is read once per page; later refreshes keep the in-memory copy.
      state.seenLoaded ? null : batchGetStorage({ seenPapers: {} })
    ]);
    if (seenData) {
      const stored = seenData.seenPapers && typeof seenData.seenPapers === "object" ? seenData.seenPapers : {};
      // Visits clicked before this read finished are still pending; keep them.
      state.seen = seenMod.mergeVisits(stored, state.seenPending || {});
      state.seenLoaded = true;
    }
    const saved = storageData.savedPapers || {};
    const settings = { ...DEFAULT_SETTINGS, ...(storageData.settings || {}) };
    // The user's own venue list (options page). Kept apart from the quality index so changing it never rebuilds that cache.
    const customList = storageData.customVenueList;
    state.customVenue = customList && Array.isArray(customList.entries) && customList.entries.length
      ? { name: customList.name || "My list", map: compileCustomVenueIndex(customList.entries), labels: customListLabels(customList) }
      : null;
    const quartiles = {
      index: storageData.qualityQuartilesIndex || {},
      meta: storageData.qualityQuartilesMeta || null
    };
    const jcr = {
      index: storageData.qualityJcrIndex || {},
      meta: storageData.qualityJcrMeta || null
    };
    const hiddenPapers = Array.isArray(storageData.hiddenPapers) ? storageData.hiddenPapers : [];
    const hiddenVenues = Array.isArray(storageData.hiddenVenues) ? storageData.hiddenVenues : [];
    const hiddenAuthors = Array.isArray(storageData.hiddenAuthors) ? storageData.hiddenAuthors : [];
    const trajectoryVenueExpected =
      storageData.trajectoryVenueExpected && typeof storageData.trajectoryVenueExpected === "object"
        ? storageData.trajectoryVenueExpected
        : {};
    state.saved = saved;
    state.settings = settings;
    state.quartilesIndex = quartiles.index;
    state.quartilesMeta = quartiles.meta;
    state.jcrIndex = jcr.index;
    state.jcrMeta = jcr.meta;
    state.trajectoryVenueExpected = trajectoryVenueExpected;
    state.localCohortPersistent = persistentLocalCohort && typeof persistentLocalCohort === "object"
      ? persistentLocalCohort
      : {};
    // Hash uses only in-memory data so cache can be checked before any file I/O.
    // VHB/Impact index sizes are omitted; settings changes (rank filters) act as
    // a sufficient proxy for detecting when those files' effective contents change.
    const QUALITY_INDEX_VERSION = 4;
    const settingsHash = JSON.stringify({
      qualityFt50List: settings.qualityFt50List || "",
      qualityUtd24List: settings.qualityUtd24List || "",
      qualityAbdcRanks: settings.qualityAbdcRanks || "",
      qualityVhbRanks: settings.qualityVhbRanks || "",
      qualityFnegeRanks: settings.qualityFnegeRanks || "",
      qualityQuartiles: settings.qualityQuartiles || "",
      qualityCoreRanks: settings.qualityCoreRanks || "",
      qualityCcfRanks: settings.qualityCcfRanks || "",
      quartilesIndexKeys: Object.keys(quartiles.index || {}).length,
      jcrIndexKeys: Object.keys(jcr.index || {}).length,
      qualityIndexVersion: QUALITY_INDEX_VERSION
    });
    // Only recompile the quality index when settings changed.
    // L1: in-memory cache (survives re-renders within a page).
    let qIndexResolved = false;
    if (state.qIndexCache && state.qIndexCache.settingsHash === settingsHash) {
      state.qIndex = state.qIndexCache.qIndex;
      qIndexResolved = true;
    }
    if (!qIndexResolved && settings.showQualityBadges) {
      // On cache miss, load all data sources in parallel.
      // (All four loaders cache at window level, so repeated calls within a session are instant.)
      const [eraNorwegian, h5Index, vhbIndex, impactIndex] = await Promise.all([
        loadEraAndNorwegian(), loadH5Index(), loadVhbIndex(), loadImpactIndex()
      ]);
      state.qIndex = compileQualityIndex(state.settings, {
        quartilesIndex: state.quartilesIndex,
        quartilesMeta: state.quartilesMeta,
        jcrIndex: state.jcrIndex,
        vhbIndex,
        impactIndex,
        eraSet: eraNorwegian.eraSet,
        absIndex: eraNorwegian.absIndex,
        norwegianMap: eraNorwegian.norwegianMap,
        subtitleNames: eraNorwegian.subtitleNames,
        h5Index
      });
      // Do not keep an index built while a bundled list failed to load: the next render rebuilds it with the list.
      const listsLoaded = impactIndex.size > 0 && eraNorwegian.eraSet.size > 0;
      state.qIndexCache = listsLoaded ? { qIndex: state.qIndex, settingsHash } : null;
      // No cross-page cache: the compiled index is larger than chrome.storage.session's 10 MB quota, so the old
      // session cache never stored anything, and serializing it on every page cost more than it could save.
    } else if (!qIndexResolved) {
      state.qIndex = {
        ft50: new Set(), utd24: new Set(), preprint: new Set(),
        era: new Set(), abdc: new Map(), vhb: new Map(),
        fnege: new Map(), quartiles: new Map(), core: new Map(),
        ccf: new Map(), jcr: new Map(), impact: new Map(),
        norwegian: new Map(), abs: new Map(), h5: new Map()
      };
    }
    state.hiddenPapers = new Set(hiddenPapers);
    state.hiddenVenues = new Set(hiddenVenues);
    state.hiddenAuthors = new Set(hiddenAuthors);
    // The two datasets do not depend on each other: load them together.
    // The KCI and TSSCI lists are fetched only when their badge is on: by the reader's choice, or for a reader there.
    const reader = {
      uiLang: chrome.i18n?.getUILanguage?.() || navigator.language,
      host: location.hostname,
      hl: new URLSearchParams(location.search).get("hl") || ""
    };
    const showKci = settings.showQualityBadges && kciEnabled(settings, reader);
    const showTssci = settings.showQualityBadges && tssciEnabled(settings, reader);
    const [retractionBloom, torturedPhrases, kciIndex, tssciIndex] = await Promise.all([
      settings.showRetractionWatch ? loadRetractionBloom() : null,
      settings.showTorturedPhrases !== false ? loadTorturedPhrases() : null,
      showKci ? loadKciIndex() : null,
      showTssci ? loadTssciIndex() : null
    ]);
    state.kciIndex = kciIndex || null;
    state.tssciIndex = tssciIndex || null;
    state.retractionBloom = retractionBloom || null;
    state.torturedPhrases = torturedPhrases || null;
    applyTheme(settings.theme);
    applyBadgePalette(settings.badgePalette);
    const themeBtn = document.getElementById("su-theme-toggle");
    if (themeBtn) {
      themeBtn.textContent = themeButtonLabel(settings.theme);
      themeBtn.title = themeButtonTitle(settings.theme);
    }
    state.keywordHighlights = csvToTags(settings.keywordHighlightsCsv);
    state.keywordHighlightRegexes = (state.keywordHighlights || []).map((kw) => {
      const escaped = String(kw || "").replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      return new RegExp(`(${escaped})`, "gi");
    });
    state.keywordHighlightKey = `${settings.keywordHighlightsCsv || ""}::${settings.showSnippetCueEmphasis ? "1" : "0"}`;
    state.renderEpoch = (state.renderEpoch || 0) + 1;
    state.venueQualityCache = new Map();
  }
  // Theme choice: "auto" (Follow system), "light" or "dark". An explicit Light or Dark always wins over the
  // system setting. Keep in step with resolveTheme in src/common/theme.js (content scripts cannot import it).
  function themeButtonLabel(theme) {
    return theme === "dark" ? "Theme: Dark" : theme === "light" ? "Theme: Light" : "Theme: System";
  }
  function themeButtonTitle(theme) {
    const now = theme === "dark" ? "Dark" : theme === "light" ? "Light" : "Follow system";
    const next = theme === "light" ? "Dark" : theme === "dark" ? "Follow system" : "Light";
    return `Theme: ${now}. Click to switch to ${next}.`;
  }
  function applyTheme(theme) {
    const resolved = theme === "dark" ? "dark" : theme === "light" ? "light" : (window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light");
    // content-early.js paints the next page load from this cache before chrome.storage answers; it is only a
    // first-paint hint, and the saved setting replaces it as soon as it is read.
    try { window.localStorage.setItem("su-theme-choice", theme === "dark" || theme === "light" ? theme : "auto"); } catch (_) {}
    if (document.body) document.body.setAttribute("data-su-theme", resolved);
    if (document.documentElement) document.documentElement.setAttribute("data-su-theme", resolved);
    // content-early.js painted the background at document_start with !important; repaint it for a theme picked later,
    // or a switch to Light leaves dark text on the early dark background until the next reload.
    const early = document.getElementById("su-early-theme");
    if (early) {
      const [bg, fg] = resolved === "dark" ? ["#202124", "#e8eaed"] : ["#fff", "#202124"];
      early.textContent = early.textContent.replace(/\{[^}]*\}/, `{ background: ${bg} !important; color: ${fg} !important; }`);
    }
  }
  function applyBadgePalette(palette) {
    const value = ["soft", "bold", "colorblind", "mono", "material", "fluent", "nord", "solarized", "monoAccent", "highContrast", "inverted", "warm"].includes(palette)
      ? palette
      : "soft";
    if (document.body) document.body.setAttribute("data-su-badge-palette", value);
    if (document.documentElement) document.documentElement.setAttribute("data-su-badge-palette", value);
  }
  // --- Seen markers: opened, saved and screened state on each result row ---
  // The opened history lives in chrome.storage.local under "seenPapers" and never leaves the device.
  // Clicks are recorded by one delegated listener (see initSeenTracking) and written in batches.
  function seenRowInfo(paper) {
    return { key: paper.key, clusterId: paper.clusterId || "", title: paper.title || "" };
  }
  function renderSeenMarkers(container, paper, state) {
    if (!seenMod || !container || !paper) return;
    const settings = state.settings || {};
    const show = settings.showSeenMarkers !== false;
    const info = seenRowInfo(paper);
    const entry = show ? seenMod.lookupSeen(state.seen, info) : null;
    const markers = show
      ? seenMod.selectMarkers({
          seenEntry: entry,
          saved: !!state.saved?.[paper.key],
          screenedStatus: seenMod.lookupScreened(state.screened, info)
        })
      : [];
    container.classList.toggle("su-opened-dim", !!settings.dimOpenedResults && !!entry);
    const host = container.querySelector(".gs_ri");
    let wrap = container.querySelector(":scope > .gs_ri > .su-seen-markers");
    if (!markers.length) {
      if (wrap) wrap.remove();
      return;
    }
    if (!host) return;
    const sig = markers.map((m) => `${m.label}|${m.title}`).join("\n");
    if (wrap && wrap.dataset.suSeenSig === sig) return;
    if (!wrap) {
      wrap = document.createElement("div");
      wrap.className = "su-seen-markers";
      wrap.setAttribute("role", "group");
      wrap.setAttribute("aria-label", "Your history with this result");
      host.insertAdjacentElement("afterbegin", wrap);
    }
    wrap.dataset.suSeenSig = sig;
    wrap.textContent = "";
    for (const m of markers) {
      const chip = document.createElement("span");
      chip.className = `su-seen-chip su-seen-${m.kind}${m.status ? ` su-seen-${m.status}` : ""}`;
      chip.textContent = m.label;
      chip.title = m.title;
      wrap.appendChild(chip);
    }
  }
  // Re-draws the markers on every row already rendered (after the screening data arrives, a click, or a setting change).
  function refreshSeenMarkers(state) {
    if (!seenMod) return;
    const { results, isAuthorProfile } = scanResults();
    if (isAuthorProfile) return;
    for (const row of results) {
      if (!row.dataset.suProcessed) continue;
      const paper = getCachedPaperFast(row);
      if (paper) renderSeenMarkers(row, paper, state);
    }
  }
  // Screening decisions come from the review projects. They can be large, so they are read after the first render, not before it.
  async function loadScreenedState(state) {
    if (!seenMod || state.settings?.showSeenMarkers === false) { state.screened = null; return; }
    try {
      const projects = await getStorageMap("reviewProjects");
      state.screened = seenMod.buildScreenedMap(projects);
    } catch (_) {
      state.screened = null;
    }
    refreshSeenMarkers(state);
  }
  function initSeenTracking(state) {
    if (window.__suSeenTracking || !seenMod) return;
    window.__suSeenTracking = true;
    state.seenPending = state.seenPending || {};
    let timer = null;
    const flush = async () => {
      if (timer) { clearTimeout(timer); timer = null; }
      const pending = state.seenPending;
      if (!pending || !Object.keys(pending).length) return;
      state.seenPending = {};
      try {
        await withStorageLock("seenPapers", async () => {
          const stored = await chrome.storage.local.get({ seenPapers: {} });
          await chrome.storage.local.set({ seenPapers: seenMod.mergeVisits(stored.seenPapers, pending) });
        });
      } catch (e) {
        if (!String(e?.message || "").includes("Extension context invalidated")) {
          // Put the visits back so the next flush retries them.
          for (const [k, v] of Object.entries(pending)) {
            const prev = state.seenPending[k];
            state.seenPending[k] = prev ? { firstSeen: Math.min(prev.firstSeen, v.firstSeen), lastOpened: Math.max(prev.lastOpened, v.lastOpened), opens: prev.opens + v.opens } : v;
          }
        }
      }
    };
    const onOpen = (ev) => {
      if (state.settings?.showSeenMarkers === false) return;
      if (ev.type === "auxclick" && ev.button !== 1) return;
      // The extension hides Scholar's own [PDF] link (content.css) and shows its PDF button instead, so a click on
      // that button is the usual way a paper's file gets opened. A middle click on a button opens nothing.
      const pdfBtn = ev.target?.closest?.('button[data-act="openpdf"]');
      if (pdfBtn && ev.type === "auxclick") return;
      const link = pdfBtn ? null : ev.target?.closest?.("a[href]");
      if (!pdfBtn && !link) return;
      const row = (pdfBtn || link).closest(".gs_r");
      if (!row) return;
      // The title link, or a [PDF] / [HTML] link in the file column. Not Cited by, Related, Cite or our other buttons.
      if (link && !link.closest(".gs_rt") && !link.closest(".gs_ggs, .gs_or_ggsm")) return;
      const paper = getCachedPaperFast(row);
      const key = paper ? seenMod.seenKey(seenRowInfo(paper)) : "";
      if (!key) return;
      const now = Date.now();
      seenMod.recordVisit(state.seenPending, key, now);
      state.seen = seenMod.mergeVisits(state.seen, { [key]: { firstSeen: now, lastOpened: now, opens: 1 } });
      renderSeenMarkers(row, paper, state);
      if (!timer) timer = setTimeout(flush, 800);
    };
    // One listener on the results column covers every row, including rows Scholar adds later.
    const root = document.getElementById("gs_res_ccl_mid") || document.body;
    root.addEventListener("click", onOpen);
    root.addEventListener("auxclick", onOpen);
    // A same-tab click leaves the page right away: write what is pending before it goes.
    window.addEventListener("pagehide", flush);
    document.addEventListener("visibilitychange", () => { if (document.visibilityState === "hidden") flush(); });
  }
  // The toolbar button for "Dim results I have opened"; hidden when the markers are switched off.
  function syncDimToggle(state) {
    const el = document.getElementById("su-dim-toggle");
    if (!el) return;
    const on = !!state.settings?.dimOpenedResults;
    el.hidden = state.settings?.showSeenMarkers === false;
    // It belongs with the other results-page tools, in the Tools menu, not floating in a corner.
    const menu = document.querySelector(".su-tools-menu");
    if (menu && el.parentElement !== menu) {
      el.className = "su-filter-clear su-dim-toggle su-tools-item";
      menu.appendChild(el);
    }
    syncToolsMenu();
    el.textContent = on ? "Dim opened results: on" : "Dim opened results: off";
    el.setAttribute("aria-pressed", on ? "true" : "false");
    el.title = on ? "Opened results are dimmed. Click to show them normally." : "Click to dim results you have already opened.";
  }
  async function ensureResultUI(container, state, isAuthorProfile = false, opts = {}) {
    const inViewport = opts.inViewport !== false;
    const renderEpoch = String(state.renderEpoch || 0);
    const isDirty = container.dataset.suDirty === "1";
    let fastPaper = isAuthorProfile
      ? getCachedAuthorPaper(container)
      : getCachedPaperFast(container);
    const fastSig = `${fastPaper.key}::${(fastPaper.snippet || "").slice(0, 120)}`;
    // Skip heavy work if we've already rendered this row for the current settings epoch.
    if (!isDirty && container.dataset.suFastKey === fastSig && container.dataset.suRenderEpoch === renderEpoch) {
      return;
    }
    let paper = fastPaper;
    if (!isAuthorProfile) {
      const needsDeepScan = !paper.authorsVenue || paper.authorsVenue.includes("…") || paper.authorsVenue.length < 20;
      if (needsDeepScan) {
        paper = getCachedPaperFull(container);
      }
    }
    // For multi-version papers, use the best venue from cache if available
    if (!isAuthorProfile && state.venueCache && paper.clusterId) {
      const cachedVenue = state.venueCache.get(paper.clusterId);
      if (cachedVenue && cachedVenue.length > (paper.venue?.length || 0)) {
        // Use the cached venue if it's better
        paper = { ...paper, venue: cachedVenue };
      }
    }
    // Hide/unhide based on current settings.
    if (shouldHide(paper, state.settings, state.qIndex, state)) container.classList.add("su-hidden");
    else container.classList.remove("su-hidden");
    // Skip heavy re-render if this row's content hasn't changed (reduces latency on DOM churn).
    if (!isDirty && container.dataset.suFastKey === fastSig && container.dataset.suRenderEpoch === renderEpoch) return;
    container.dataset.suProcessed = paper.key;
    container.dataset.suFastKey = fastSig;
    container.dataset.suRenderEpoch = renderEpoch;
    delete container.dataset.suDirty;
    container.classList.remove("su-new-since-visit");
    const newBadge = getCachedElement(container, ".su-new-badge");
    if (newBadge) newBadge.remove();
    highlightKeywords(container, state, isAuthorProfile);
    if (!isAuthorProfile) {
      const fma = container.querySelector(".gs_fma");
      if (fma) container.classList.add("su-has-fma");
      else container.classList.remove("su-has-fma");
    }
    const isSaved = !!state.saved[paper.key];
    if (isSaved && state.settings.highlightSaved) container.classList.add("su-saved");
    else container.classList.remove("su-saved");
    if (!isAuthorProfile) renderSeenMarkers(container, paper, state);
    if (!isAuthorProfile) {
      getOrCreateSearchActionGrid(container);
    }
    const isRetracted = renderQuality(container, paper, state, isAuthorProfile);
    reopenQuartileNote(container, state);
    if (!isAuthorProfile) {
      ensureSearchAbstractToggle(container);
    } else {
      ensureAuthorAbstractToggle(container, state);
    }
    const isDetailed = state.settings.viewMode !== "minimal";
    if (isRetracted) {
      container
        .querySelectorAll(".su-velocity, .su-artifact-badge, .su-external, .su-citation-spike-badge, .su-code-badge, .su-emerging-badge, .su-claim-chips, .su-repro-signals, .su-top-decile-badge")
        .forEach((el) => el.remove());
    } else {
      renderEmergingScore(container, paper, state, isAuthorProfile);
      if (isDetailed) {
        renderExternalSignalBadges(container, state, isAuthorProfile, { inViewport });
        renderArtifactBadges(container, state);
        renderVelocity(container, paper, isAuthorProfile);
        // Pro: claim-evidence chips and reproducibility signals (local, from the snippet and links).
        if (signalsUi && !isAuthorProfile) {
          signalsUi.renderRowSignals(container, { settings: state.settings, allowed: signalsAllowed, ownDoi: extractDOIFromResult(container) });
        }
      } else {
        container.querySelectorAll(".su-velocity, .su-artifact-badge, .su-external, .su-claim-chips, .su-repro-signals").forEach((el) => el.remove());
      }
    }
    renderAuthorshipHeatmap(container, state, isAuthorProfile);
    // Citation spike and age-bias heatmap are cosmetic and non-blocking. When the
    // result is off-screen, defer them to idle time so they don't compete with the
    // critical render path (badges, buttons, keyword highlights).
    const applyCitationAndAge = () => {
      if (!container.isConnected) return;
      if (state.settings.showCitationSpike) {
        const citations = isAuthorProfile ? getCachedAuthorCitationCount(container) : getCitationCountFromResult(container);
        renderCitationSpikeBadge(container, paper, state, citations, isAuthorProfile);
      }
      const currentYear = new Date().getFullYear();
      const pubYear = paper.year != null ? parseYear(String(paper.year)) : null;
      const yearsAgo = pubYear != null ? currentYear - pubYear : null;
      if (state.settings.showAgeBiasHeatmap) {
        container.classList.add("su-age-bias");
        container.style.setProperty("--su-age-color", ageBiasColor(yearsAgo));
      } else {
        container.classList.remove("su-age-bias");
        container.style.removeProperty("--su-age-color");
      }
    };
    if (inViewport) {
      applyCitationAndAge();
    } else if (typeof requestIdleCallback === "function") {
      requestIdleCallback(applyCitationAndAge, { timeout: 3000 });
    } else {
      setTimeout(applyCitationAndAge, 500);
    }
    if (!isRetracted && !isAuthorProfile && state.settings.showRetractionWatch && !state.retractionBloom) {
      const doi = extractDOIFromResult(container);
      if (doi && inViewport && container.dataset.suRetractChecked !== "1") {
        container.dataset.suRetractChecked = "1";
        const runRetractionCheck = () => {
          checkRetractionStatus(doi).then((isRetracted) => {
            if (isRetracted && container.isConnected) renderRetractionBadge(container, state);
          });
        };
        if (typeof requestIdleCallback === "function") {
          requestIdleCallback(runRetractionCheck, { timeout: 2000 });
        } else {
          runRetractionCheck();
        }
      }
    }
    // Tortured-phrase screening (Problematic Paper Screener phrase list)
    if (!isAuthorProfile && state.settings.showTorturedPhrases !== false && state.torturedPhrases && container.dataset.suTorturedChecked !== "1") {
      container.dataset.suTorturedChecked = "1";
      const rowText = ((text(getCachedElement(container, ".gs_rt")) || "") + " " + (text(getCachedElement(container, ".gs_rs")) || "")).toLowerCase();
      if (rowText.length > 20) {
        const hit = state.torturedPhrases.find((ph) => rowText.includes(ph));
        if (hit) renderTorturedBadge(container, hit);
      }
    }
    // Inline citation tooltip (APA/MLA/BibTeX) on hover.
    const titleLink = isAuthorProfile
      ? getCachedElement(container, ".gsc_a_at")
      : getCachedElement(container, ".gs_rt a");
    // On a search row, the footer link line (Save, Cite, Cited by). The first .gs_fl can be Scholar's file column,
    // which the action column replaces, so notices placed there would not show.
    const fl = isAuthorProfile
      ? getCachedElement(container, ".gsc_a_c")
      : (container.querySelector(".gs_ri > .gs_fl") || getCachedElement(container, ".gs_fl"));
    if (!isAuthorProfile) renderRowLinks(container);
    let citeTarget = null;
    if (!isAuthorProfile && fl) {
      const flLinks = Array.from(fl.querySelectorAll("a"));
      citeTarget =
        flLinks.find((a) => /^Cite$/i.test((text(a) || "").trim())) ||
        flLinks.find((a) => /\bcite\b/i.test((text(a) || "").trim())) ||
        null;
    }
    if (!citeTarget) citeTarget = titleLink;
    if (citeTarget) attachInlineCitationTooltip(citeTarget, paper);
    // Buttons (create once, update state each pass).
    if (!fl) return;
    let bar = getCachedElement(container, ".su-btnbar");
    if (!bar) {
      bar = document.createElement("span");
      bar.className = "su-btnbar";
      const removeBtn = createButton("Remove", { danger: true, act: "remove" });
      removeBtn.title = "Remove this paper from your saved list. Only visible if you have saved papers.";
      if (!isAuthorProfile) {
        const hideBtn = createButton("Hide", { act: "hide" });
        hideBtn.title = "Hide this result: choose to hide this paper only, the whole venue/journal, or this author. Manage hidden items in the extension options.";
        bar.append(hideBtn);
      }
      if (!isAuthorProfile) {
        const queueBtn = document.createElement("button");
        queueBtn.type = "button";
        queueBtn.className = "su-btn su-queue-btn";
        queueBtn.dataset.act = "addqueue";
        queueBtn.textContent = "+";
        queueBtn.title = "Add this paper to your reading queue. Open the queue from the extension icon or the list that appears when the queue has items.";
        queueBtn.setAttribute("aria-label", "Add to reading queue");
        bar.append(queueBtn);
        const pdfBtn = createButton("PDF", { act: "openpdf" });
        const pdfTip = "Open the best available PDF: tries publisher link first, then arXiv/SSRN if present, then a search.";
        pdfBtn.title = pdfTip;
        attachFloatingTooltip(pdfBtn, pdfTip);
        bar.append(pdfBtn);
        const copyBibBtn = createButton("Copy Bib", { act: "copybib" });
        copyBibBtn.title = "Copy a BibTeX entry for this paper to the clipboard for use in LaTeX or reference managers.";
        bar.append(copyBibBtn);
        // Scholar does not show DOIs. When the result's own links or snippet contain one, offer to copy it.
        // Read from the page only: no lookup.
        const doi = findResultDoi(
          Array.from(container.querySelectorAll("a[href]")).map((a) => a.getAttribute("href") || ""),
          container.querySelector(".gs_rs")?.textContent || ""
        );
        if (doi) {
          const doiBtn = createButton("DOI", { act: "copydoi" });
          doiBtn.dataset.doi = doi;
          doiBtn.title = `Copy the DOI ${doi}`;
          doiBtn.setAttribute("aria-label", `Copy DOI ${doi}`);
          bar.append(doiBtn);
        }
        const mdBtn = createButton("M", { act: "copymd" });
        const mdTip = "Copy to clipboard as Markdown: title (linked), authors, year, abstract, and #tags. Paste into Obsidian or Notion for a formatted note.";
        mdBtn.title = mdTip;
        mdBtn.classList.add("su-btn-md");
        attachFloatingTooltip(mdBtn, mdTip);
        bar.append(mdBtn);
      }
      bar.append(removeBtn);
      fl.appendChild(bar);
      if (!isAuthorProfile) {
        getOrCreateSearchActionGrid(container);
      }
      bar.addEventListener("click", async (e) => {
        const btn = e.target?.closest?.("button[data-act]");
        if (!btn) return;
        const act = btn.dataset.act;
        if (act === "remove") {
          const p = isAuthorProfile
            ? getCachedAuthorPaper(container)
            : extractPaperFromResult(container);
          await removePaper(p.key);
          await refreshState(state);
          await ensureResultUI(container, state, isAuthorProfile);
        } else if (act === "addqueue") {
          const p = extractPaperFromResult(container);
          const searchQuery = getCurrentSearchQuery();
          await addToReadingQueue({ title: p.title, link: p.url || "#", searchQuery });
          await ensureReadingQueueSidebar();
          const prevText = btn.textContent;
          btn.textContent = "✓";
          btn.disabled = true;
          setTimeout(() => { btn.textContent = prevText; btn.disabled = false; }, 1200);
        } else if (act === "openpdf") {
          const p = isAuthorProfile ? getCachedAuthorPaper(container) : extractPaperFromResult(container);
          const best = getBestPdfUrl(container);
          if (best && isHttpUrl(best.url)) {
            window.open(best.url, "_blank", "noopener");
          } else {
            const q = encodeURIComponent((p.title || "paper") + " pdf");
            window.open(`https://www.google.com/search?q=${q}`, "_blank", "noopener");
          }
        } else if (act === "copybib") {
          const p = isAuthorProfile
            ? getCachedAuthorPaper(container)
            : extractPaperFromResult(container);
          const label = btn.textContent;
          try {
            btn.textContent = "…";
            btn.disabled = true;
            const found = await findBibTeXForPaper(p, container);
            await navigator.clipboard.writeText(found.bib);
            btn.textContent = "Copied";
            announce("BibTeX copied to the clipboard.");
            importModuleWithRetry("dist/common/rating-prompt.js").then((m) => m.recordWin()).catch(() => {});
            // Scholar's entry (or one built from the row) can drop an author or cut a surname to one letter.
            // With a DOI, ask Crossref for the author list now, on this click only, and offer a fix.
            clearBibAuthorNotice(fl);
            if (found.source !== "crossref" && found.doi) {
              checkBibAuthorsWithCrossref(found.bib, found.doi, fl).catch(() => {});
            }
          } catch {
            btn.textContent = "Failed";
            announce("Could not copy the BibTeX.");
          }
          setTimeout(() => {
            btn.textContent = label;
            btn.disabled = false;
          }, 1500);
        } else if (act === "copydoi") {
          const label = btn.textContent;
          try {
            await navigator.clipboard.writeText(btn.dataset.doi || "");
            btn.textContent = "Copied";
            announce("DOI copied to the clipboard.");
          } catch {
            btn.textContent = "Failed";
          }
          setTimeout(() => { btn.textContent = label; }, 1500);
        } else if (act === "copymd") {
          const p = isAuthorProfile
            ? getCachedAuthorPaper(container)
            : extractPaperFromResult(container);
          const snippetText = getSnippetText(container);
          const authorsPart = (p.authorsVenue || "").split(/\s*[-–—]\s*/)[0]?.trim() || "";
          const year = p.year != null ? String(p.year).replace(/\D/g, "").slice(0, 4) : "";
          const link = (p.url || "").trim() || "#";
          const title = (p.title || "Untitled").trim();
          const abstract = (snippetText || "").trim() || "";
          const lines = [
            `**Title:** [${title}](${link})`,
            `**Authors:** ${authorsPart || "—"}`,
            `**Year:** ${year || "—"}`,
            abstract ? `**Abstract:** ${abstract}` : "",
            "#tags: [[Topic]] [[Scholar]]"
          ].filter(Boolean);
          const markdown = lines.join("\n");
          const prevText = btn.textContent;
          try {
            await navigator.clipboard.writeText(markdown);
            btn.textContent = "✓";
          } catch {
            btn.textContent = "Failed";
          }
          setTimeout(() => { btn.textContent = prevText; }, 1500);
        } else if (act === "idealineage") {
          const entitlement = await getEntitlementStatus();
          if (!entitlement.paid) {
            promptPro({ featureId: "citationLineage" });
            return;
          }
          const p = isAuthorProfile
            ? getCachedAuthorPaper(container)
            : extractPaperFromResult(container);
          const prevText = btn.textContent;
          btn.textContent = "Loading…";
          btn.disabled = true;
          try {
            await openIdeaLineageOverlay(container, p);
          } catch (_) {
            // Ignore; overlay handles errors.
          } finally {
            btn.textContent = prevText;
            btn.disabled = false;
          }
        } else if (act === "hide") {
          const p = isAuthorProfile
            ? getCachedAuthorPaper(container)
            : extractPaperFromResult(container);
          const menu = document.createElement("div");
          menu.className = "su-hide-menu";
          menu.innerHTML = [
            '<button type="button" data-hide="paper">Hide this paper</button>',
            '<button type="button" data-hide="venue">Hide this venue</button>',
            '<button type="button" data-hide="author">Hide this author</button>'
          ].join("");
          const close = () => { menu.remove(); document.removeEventListener("click", close); };
          document.body.appendChild(menu);
          const rect = btn.getBoundingClientRect();
          menu.style.left = rect.left + "px";
          menu.style.top = rect.bottom + 4 + "px";
          requestAnimationFrame(() => document.addEventListener("click", close));
          menu.addEventListener("click", async (e) => {
            const which = e.target?.dataset?.hide;
            if (!which) return;
            e.stopPropagation();
            if (which === "paper") {
              await addHiddenPaper(p.key);
            } else if (which === "venue") {
              const vn = normalizeVenueName(p.venue);
              if (vn) await addHiddenVenue(vn);
            } else if (which === "author") {
              const authorsPart = (p.authorsVenue || "").split(/\s*[-–—]\s*/)[0] || "";
              const first = authorsPart.split(/\s*,\s*|\s+and\s+/i).map((a) => a.trim()).filter(Boolean)[0];
              if (first) await addHiddenAuthor(normalizeAuthorForHide(first));
            }
            close();
            await refreshState(state);
            if (window.suProcessAll) await window.suProcessAll();
          });
        }
      });
    }
    const authorGrid = isAuthorProfile ? getOrCreateAuthorBadgeGrid(container) : null;
    let lineageBtn = container.querySelector(".su-lineage-badge, .su-btn[data-act='idealineage']");
    if (!lineageBtn) {
      lineageBtn = createButton("Lineage", { act: "idealineage" });
      lineageBtn.title = "Show idea lineage for this paper (citations + semantic similarity).";
    }
    if (isAuthorProfile && authorGrid) {
      lineageBtn.classList.add("su-lineage-badge");
      placeInAuthorBadgeGrid(authorGrid, lineageBtn, "lineage");
      bindIdeaLineageButton(lineageBtn, container);
    } else if (!isAuthorProfile) {
      const searchGrid = getOrCreateSearchActionGrid(container);
      lineageBtn.classList.remove("su-lineage-badge");
      placeInSearchActionGrid(searchGrid, lineageBtn, "idealineage");
    } else if (bar && lineageBtn.parentElement !== bar) {
      lineageBtn.classList.remove("su-lineage-badge");
      bar.appendChild(lineageBtn);
    }
    const removeBtn = bar.querySelector('button[data-act="remove"]');
    if (removeBtn) removeBtn.style.display = isSaved ? "" : "none";
  }
  // ---- "View article" page (/citations?view_op=view_citation) ----------------------------------------------
  // Badges on the venue, full-metadata Save / BibTeX / RIS, numbers from the citation chart, the DOI and retraction
  // check, and where the profile's owner sits among the authors. All free, all read from the open page: no request.
  let articlePageMod = null;
  function readArticlePage() {
    const table = document.getElementById("gsc_oci_table");
    const titleEl = document.getElementById("gsc_oci_title");
    if (!table || !titleEl) return null;
    const titleLink = titleEl.querySelector("a.gsc_oci_title_link") || titleEl.querySelector("a");
    const rows = Array.from(table.children).filter((el) => el.classList.contains("gs_scl")).map((row) => {
      const valueEl = row.querySelector(".gsc_oci_value");
      const cited = valueEl?.querySelector('a[href*="cites="]');
      const hasGraph = !!valueEl?.querySelector("#gsc_oci_graph_bars, #gsc_oci_graph");
      return {
        label: text(row.querySelector(".gsc_oci_field")),
        value: (valueEl?.textContent || "").trim(),
        isDescription: valueEl?.id === "gsc_oci_descr" || !!valueEl?.querySelector("#gsc_oci_descr"),
        isCitations: hasGraph || (!!cited && !valueEl.querySelector(".gsc_oci_merged_snippet")),
        citedByText: cited ? text(cited) : "",
        citedByHref: cited?.getAttribute("href") || "",
        el: row,
        valueEl,
      };
    });
    const bars = Array.from(document.querySelectorAll("#gsc_oci_graph_bars a.gsc_oci_g_a")).map((a) => {
      let year = null;
      try { year = new URL(a.getAttribute("href") || "", location.origin).searchParams.get("as_ylo"); } catch (_) {}
      return { year, count: text(a.querySelector(".gsc_oci_g_al")) };
    });
    const ownerName = Array.from(document.querySelectorAll('#gsc_sb_ui a[href*="user="]')).map((a) => text(a)).find(Boolean) || "";
    const pdfLink = document.querySelector("#gsc_oci_title_gg a[href]");
    return {
      title: text(titleEl),
      url: titleLink ? tryGetHref(titleLink) || "" : "",
      pdfUrl: pdfLink ? tryGetHref(pdfLink) || "" : "",
      ownerName,
      rows,
      bars,
    };
  }
  async function renderArticlePage(state) {
    const raw = readArticlePage();
    if (!raw) return;
    if (!articlePageMod) articlePageMod = await importModuleWithRetry("dist/common/article-page.js");
    const A = articlePageMod;
    const article = A.articleFromPage(raw);
    if (!article) return;
    document.querySelectorAll("[data-su-article]").forEach((el) => el.remove());
    const rowFor = (pred) => raw.rows.find(pred);
    const mark = (el) => { el.setAttribute("data-su-article", "1"); return el; };
    const doi = findResultDoi(
      [raw.url, raw.pdfUrl, ...Array.from(document.querySelectorAll("#gsc_oci_table a[href]")).map((a) => a.getAttribute("href") || "")],
      ""
    );
    const key = article.clusterId ? `cid:${article.clusterId}` : computeKey({ url: article.url, title: article.title, authors: article.authors.join(", "), year: article.year });

    // 1. Journal badges on the venue line: the same renderer, data and settings as results and profiles.
    const venueRow = rowFor((r) => r.valueEl && tidyText(r.value) === article.venue && article.venue);
    if (venueRow && state.settings.showQualityBadges) {
      const anchor = mark(document.createElement("span"));
      anchor.className = "su-article-venue-anchor";
      venueRow.valueEl.appendChild(anchor);
      renderQuality(venueRow.valueEl, { venue: article.venue, _authorsVenueEl: anchor }, state, false);
      venueRow.valueEl.querySelectorAll(".su-quality").forEach(mark);
      reopenQuartileNote(venueRow.valueEl, state);
    }

    // 2 and 4. Save, Copy BibTeX, Copy RIS, Copy DOI, and the retraction check, under the title.
    const bar = mark(document.createElement("div"));
    bar.className = "su-article-actions";
    bar.setAttribute("role", "group");
    bar.setAttribute("aria-label", "Scholar Utility Belt actions for this article");
    const saved = !!state.saved[key];
    const saveBtn = createButton(saved ? "Saved" : "Save to library", { act: "article-save" });
    saveBtn.title = saved ? "This paper is in your library." : "Save this paper to your library with its full author list, volume, pages and abstract.";
    if (saved) saveBtn.disabled = true;
    const bibBtn = createButton("Copy BibTeX", { act: "article-bib" });
    bibBtn.title = "Copy BibTeX with every author, volume, issue, pages and publisher shown on this page.";
    const risBtn = createButton("Copy RIS", { act: "article-ris" });
    risBtn.title = "Copy RIS (EndNote, Zotero, Mendeley) with the same fields.";
    bar.append(saveBtn, bibBtn, risBtn);
    if (doi) {
      const doiBtn = createButton("DOI", { act: "copydoi" });
      doiBtn.dataset.doi = doi;
      doiBtn.title = `Copy the DOI ${doi}`;
      doiBtn.setAttribute("aria-label", `Copy DOI ${doi}`);
      bar.append(doiBtn);
    }
    if (doi && state.settings.showRetractionWatch && state.retractionBloom && bloomHasDoi(doi, state.retractionBloom)) {
      const flag = document.createElement("span");
      flag.className = "su-badge su-retraction-neutral";
      flag.textContent = "Potential update/retraction";
      flag.title = "This DOI is on the bundled list built from the Retraction Watch database. Check the publisher's page.";
      bar.append(flag);
    }
    const status = document.createElement("span");
    status.className = "su-article-status";
    status.setAttribute("role", "status");
    bar.append(status);
    const say = (msg) => { status.textContent = msg; setTimeout(() => { if (status.textContent === msg) status.textContent = ""; }, 2500); };
    bar.addEventListener("click", async (e) => {
      const btn = e.target?.closest?.("button[data-act]");
      if (!btn) return;
      const act = btn.dataset.act;
      try {
        if (act === "article-save") {
          await upsertPaper({
            key, title: article.title, url: article.url, authorsVenue: A.authorsVenueLine(article), venue: article.venue,
            year: article.year, snippet: article.abstract, abstract: article.abstract, doi: doi || "", pdfUrl: article.pdfUrl,
            volume: article.volume, issue: article.issue, pages: article.pages, publisher: article.publisher,
            clusterId: article.clusterId, citedByUrl: rowFor((r) => r.isCitations)?.citedByHref || "",
            sourcePageUrl: location.href, savedAt: new Date().toISOString(),
          });
          await refreshState(state);
          btn.textContent = "Saved";
          btn.disabled = true;
          say("Saved to your library.");
        } else if (act === "article-bib") {
          await navigator.clipboard.writeText(A.articleBibTeX(article, doi || ""));
          say("BibTeX copied.");
          importModuleWithRetry("dist/common/rating-prompt.js").then((m) => m.recordWin()).catch(() => {});
        } else if (act === "article-ris") {
          await navigator.clipboard.writeText(A.articleRis(article, doi || ""));
          say("RIS copied.");
        } else if (act === "copydoi") {
          await navigator.clipboard.writeText(btn.dataset.doi || "");
          say("DOI copied.");
        }
      } catch (_) {
        say("That did not work. Try again.");
      }
    });
    const titleWrap = document.getElementById("gsc_oci_title_wrapper") || document.getElementById("gsc_oci_title");
    titleWrap.insertAdjacentElement("afterend", bar);

    // 3. Plain numbers from Scholar's own chart.
    const citesRow = rowFor((r) => r.isCitations);
    const lines = A.citationStatsLines(A.citationStats(article));
    if (citesRow?.valueEl && lines.length) {
      const p = mark(document.createElement("p"));
      p.className = "su-article-note su-article-cites";
      p.textContent = `${lines.join(" · ")}.`;
      p.title = "From the citation chart on this page. The current year is partial, so it is left out of the peak and the trend.";
      citesRow.valueEl.appendChild(p);
    }

    // 5. Where the profile's owner sits among the authors.
    const authorsRow = raw.rows[0];
    const pos = A.authorPosition(article.authors, article.ownerName);
    if (authorsRow?.valueEl && pos) {
      const p = mark(document.createElement("p"));
      p.className = "su-article-note su-article-author-pos";
      p.textContent = A.authorPositionText(pos, article.ownerName, article.authorsTruncated);
      authorsRow.valueEl.appendChild(p);
    }
  }
  function tidyText(s) {
    return String(s || "").replace(/\s+/g, " ").trim();
  }
  function scanResults() {
    // Check if we're on an author profile page
    const isAuthorProfile =
      !!document.querySelector("#gsc_prf_in, #gsc_prf") ||
      /^\/citations\b/.test(window.location.pathname) ||
      (document.querySelector(".gsc_a_tr") !== null && document.querySelector("#gsc_prf_in") !== null);
    if (isAuthorProfile) {
      return {
        results: Array.from(document.querySelectorAll(".gsc_a_tr")),
        isAuthorProfile: true
      };
    } else {
      // For search results, get all .gs_r elements
      // This includes both main results and version results (gs_r gs_or gs_scl)
      // Scholar also gives its "Related searches" block, the alert footer and the "User profiles for" block the gs_r class;
      // a paper result has a title and a result body (gs_ri) or a cluster id.
      const allResults = Array.from(document.querySelectorAll(".gs_r")).filter((r) => r.querySelector(".gs_rt") && (r.querySelector(".gs_ri") || r.dataset.cid));
      return {
        results: allResults,
        isAuthorProfile: false
      };
    }
  }
  function extractAuthorName() {
    // Try to find the author name from the profile page
    const nameEl = document.querySelector("#gsc_prf_in");
    if (nameEl) {
      // Get text content, removing any edit buttons or extra elements
      const nameText = nameEl.cloneNode(true);
      // Remove edit button if present
      const editBtn = nameText.querySelector("a[aria-label='Edit profile'], .gsc_prf_btn");
      if (editBtn) editBtn.remove();
      return nameText.textContent.trim();
    }
    return null;
  }
  function isScholarHostname(hostname) {
    const h = String(hostname || "").toLowerCase();
    return h === "scholar.google.com" || h.startsWith("scholar.google.");
  }
  function generateAuthorNameVariations(fullName) {
    // Generate variations like "BM Ampel", "B Ampel", "Benjamin M. Ampel", etc.
    const baseName = stripNameCredentials(fullName);
    const baseNoSuffix = stripTrailingSuffixTokens(baseName);
    const variations = new Set([fullName, baseName]);
    if (baseNoSuffix && baseNoSuffix !== baseName) variations.add(baseNoSuffix);
    // Split name into parts
    const parts = baseName.split(/\s+/).filter(p => p.length > 0);
    if (parts.length >= 2) {
      const lastName = parts[parts.length - 1];
      const firstNames = parts.slice(0, -1);
      // Full name
      variations.add(fullName);
      // Last name only
      variations.add(lastName);
      // First initial + Last name
      if (firstNames.length > 0) {
        const firstInitial = firstNames[0][0];
        variations.add(`${firstInitial} ${lastName}`);
        variations.add(`${firstInitial}${lastName}`);
      }
      // All initials + Last name
      if (firstNames.length > 0) {
        const initials = firstNames.map(n => n[0]).join("");
        variations.add(`${initials} ${lastName}`);
        variations.add(`${initials}${lastName}`);
      }
      // First name + Last name (if middle names present)
      if (firstNames.length >= 1) {
        variations.add(`${firstNames[0]} ${lastName}`);
      }
      // Common abbreviations
      if (firstNames.some(n => n.toLowerCase() === "benjamin")) {
        variations.add(`B ${lastName}`);
        variations.add(`B${lastName}`);
        variations.add(`BM ${lastName}`);
        variations.add(`BM${lastName}`);
      }
    }
    return Array.from(variations).filter(v => v.length > 0);
  }
  function highlightAuthorName(container, authorVariations) {
    const authorDivs = container.querySelectorAll("div.gs_gray");
    for (const authorDiv of authorDivs) {
      if (authorDiv.dataset.suAuthorHighlighted === "true") continue;
      const authorSpans = authorDiv.querySelectorAll(".su-author");
      if (authorSpans.length > 0) {
        // Authorship heatmap already wrapped names in .su-author spans; add highlight to the profile owner
        for (const span of authorSpans) {
          const name = (span.textContent || "").trim();
          if (isAuthorVariation(name, authorVariations)) {
            span.classList.add("su-author-highlight");
          }
        }
        authorDiv.dataset.suAuthorHighlighted = "true";
        continue;
      }
      const authorText = authorDiv.textContent || "";
      const authorNames = parseAuthors(authorText);
      if (authorNames.some((name) => isAuthorVariation(name, authorVariations))) {
        authorDiv.dataset.suAuthorHighlighted = "true";
        if (authorDiv.__suOrigAuthorHTML === undefined) {
          authorDiv.__suOrigAuthorHTML = authorDiv.innerHTML;
        }
        const fragments = authorText.split(/(\s*,\s*)/);
        authorDiv.textContent = "";
        for (const fragment of fragments) {
          if (!fragment) continue;
          if (/^\s*,\s*$/.test(fragment)) {
            authorDiv.appendChild(document.createTextNode(fragment));
            continue;
          }
          if (isAuthorVariation(fragment, authorVariations)) {
            const span = document.createElement("span");
            span.className = "su-author-highlight";
            span.textContent = fragment;
            authorDiv.appendChild(span);
          } else {
            authorDiv.appendChild(document.createTextNode(fragment));
          }
        }
      }
    }
  }
  /**
   * Clicks "Show more" once and waits for the answer. Returns true when more remain, false when the
   * list has ended, and null when Scholar did not answer in time (slow connection, captcha, rate
   * limit). Before, a fixed one-second wait read a button that was still disabled mid-load as "no
   * more", so a slow load was reported as a complete profile and the stats were wrong.
   */
  async function loadAllPublications() {
    const showMoreBtn = document.getElementById("gsc_bpf_more");
    if (!showMoreBtn || showMoreBtn.disabled) {
      return false; // No more to load or button doesn't exist
    }
    const before = scanResults().results.length;
    showMoreBtn.click();
    const deadline = Date.now() + 10000;
    while (Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 250));
      const btn = document.getElementById("gsc_bpf_more");
      if (!btn) return false;
      if (scanResults().results.length > before) return !btn.disabled; // rows arrived: re-enabled means more
    }
    return null;
  }
  async function loadAllPublicationsRecursively(opts = {}) {
    const cfg = typeof opts === "number" ? { maxAttempts: opts } : (opts || {});
    const maxAttempts = Number.isFinite(cfg.maxAttempts) ? cfg.maxAttempts : 50;
    const maxPubsRaw = cfg.maxPubs == null ? Infinity : Number(cfg.maxPubs);
    const maxPubs = Number.isFinite(maxPubsRaw) && maxPubsRaw > 0 ? maxPubsRaw : Infinity;
    // Load publications by clicking "Show more" until it's disabled or we reach maxPubs
    for (let i = 0; i < maxAttempts; i++) {
      const currentCount = scanResults().results.length;
      if (currentCount >= maxPubs) {
        return { status: "partial", reason: "maxPubs", count: currentCount };
      }
      const hasMore = await loadAllPublications();
      const nextCount = scanResults().results.length;
      if (hasMore === null) {
        return { status: "partial", reason: "timeout", count: nextCount };
      }
      if (!hasMore) {
        return { status: "complete", count: nextCount };
      }
      // Small delay between clicks to avoid overwhelming the page
      await new Promise(resolve => setTimeout(resolve, 500));
    }
    return { status: "partial", reason: "maxAttempts", count: scanResults().results.length };
  }
  function extractCitationCount(gscTr) {
    // Citation count is in .gsc_a_c > a.gsc_a_ac
    const citedByCell = gscTr.querySelector(".gsc_a_c");
    const citedByLink = citedByCell?.querySelector("a.gsc_a_ac");
    if (citedByLink) {
      const citationText = text(citedByLink).trim();
      // Whole number in any interface language: "130", "1,234", "1.234" or "1 234".
      const num = parseInt(citationText.replace(/\D/g, ""), 10);
      return isNaN(num) ? 0 : num;
    }
    return 0;
  }
  function parseAuthors(authorsText) {
    // Parse author list like "B Ampel, S Samtani, H Chen" or "BM Ampel, S Samtani, H Zhu, H Chen, JF Nunamaker Jr"
    if (!authorsText) return [];
    // Split by comma and clean up
    return authorsText
      .split(",")
      .map(a => stripNameCredentials(a.trim()))
      .filter(a => a.length > 0 && !isCredentialOnly(a))
      .filter(a => !isEllipsisAuthor(a));
  }
  function isEllipsisAuthor(name) {
    const cleaned = String(name || "").replace(/\s+/g, "").replace(/\.+/g, ".").trim();
    if (!cleaned) return true;
    if (cleaned === "." || cleaned === ".." || cleaned === "...") return true;
    if (cleaned === "…" || cleaned === "…." || cleaned === "…") return true;
    return false;
  }
  const SU_AUTHOR_SUFFIXES = new Set(["jr", "sr", "ii", "iii", "iv", "v"]);
  const SU_AUTHOR_PREFIXES = new Set([
    "dr", "prof", "professor", "mr", "mrs", "ms", "miss", "sir", "dame"
  ]);
  const SU_AUTHOR_CREDENTIALS = new Set([
    "phd", "dphil", "md", "mba", "jd", "esq", "dds", "dmd", "dvm", "pharmd", "do", "dnp", "dpt", "od",
    "ms", "ma", "msc", "mcs", "mse", "meng", "m.eng", "mph", "mpa", "mpp", "msw",
    "bs", "ba", "bsc", "beng", "b.eng",
    "cpa", "cfa", "cissp", "cism", "cisa", "csp", "pe", "peng", "p.eng",
    "rn", "lcsw", "lmft", "lpc", "np", "pa",
    "facp", "facc", "facs", "frcpc", "frcs", "frs"
  ]);
  function stripDiacritics(value) {
    return String(value || "")
      .normalize("NFKD")
      .replace(/[\u0300-\u036f]/g, "");
  }
  function normalizeNameToken(token) {
    return stripDiacritics(token)
      .replace(/[^a-z0-9]/gi, "")
      .toLowerCase();
  }
  function isCredentialToken(token) {
    const t = normalizeNameToken(token);
    if (!t) return false;
    if (SU_AUTHOR_CREDENTIALS.has(t)) return true;
    // Handle "P.Eng" / "P.E." and similar dotted abbreviations.
    if (t === "peng" && SU_AUTHOR_CREDENTIALS.has("p.eng")) return true;
    return false;
  }
  function isCredentialOnly(name) {
    const tokens = String(name || "").split(/\s+/).map(normalizeNameToken).filter(Boolean);
    return tokens.length > 0 && tokens.every((t) => SU_AUTHOR_CREDENTIALS.has(t));
  }
  function stripNameCredentials(name) {
    if (!name) return "";
    const base = stripLeadingTitles(String(name).replace(/\*+$/, "").trim());
    if (!base) return "";
    const parts = base.split(/\s*[,，‚‛﹐﹑;]+\s*/).map(p => p.trim()).filter(Boolean);
    const primary = parts[0] || "";
    const kept = [];
    for (let i = 1; i < parts.length; i++) {
      const segment = parts[i];
      const tokens = segment.split(/\s+/).filter(Boolean);
      const normalized = tokens.map(normalizeNameToken).filter(Boolean);
      if (normalized.length === 1 && SU_AUTHOR_SUFFIXES.has(normalized[0])) {
        kept.push(segment);
        continue;
      }
      if (tokens.length > 0 && tokens.every(isCredentialToken)) {
        continue;
      }
      kept.push(segment);
    }
    const joined = kept.length ? `${primary}, ${kept.join(", ")}` : primary;
    return stripTrailingCredentialsNoComma(joined);
  }
  function stripTrailingSuffixTokens(name) {
    const tokens = String(name || "").trim().split(/\s+/).filter(Boolean);
    while (tokens.length > 1) {
      const last = normalizeNameToken(tokens[tokens.length - 1].replace(/[.,]+$/g, ""));
      if (last && SU_AUTHOR_SUFFIXES.has(last)) {
        tokens.pop();
        continue;
      }
      break;
    }
    return tokens.join(" ");
  }
  function stripLeadingTitles(name) {
    const tokens = String(name || "").trim().split(/\s+/).filter(Boolean);
    if (tokens.length === 0) return "";
    while (tokens.length > 1) {
      const raw = tokens[0].replace(/^[^a-z0-9]+/i, "").replace(/[.,]+$/g, "");
      const norm = normalizeNameToken(raw);
      if (norm && SU_AUTHOR_PREFIXES.has(norm)) {
        tokens.shift();
        continue;
      }
      break;
    }
    return tokens.join(" ");
  }
  // Credentials that are also family names (Yong Ma, Quan Do, Wei Peng). With no comma before them they count as a
  // credential only when written with dots ("M.A."); after a comma stripNameCredentials removes them as before.
  const SU_SURNAME_CREDENTIALS = new Set(["ma", "do", "ba", "pa", "pe", "peng", "meng", "beng"]);
  function stripTrailingCredentialsNoComma(name) {
    const tokens = String(name || "").trim().split(/\s+/).filter(Boolean);
    if (tokens.length <= 1) return String(name || "").trim();
    while (tokens.length > 1) {
      const raw = tokens[tokens.length - 1];
      const last = raw.replace(/[.,]+$/, "");
      const maybeSurname = SU_SURNAME_CREDENTIALS.has(normalizeNameToken(last)) && !/[a-z]\.[a-z]/i.test(raw);
      if (isCredentialToken(last) && !maybeSurname) {
        tokens.pop();
        continue;
      }
      break;
    }
    return tokens.join(" ");
  }
  function runAuthorNameTests() {
    const cases = [
      {
        input: "Amrou Awaysheh, PhD, MBA",
        stripped: "Amrou Awaysheh",
        last: "awaysheh"
      },
      {
        input: "Paul Bliese, Ph.D., MBA, CISSP",
        stripped: "Paul Bliese",
        last: "bliese"
      },
      {
        input: "Paul Bliese, Ph.D.",
        stripped: "Paul Bliese",
        last: "bliese"
      },
      {
        input: "Dr. Paul T. Bartone",
        stripped: "Paul T. Bartone",
        last: "bartone"
      },
      {
        input: "J F Nunamaker, Jr.",
        stripped: "J F Nunamaker, Jr.",
        last: "nunamaker"
      },
      {
        input: "Jane Q Public, M.D., PhD, FACC",
        stripped: "Jane Q Public",
        last: "public"
      },
      {
        input: "John Doe, Jr., PhD",
        stripped: "John Doe, Jr.",
        last: "doe"
      },
      {
        input: "Mary Ann Smith Jr., MBA",
        stripped: "Mary Ann Smith Jr.",
        last: "smith"
      },
      {
        input: "Carlos M. Ruiz, II, MD, MPH",
        stripped: "Carlos M. Ruiz, II",
        last: "ruiz"
      },
      {
        input: "A. B. Chen, MEng, P.Eng",
        stripped: "A. B. Chen",
        last: "chen"
      },
      {
        input: "F Özel",
        stripped: "F Özel",
        last: "ozel"
      }
    ];
    const failures = [];
    cases.forEach((t) => {
      const stripped = stripNameCredentials(t.input);
      const last = extractLastName(t.input);
      if (stripped !== t.stripped) {
        failures.push(`stripNameCredentials("${t.input}") => "${stripped}" (expected "${t.stripped}")`);
      }
      if (t.last && last !== t.last) {
        failures.push(`extractLastName("${t.input}") => "${last}" (expected "${t.last}")`);
      }
    });
    if (failures.length) {
      console.warn("[ScholarUtilityBelt] Author name tests failed:", failures);
    } else {
      console.log("[ScholarUtilityBelt] Author name tests passed.");
    }
  }
  // Optional dev harness: run in console with `window.__SU_RUN_NAME_TESTS = true; location.reload();`
  if (window.__SU_RUN_NAME_TESTS === true) {
    try {
      runAuthorNameTests();
    } catch (err) {
      console.warn("[ScholarUtilityBelt] Author name tests crashed:", err);
    }
  }
  function normalizeAuthorName(name) {
    // Normalize author name for comparison (handle variations like "B Ampel" vs "BM Ampel" vs "Benjamin M. Ampel")
    // Also handle cases like "CH Yang" vs "Chi-Heng Yang"
    // Strip "*" markers used by Google Scholar to mark corresponding authors
    const cleaned = stripNameCredentials(name);
    const noSuffix = stripTrailingSuffixTokens(cleaned);
    return stripDiacritics(noSuffix.replace(/\*+$/, "")).toLowerCase().trim();
  }
  function paperHasCoauthor(paper, normalizedCoauthor) {
    if (!normalizedCoauthor) return true;
    const authorsRaw = String(paper?.authorsVenue || "");
    const authorsPart = authorsRaw.split(" - ")[0] || authorsRaw;
    const authors = parseAuthors(authorsPart);
    return authors.some((a) => normalizeAuthorName(a) === normalizedCoauthor);
  }
  function extractLastName(name) {
    // Extract last name (last word) from a name
    // Strip "*" markers that might be attached to the last name
    const cleaned = stripTrailingSuffixTokens(stripNameCredentials(name)).replace(/\*+$/, "").trim();
    const parts = cleaned.split(/\s+/).filter(Boolean);
    return parts.length > 0 ? stripDiacritics(parts[parts.length - 1]).toLowerCase() : "";
  }
  function extractInitials(name) {
    // Extract initials from a name (e.g., "CH Yang" -> "ch", "Chi-Heng Yang" -> "ch")
    const cleaned = stripTrailingSuffixTokens(stripNameCredentials(name)).trim();
    const parts = cleaned.split(/\s+/);
    if (parts.length === 0) return "";
    // Get all parts except the last (which is usually the last name)
    const nameParts = parts.slice(0, -1);
    return nameParts.map(p => p[0]?.toLowerCase() || "").join("");
  }
  function isAuthorVariation(name, authorVariations) {
    if (!authorVariations || authorVariations.length === 0) return false;
    const normalized = normalizeAuthorName(name);
    const nameLastName = extractLastName(name);
    const nameInitials = extractInitials(name);
    // Check exact match first
    if (authorVariations.some(v => normalizeAuthorName(v) === normalized)) {
      return true;
    }
    // Check if last names match and initials match
    for (const variation of authorVariations) {
      const varLastName = extractLastName(variation);
      const varInitials = extractInitials(variation);
      // If last names match
      if (nameLastName && varLastName && nameLastName === varLastName) {
        // Check if initials match (e.g., "CH Yang" matches "Chi-Heng Yang" if both have "CH" initials)
        if (nameInitials && varInitials && nameInitials === varInitials) {
          return true;
        }
        // Also check if one is just initials and the other starts with those initials
        // e.g., "CH Yang" matches "Chi-Heng Yang" (CH initials match Chi-Heng)
        if (nameInitials && varInitials) {
          // Check if initials match or if one set of initials is a prefix of the other
          if (nameInitials === varInitials || 
              (nameInitials.length <= varInitials.length && varInitials.startsWith(nameInitials)) ||
              (varInitials.length <= nameInitials.length && nameInitials.startsWith(varInitials))) {
            return true;
          }
        }
        // Check if the variation starts with the initials (e.g., "CH" matches "Chi-Heng")
        const varFirstPart = variation.split(/\s+/)[0]?.toLowerCase() || "";
        if (nameInitials && varFirstPart.startsWith(nameInitials)) {
          return true;
        }
        const nameFirstPart = name.split(/\s+/)[0]?.toLowerCase() || "";
        if (varInitials && nameFirstPart.startsWith(varInitials)) {
          return true;
        }
      }
    }
    return false;
  }
  function computeAuthorStats(results, state, authorPositionFilter) {
    const positionFilter = authorPositionFilter || "all";
    if (positionFilter !== "all") {
      results = results.filter((r) => {
        try {
          const paper = getCachedAuthorPaper(r);
          return paper && paperMatchesPositionFilter(paper, positionFilter, state.authorVariations);
        } catch {
          return false;
        }
      });
    }
    const stats = {
      totalPublications: 0,
      totalCitations: 0,
      avgCitations: 0,
      mostCited: 0,
      firstAuthorCitations: 0,
      soloCitations: 0,
      years: [],
      venues: new Map(), // venueKey -> { count, display }
      qualityCounts: { q1: 0, q2: 0, q3: 0, q4: 0, a: 0, vhb: 0, utd24: 0, ft50: 0, abs4star: 0, core: { "A*": 0, "A": 0, "B": 0, "C": 0 }, era: 0 },
      recentActivity: { last1Year: 0, last3Years: 0, last5Years: 0 },
      coAuthors: new Map(), // co-author name -> count of collaborations
      soloAuthored: 0,
      coAuthored: 0,
      uniqueCoAuthors: 0,
      firstAuthor: 0,
      lastAuthor: 0,
      middleAuthor: 0,
      authorshipDrift: null,
      topTitleTokens: [],
      __citations: [], // for h-index / m-index / g-index / Gini
      __authorCounts: [], // authors per paper for avg team size
      __yearCitations: [], // { year, citations } for citation half-life
      __lSum: 0, // for L-index: sum of c_i / (a_i * y_i)
      __eigenfactorSum: 0, // Eigenfactor-style: sum of citations * venue weight (1 + log(1+h5))
      __mssiImpact: 0 // MSSI: authorship-weighted citation sum (w = position weight / N_authors)
    };
    const currentYear = new Date().getFullYear();
    const papers = [];
    const authorVariations = state.authorVariations || [];
    const wantsCoauthorInsights = state?.authorFeatureToggles?.coauthors !== false;
    const topicTokenCounts = new Map();
    for (const result of results) {
      // Extract paper info
      const paper = getCachedAuthorPaper(result);
      if (!paper) continue;
      addTitleTokens(topicTokenCounts, paper.title);
      stats.totalPublications++;
      // Extract citation count
      const citations = getCachedAuthorCitationCount(result);
      stats.totalCitations += citations;
      if (citations > stats.mostCited) {
        stats.mostCited = citations;
      }
      // Parse authors
      const authors = parseAuthors(paper.authorsVenue.split(" - ")[0] || paper.authorsVenue);
      const coAuthorSet = new Set();
      const coAuthors = [];
      const authorIndex = authors.findIndex((a) => isAuthorVariation(a, authorVariations));
      const authorIndexValid = authorIndex >= 0 ? authorIndex : null;
      const positionDenom = Math.max(1, authors.length - 1);
      const authorRole = getAuthorRole(paper, authorVariations);
      for (let i = 0; i < authors.length; i++) {
        const a = authors[i];
        if (isAuthorVariation(a, authorVariations)) continue;
        const normalized = normalizeAuthorName(a);
        if (!normalized || coAuthorSet.has(normalized)) continue;
        coAuthorSet.add(normalized);
        coAuthors.push({ name: a, normalized, index: i });
      }
      // Check if author is first author (position 0) OR has "*" marker (corresponding author)
      const isFirstAuthor = authors.length > 0 && (
        isAuthorVariation(authors[0], authorVariations) ||
        authors.some(a => a.includes("*") && isAuthorVariation(a, authorVariations))
      );
      const isLastAuthor = authors.length > 1 && isAuthorVariation(authors[authors.length - 1], authorVariations);
      if (isFirstAuthor) {
        stats.firstAuthor++;
        stats.firstAuthorCitations += citations;
      }
      if (isLastAuthor) {
        stats.lastAuthor++;
      }
      // Track co-authors
      const isSolo = coAuthors.length === 0;
      // Exclusive buckets for the collaboration-shape bar (the counts above overlap: first includes sole-authored).
      if (!stats.__shape) stats.__shape = { solo: 0, first: 0, last: 0, middle: 0 };
      if (isSolo) stats.__shape.solo++;
      else if (isFirstAuthor) stats.__shape.first++;
      else if (isLastAuthor) stats.__shape.last++;
      else stats.__shape.middle++;
      if (isSolo) {
        // Solo authored (only the profile author)
        stats.soloAuthored++;
        stats.soloCitations += citations;
      } else {
        stats.coAuthored++;
        const citeVal = Number.isFinite(citations) ? citations : (parseInt(citations, 10) || 0);
        const paperYear = Number.isFinite(paper.year) ? paper.year : null;
        coAuthors.forEach(({ name, normalized, index }) => {
          const existing = stats.coAuthors.get(normalized);
          const hasPos = authorIndexValid != null && Number.isFinite(index);
          const positionDelta = hasPos ? (index - authorIndexValid) / positionDenom : null;
          const coRole = index === 0 ? "first" : (index === authors.length - 1 ? "last" : "middle");
          if (existing) {
            existing.count++;
            existing.citations = (existing.citations || 0) + citeVal;
            if (paperYear != null) {
              if (existing.lastYear == null || paperYear > existing.lastYear) existing.lastYear = paperYear;
              if (existing.firstYear == null || paperYear < existing.firstYear) existing.firstYear = paperYear;
            }
            if (!Array.isArray(existing.citeList)) existing.citeList = [];
            existing.citeList.push(citeVal);
            if (!existing.roleCounts) existing.roleCounts = { solo: 0, first: 0, middle: 0, last: 0 };
            if (existing.roleCounts[coRole] != null) existing.roleCounts[coRole] += 1;
            if (positionDelta != null) {
              existing.positionDeltaSum = (existing.positionDeltaSum || 0) + positionDelta;
              existing.positionDeltaCount = (existing.positionDeltaCount || 0) + 1;
            }
            // Keep the longest/most complete version of the name
            const currentWords = (existing.name || "").split(/\s+/).length;
            const newWords = name.split(/\s+/).length;
            if (newWords > currentWords || (newWords === currentWords && name.length > (existing.name || "").length)) {
              existing.name = name;
            }
            if (!existing.variations) existing.variations = [existing.name];
            if (!existing.variations.includes(name)) {
              existing.variations.push(name);
            }
          } else {
            stats.coAuthors.set(normalized, {
              key: normalized,
              name: name,
              count: 1,
              variations: [name],
              citations: citeVal,
              citeList: [citeVal],
              roleCounts: { solo: 0, first: coRole === "first" ? 1 : 0, middle: coRole === "middle" ? 1 : 0, last: coRole === "last" ? 1 : 0 },
              positionDeltaSum: positionDelta != null ? positionDelta : 0,
              positionDeltaCount: positionDelta != null ? 1 : 0,
              firstYear: paperYear,
              lastYear: paperYear
            });
          }
        });
      }
      if (wantsCoauthorInsights && coAuthors.length > 0) {
        if (!stats.__coauthorPaperSets) stats.__coauthorPaperSets = [];
        stats.__coauthorPaperSets.push(coAuthors.map((c) => c.normalized));
      }
      // Track years
      if (paper.year) {
        stats.years.push(paper.year);
        // Recent activity
        const yearsAgo = currentYear - paper.year;
        if (yearsAgo <= 1) stats.recentActivity.last1Year++;
        if (yearsAgo <= 3) stats.recentActivity.last3Years++;
        if (yearsAgo <= 5) stats.recentActivity.last5Years++;
      }
      // Track role by year for authorship drift
      if (paper.year) {
        const role = isSolo ? "solo" : (isFirstAuthor ? "first" : (isLastAuthor ? "last" : "middle"));
        if (!stats.__roleByYear) stats.__roleByYear = [];
        stats.__roleByYear.push({ year: paper.year, role });
      }
      // Lists this paper's venue is on, as keys the profile report understands (see QUALITY_ROWS in tenure-packet.js).
      const paperLists = [];
      // Track venues
      if (paper.venue) {
        const venueDisplay = normalizeProceedingsVenue(paper.venue);
        const venueKey = normalizeVenueKey(venueDisplay);
        // An unusable venue key only skips venue counting. (It used to `continue` the whole loop, which dropped the
        // paper from the publication list, the h-index citations and the quality counts.)
        const existingVenue = venueKey ? stats.venues.get(venueKey) : null;
        if (!venueKey) {
          // nothing to count
        } else if (existingVenue) {
          existingVenue.count += 1;
          const nextDisplay = pickVenueDisplay(existingVenue.display, venueDisplay);
          if (nextDisplay !== existingVenue.display) existingVenue.display = nextDisplay;
        } else {
          stats.venues.set(venueKey, { count: 1, display: venueDisplay });
        }
        // Get badges for this venue
        const badges = qualityBadgesForVenue(paper.venue, state.qIndex);
        for (const badge of badges) {
          const k = reportListKey(badge);
          if (k && !paperLists.includes(k)) paperLists.push(k);
        }
        // Count quality badges
        for (const badge of badges) {
          if (badge.kind === "quartile") {
            const q = badge.text.toUpperCase();
            if (q === "Q1") stats.qualityCounts.q1++;
            else if (q === "Q2") stats.qualityCounts.q2++;
            else if (q === "Q3") stats.qualityCounts.q3++;
            else if (q === "Q4") stats.qualityCounts.q4++;
          } else if (badge.kind === "abdc") {
            const rank = badge.text.replace(/^ABDC\s+/i, "").trim().toUpperCase();
            if (rank === "A*" || rank === "A") {
              stats.qualityCounts.a++;
            }
          } else if (badge.kind === "vhb") {
            stats.qualityCounts.vhb++;
          } else if (badge.kind === "utd24") {
            stats.qualityCounts.utd24++;
          } else if (badge.kind === "ft50") {
            stats.qualityCounts.ft50++;
          } else if (badge.kind === "abs" && badge.text === "ABS 4*") {
            stats.qualityCounts.abs4star++;
          } else if (badge.kind === "core" && badge.metadata?.rank) {
            const r = String(badge.metadata.rank).toUpperCase().replace(/\s/g, "");
            if (stats.qualityCounts.core[r] !== undefined) stats.qualityCounts.core[r]++;
          } else if (badge.kind === "era") {
            stats.qualityCounts.era++;
          }
        }
      }
      papers.push({
        title: paper.title || "",
        year: paper.year != null ? Number(paper.year) : null,
        citations: Number.isFinite(citations) ? citations : (parseInt(citations, 10) || 0),
        authorsCount: Math.max(1, authors.length || 1),
        authorsText: (authors || []).join(", "),
        venue: paper.venue ? normalizeProceedingsVenue(paper.venue) : "",
        lists: paperLists,
        // Author position as the profile counts it: first includes sole-authored and "*"-marked papers.
        role: { first: !!isFirstAuthor, last: !!isLastAuthor, solo: !!isSolo },
        doi: paper.doi || "",
        url: paper.url || "",
        clusterId: paper.clusterId || ""
      });
      stats.__citations.push(citations);
      stats.__authorCounts.push(Math.max(1, authors.length));
      if (paper.year != null && citations != null && citations >= 0) {
        stats.__yearCitations.push({ year: paper.year, citations });
      }
      if (citations > stats.mostCited) {
        stats.mostCited = citations;
        stats.mostCitedPaper = {
          title: paper.title || "",
          citations,
          year: paper.year || null,
          url: paper.url || ""
        };
      }
      // L-index: L = ln(Σ c_i/(a_i*y_i)) + 1; a_i = authors, y_i = years since publication
      const a_i = Math.max(1, authors.length);
      const y_i = paper.year != null ? Math.max(1, currentYear - paper.year) : 1;
      stats.__lSum += (citations || 0) / (a_i * y_i);
      // Eigenfactor-style (West et al.): additive venue-weighted citation sum. Weight = 1 + log(1+h5).
      const badges = paper.venue ? qualityBadgesForVenue(paper.venue, state.qIndex) : [];
      const h5Badge = badges.find((b) => b.kind === "h5");
      const h5 = h5Badge?.metadata?.h5 ?? 0;
      const venueWeight = 1 + Math.log(1 + (h5 || 0));
      stats.__eigenfactorSum += (citations || 0) * venueWeight;
      // MSSI impact component: I = Σ w_{p,i} * C_p. w = position weight / N_authors (first=0.4, last=0.35, middle=0.25, solo=1)
      const N = Math.max(1, authors.length);
      const posWeight = isSolo ? 1 : (isFirstAuthor ? 0.4 : (isLastAuthor ? 0.35 : 0.25));
      stats.__mssiImpact += (citations || 0) * (posWeight / N);
    }
    if (topicTokenCounts.size) {
      const tokens = Array.from(topicTokenCounts.entries())
        .map(([token, meta]) => ({ token, display: meta.display || token, count: meta.count }))
        .sort((a, b) => (b.count - a.count) || a.token.localeCompare(b.token));
      stats.topTitleTokens = tokens.slice(0, 10);
    } else {
      stats.topTitleTokens = [];
    }
    // Middle-author count: not solo, not first, not last, counted per paper. (Derived as total - solo - first - last
    // it subtracted sole-authored papers twice, since first author already includes them.)
    stats.middleAuthor = stats.__shape ? stats.__shape.middle : 0;
    // Authorship drift: compare early vs late role distribution
    if (stats.__roleByYear && stats.__roleByYear.length >= 6) {
      try {
        const rows = stats.__roleByYear
          .map((r) => ({ year: parseYear(String(r.year)), role: r.role }))
          .filter((r) => Number.isFinite(r.year))
          .sort((a, b) => a.year - b.year);
        if (rows.length >= 6) {
          const midIdx = Math.floor(rows.length / 2);
          const early = rows.slice(0, midIdx);
          const late = rows.slice(midIdx);
          const pct = (arr, role) => {
            if (!arr.length) return 0;
            return arr.filter((r) => r.role === role).length / arr.length;
          };
          const eFirst = pct(early, "first");
          const eMiddle = pct(early, "middle");
          const eLast = pct(early, "last");
          const eSolo = pct(early, "solo");
          const lFirst = pct(late, "first");
          const lMiddle = pct(late, "middle");
          const lLast = pct(late, "last");
          const lSolo = pct(late, "solo");
          const eCollab = eMiddle + eLast;
          const lCollab = lMiddle + lLast;
          const pickDominant = (first, middle, last, solo, collab) => {
            const entries = [
              ["first", first],
              ["middle", middle],
              ["last", last],
              ["solo", solo],
              ["collaborator", collab]
            ].sort((a, b) => b[1] - a[1]);
            return { role: entries[0][0], pct: entries[0][1], next: entries[1][1] };
          };
          const earlyDom = pickDominant(eFirst, eMiddle, eLast, eSolo, eCollab);
          const lateDom = pickDominant(lFirst, lMiddle, lLast, lSolo, lCollab);
          const th = 0.08; // 8% shift to count as drift
          let label = "stable";
          if (earlyDom.role !== lateDom.role) {
            label = `${earlyDom.role} → ${lateDom.role}`;
          } else {
            // Same dominant but check meaningful trend by share shifts (≥8%)
            if (eFirst - lFirst >= th && lLast - eLast >= th) label = "first → last";
            else if (eFirst - lFirst >= th && lCollab - eCollab >= th) label = "first → collaborator";
            else if (eLast - lLast >= th && lFirst - eFirst >= th) label = "last → first";
            else if (eLast - lLast >= th && lCollab - eCollab >= th) label = "last → collaborator";
            else if (eCollab - lCollab >= th && lFirst - eFirst >= th) label = "collaborator → first";
            else if (eCollab - lCollab >= th && lLast - eLast >= th) label = "collaborator → last";
          }
          stats.authorshipDrift = {
            label,
            detail: `Early: ${Math.round(eFirst * 100)}% first, ${Math.round(eMiddle * 100)}% middle, ${Math.round(eLast * 100)}% last, ${Math.round(eSolo * 100)}% solo; Late: ${Math.round(lFirst * 100)}% first, ${Math.round(lMiddle * 100)}% middle, ${Math.round(lLast * 100)}% last, ${Math.round(lSolo * 100)}% solo`
          };
        }
      } catch {
        // Ignore drift errors
      }
      delete stats.__roleByYear;
    }
    // Calculate averages
    if (stats.totalPublications > 0) {
      stats.avgCitations = Math.round((stats.totalCitations / stats.totalPublications) * 10) / 10;
    }
    // FLP Index: N × (F%)^2, N = total publications, F% = first-author proportion
    if (stats.totalPublications > 0) {
      const fRatio = (stats.firstAuthor || 0) / stats.totalPublications;
      stats.flpIndex = Math.round((stats.totalPublications * fRatio * fRatio) * 100) / 100;
      stats.firstAuthorPct = Math.round(fRatio * 1000) / 1000;
    } else {
      stats.flpIndex = null;
      stats.firstAuthorPct = null;
    }
    // Get top venues (top 3)
    const topVenues = Array.from(stats.venues.entries())
      .sort((a, b) => (b[1]?.count || 0) - (a[1]?.count || 0))
      .slice(0, 3)
      .map(([venue, meta]) => ({ venue: meta?.display || venue, count: meta?.count || 0, key: venue }));
    stats.topVenues = topVenues;
    stats.venueDiversity = stats.venues.size;
    // Build full co-author stats list (sorted later in render)
    const coAuthorStats = Array.from(stats.coAuthors.values()).map(coAuthor => {
      let bestName = coAuthor.name;
      if (coAuthor.variations && coAuthor.variations.length > 1) {
        const sortedVariations = coAuthor.variations.sort((a, b) => {
          const aWords = a.split(/\s+/).length;
          const bWords = b.split(/\s+/).length;
          if (aWords !== bWords) return bWords - aWords;
          return b.length - a.length;
        });
        bestName = sortedVariations[0];
        const lastName = bestName.split(/\s+/).pop();
        const fullNameMatch = coAuthor.variations.find(v => {
          const parts = v.split(/\s+/);
          return parts.length >= 2 &&
                 parts[parts.length - 1] === lastName &&
                 parts[0].length > 1 &&
                 !parts[0].match(/^[A-Z]\.?$/);
        });
        if (fullNameMatch) {
          bestName = fullNameMatch;
        }
      }
      const citeList = Array.isArray(coAuthor.citeList) ? coAuthor.citeList : [];
      const hIndex = computeHIndexFromCitations(citeList);
      const rc = coAuthor.roleCounts || { solo: 0, first: 0, middle: 0, last: 0 };
      const totalRole = Math.max(1, (rc.solo || 0) + (rc.first || 0) + (rc.middle || 0) + (rc.last || 0));
      const roleShare = {
        solo: (rc.solo || 0) / totalRole,
        first: (rc.first || 0) / totalRole,
        middle: (rc.middle || 0) / totalRole,
        last: (rc.last || 0) / totalRole
      };
      return {
        key: coAuthor.key || normalizeAuthorName(coAuthor.name || ""),
        name: bestName,
        count: coAuthor.count,
        citations: coAuthor.citations || 0,
        hIndex,
        positionDeltaSum: coAuthor.positionDeltaSum ?? 0,
        positionDeltaCount: coAuthor.positionDeltaCount ?? 0,
        roleShare,
        roleCounts: rc,
        firstYear: coAuthor.firstYear ?? null,
        lastYear: coAuthor.lastYear ?? null
      };
    });
    stats.coAuthorStats = coAuthorStats;
    stats.uniqueCoAuthors = stats.coAuthors.size;
    // Get year range
    if (stats.years.length > 0) {
      stats.years.sort((a, b) => a - b);
      stats.firstYear = stats.years[0];
      stats.lastYear = stats.years[stats.years.length - 1];
      stats.yearSpan = stats.lastYear - stats.firstYear + 1;
    }
    // Yearly publication series for mini trend visual
    if (stats.years.length > 0) {
      const yearCounts = new Map();
      for (const y of stats.years) {
        yearCounts.set(y, (yearCounts.get(y) || 0) + 1);
      }
      const yearsSorted = Array.from(yearCounts.keys()).sort((a, b) => a - b);
      const lastYears = yearsSorted.slice(-10);
      stats.yearSeries = lastYears.map((y) => ({ year: y, count: yearCounts.get(y) || 0 }));
    } else {
      stats.yearSeries = [];
    }
    // h-index: largest h such that h papers have >= h citations each
    const sortedCitations = (stats.__citations || []).slice().sort((a, b) => b - a);
    let hIndex = 0;
    for (let i = 0; i < sortedCitations.length; i++) {
      if (sortedCitations[i] >= i + 1) hIndex = i + 1;
      else break;
    }
    stats.hIndex = hIndex;
    // Citation distribution bands
    const citationBands = [
      { label: "0–9", min: 0, max: 9, count: 0 },
      { label: "10–49", min: 10, max: 49, count: 0 },
      { label: "50–99", min: 50, max: 99, count: 0 },
      { label: "100–499", min: 100, max: 499, count: 0 },
      { label: "500+", min: 500, max: Infinity, count: 0 }
    ];
    for (const c of sortedCitations) {
      const val = Number(c) || 0;
      const band = citationBands.find((b) => val >= b.min && val <= b.max);
      if (band) band.count += 1;
    }
    stats.citationBands = citationBands;
    // Top cited year (sum of citations by publication year)
    const ycLocal = stats.__yearCitations || [];
    if (ycLocal.length > 0) {
      const yearTotals = new Map();
      for (const row of ycLocal) {
        if (!Number.isFinite(row.year)) continue;
        const prev = yearTotals.get(row.year) || 0;
        yearTotals.set(row.year, prev + (Number(row.citations) || 0));
      }
      let topYear = null;
      let topYearCites = -1;
      for (const [year, total] of yearTotals.entries()) {
        if (total > topYearCites || (total === topYearCites && year > topYear)) {
          topYear = year;
          topYearCites = total;
        }
      }
      stats.topCitedYear = topYear != null ? { year: topYear, citations: topYearCites } : null;
    } else {
      stats.topCitedYear = null;
    }
    // Venue diversity (Shannon entropy, normalized 0–1)
    const venueCounts = Array.from(stats.venues.values()).map((v) => Number(v.count) || 0);
    const venueTotal = venueCounts.reduce((a, b) => a + b, 0);
    if (venueTotal > 0 && venueCounts.length > 1) {
      let entropy = 0;
      for (const count of venueCounts) {
        const p = count / venueTotal;
        if (p > 0) entropy -= p * Math.log(p);
      }
      const maxEntropy = Math.log(venueCounts.length);
      stats.venueEntropy = maxEntropy > 0 ? Math.round((entropy / maxEntropy) * 100) / 100 : null;
    } else {
      stats.venueEntropy = venueCounts.length === 1 ? 0 : null;
    }
    // g-index: largest g such that top g papers have ≥ g² citations (cumulative sum)
    let gIndex = 0;
    let cumSum = 0;
    for (let g = 1; g <= sortedCitations.length; g++) {
      cumSum += sortedCitations[g - 1];
      if (cumSum >= g * g) gIndex = g;
    }
    stats.gIndex = gIndex > 0 ? gIndex : null;
    const yearsSinceFirst = stats.firstYear != null ? Math.max(1, currentYear - stats.firstYear) : 1;
    stats.yearsSinceFirst = yearsSinceFirst;
    stats.careerAge = stats.firstYear != null ? currentYear - stats.firstYear : null;
    stats.mIndex = yearsSinceFirst >= 1 ? Math.round((hIndex / yearsSinceFirst) * 100) / 100 : null;
    // Average team size: mean authors per paper
    const authorCounts = stats.__authorCounts || [];
    stats.avgTeamSize = authorCounts.length > 0
      ? Math.round((authorCounts.reduce((a, b) => a + b, 0) / authorCounts.length) * 10) / 10
      : null;
    delete stats.__authorCounts;
    // Gini coefficient over citation counts (0 = equal, 1 = maximally unequal)
    const n = sortedCitations.length;
    const totalCite = sortedCitations.reduce((a, b) => a + b, 0);
    if (n >= 1 && totalCite > 0) {
      const asc = sortedCitations.slice().sort((a, b) => a - b);
      let B = 0;
      for (let i = 0; i < n; i++) B += (i + 1) * asc[i];
      stats.citationGini = Math.round(((2 * B) / (n * totalCite) - (n + 1) / n) * 100) / 100;
      stats.citationGini = Math.max(0, Math.min(1, stats.citationGini));
    } else {
      stats.citationGini = null;
    }
    // e-index: excess citations beyond h-core. e = √(Σ_{i=1..h} (c_i - h))
    if (hIndex >= 1 && sortedCitations.length >= hIndex) {
      let excessSum = 0;
      for (let i = 0; i < hIndex; i++) excessSum += Math.max(0, sortedCitations[i] - hIndex);
      stats.eIndex = excessSum > 0 ? Math.round(Math.sqrt(excessSum) * 100) / 100 : null;
    } else {
      stats.eIndex = null;
    }
    // h-core share: citations in top h papers / total citations
    if (hIndex >= 1 && totalCite > 0 && sortedCitations.length >= hIndex) {
      let hCoreCite = 0;
      for (let i = 0; i < hIndex; i++) hCoreCite += sortedCitations[i];
      stats.hCoreShare = Math.round((hCoreCite / totalCite) * 1000) / 1000;
    } else {
      stats.hCoreShare = null;
    }
    // Median citations per paper
    if (n >= 1) {
      const sorted = sortedCitations.slice().sort((a, b) => a - b);
      const mid = Math.floor(n / 2);
      stats.medianCitations = n % 2 === 1 ? sorted[mid] : Math.round((sorted[mid - 1] + sorted[mid]) / 2);
    } else {
      stats.medianCitations = null;
    }
    // Mean citations per paper (avgCitations is set later; set here for dropdown)
    stats.meanCitations = n >= 1 && totalCite >= 0 ? Math.round((totalCite / n) * 10) / 10 : null;
    // Consistency index: coefficient of variation σ/μ
    if (n >= 2 && totalCite > 0) {
      const mean = totalCite / n;
      let variance = 0;
      for (let i = 0; i < n; i++) variance += (sortedCitations[i] - mean) ** 2;
      variance /= n;
      const sigma = Math.sqrt(variance);
      stats.consistencyIndex = mean > 0 ? Math.round((sigma / mean) * 100) / 100 : null;
    } else {
      stats.consistencyIndex = null;
    }
    // Citation half-life: median publication year weighted by citations (year at 50% of cumulative citations)
    const yc = stats.__yearCitations || [];
    if (yc.length > 0) {
      const totalC = yc.reduce((s, p) => s + p.citations, 0);
      const byYear = yc.slice().sort((a, b) => a.year - b.year);
      let cum = 0;
      let halfLifeYear = byYear[byYear.length - 1]?.year ?? null;
      for (const p of byYear) {
        cum += p.citations;
        if (cum >= totalC / 2) {
          halfLifeYear = p.year;
          break;
        }
      }
      stats.citationHalfLifeYear = halfLifeYear;
    } else {
      stats.citationHalfLifeYear = null;
    }
    delete stats.__yearCitations;
    // Time to impact: median estimated years to reach 10 citations (linear assumption)
    if (yc.length > 0) {
      const estYears = [];
      for (const row of yc) {
        if (!Number.isFinite(row.year)) continue;
        const cite = Number(row.citations) || 0;
        if (cite >= 10) {
          const yearsSince = Math.max(1, currentYear - row.year + 1);
          const est = Math.max(0.5, (yearsSince * 10) / cite);
          estYears.push(est);
        }
      }
      if (estYears.length > 0) {
        estYears.sort((a, b) => a - b);
        const mid = Math.floor(estYears.length / 2);
        const median = estYears.length % 2 === 1 ? estYears[mid] : (estYears[mid - 1] + estYears[mid]) / 2;
        stats.timeToTenMedian = Math.round(median * 10) / 10;
      } else {
        stats.timeToTenMedian = null;
      }
    } else {
      stats.timeToTenMedian = null;
    }
    delete stats.__citations;
    // L-index: L = ln(Σ c_i/(a_i*y_i)) + 1 (independent of number of publications; typically 0–9.9)
    const lSum = stats.__lSum;
    delete stats.__lSum;
    if (lSum != null && lSum > 0) {
      const raw = Math.log(lSum) + 1;
      stats.lIndex = Math.max(0, Math.round(raw * 100) / 100); // clamp to 0 (typically 0–9.9)
    } else {
      stats.lIndex = null;
    }
    // Eigenfactor-style score (West et al.): additive venue-weighted citation sum
    const efSum = stats.__eigenfactorSum;
    delete stats.__eigenfactorSum;
    stats.eigenfactorStyle = efSum != null && efSum > 0 ? Math.round(efSum * 100) / 100 : null;
    // MSSI: composite = α·log(1+I/50) + β·log(1+V/5) + γ·log(1+L/10), scaled by 10. I = authorship-weighted citation sum, V = career velocity, L = longevity (years).
    const mssiI = stats.__mssiImpact || 0;
    delete stats.__mssiImpact;
    const mssiV = yearsSinceFirst >= 1 ? stats.totalCitations / yearsSinceFirst : 0;
    const mssiL = yearsSinceFirst || 1;
    const mssiRaw = Math.log(1 + mssiI / 50) + Math.log(1 + mssiV / 5) + Math.log(1 + mssiL / 10);
    stats.mssi = mssiRaw > 0 ? Math.round(mssiRaw * 10 * 100) / 100 : null;
    stats.papers = papers;
    stats.pIndex = null; // computed asynchronously via computePIndex()
    stats.owpiIndex = null; // authorship-weighted p-index (Abbas 2011)
    stats.fwci = null; // field-weighted citation impact
    stats.pIndexStatus = "idle";

    // h5-index: h-index over publications from the last 5 years only
    {
      const cutoff = currentYear - 5;
      const recentCites = papers
        .filter((p) => Number(p.year) >= cutoff)
        .map((p) => Number(p.citations) || 0)
        .sort((a, b) => b - a);
      let h5 = 0;
      for (let i = 0; i < recentCites.length; i++) {
        if (recentCites[i] >= i + 1) h5 = i + 1; else break;
      }
      stats.h5Index = h5 > 0 ? h5 : null;
    }

    // Publication acceleration: pubs/yr in recent third vs earlier two-thirds of career
    {
      const yrs = papers.map((p) => Number(p.year)).filter((y) => Number.isFinite(y)).sort((a, b) => a - b);
      if (yrs.length >= 6 && yrs[yrs.length - 1] > yrs[0]) {
        const span = yrs[yrs.length - 1] - yrs[0] + 1;
        const splitYear = yrs[yrs.length - 1] - Math.max(2, Math.floor(span / 3)) + 1;
        const recentN = yrs.filter((y) => y >= splitYear).length;
        const earlierN = yrs.length - recentN;
        const recentSpan = yrs[yrs.length - 1] - splitYear + 1;
        const earlierSpan = Math.max(1, splitYear - yrs[0]);
        stats.pubAccel = {
          recent: Math.round((recentN / recentSpan) * 10) / 10,
          earlier: Math.round((earlierN / earlierSpan) * 10) / 10
        };
      } else {
        stats.pubAccel = null;
      }
    }

    // Topic drift: dominant title tokens in early vs recent career halves
    {
      const dated = papers.filter((p) => Number.isFinite(Number(p.year)) && p.title);
      if (dated.length >= 8) {
        dated.sort((a, b) => Number(a.year) - Number(b.year));
        const half = Math.floor(dated.length / 2);
        const tokenize = (list) => {
          const m = new Map();
          for (const p of list) addTitleTokens(m, p.title);
          return Array.from(m.entries())
            .map(([t, meta]) => ({ token: t, display: meta.display || t, count: meta.count }))
            .sort((a, b) => b.count - a.count);
        };
        const early = tokenize(dated.slice(0, half));
        const recent = tokenize(dated.slice(half));
        const earlySet = new Set(early.slice(0, 8).map((t) => t.token));
        const recentSet = new Set(recent.slice(0, 8).map((t) => t.token));
        stats.topicDrift = {
          early: early.filter((t) => !recentSet.has(t.token)).slice(0, 3).map((t) => t.display),
          recent: recent.filter((t) => !earlySet.has(t.token)).slice(0, 3).map((t) => t.display)
        };
      } else {
        stats.topicDrift = null;
      }
    }
    return stats;
  }
  /**
   * p-index (Pham, Wu & Wang, 2024, Journal of Consumer Research).
   * Average citation percentile rank of a researcher's articles relative
   * to other articles published the same year by the same journal.
   * PRj = (articles in journal+year with fewer citations) / (total articles).
   * PI = mean(PRj) across all articles.
   *
   * Computed asynchronously via OpenAlex API. Updates stats in-place and
   * re-renders the author panel when done.
   */
  /**
   * Abbas (2011) authorship weight: first author gets most credit.
   * w = 2(k - j + 1) / (k(k+1)), where k = total authors, j = position (1-indexed).
   */
  function abbasWeight(position, totalAuthors) {
    const k = totalAuthors;
    const j = position;
    if (k <= 0 || k === 1) return 1;
    return (2 * (k - j + 1)) / (k * (k + 1));
  }
  /**
   * Compute p-index (PI), authorship-weighted p-index (OWPI), and FWCI.
   * Uses OpenAlex group_by=cited_by_count for efficient venue-year distributions.
   *
   * p-index: Pham, Wu & Wang (2024, JCR) — avg citation percentile rank.
   * OWPI: Abbas (2011) weighting by author position.
   * FWCI: Field-Weighted Citation Impact — mean of OpenAlex's per-work fwci (1.0 = world avg).
   */
  // The profile's works on OpenAlex that can be judged for the top 10%, as { title key: [year, 1 | 0] }.
  // Up to 11 requests per profile every 30 days. works is null when no single OpenAlex author fits the profile;
  // the whole result is null when a request failed, and is then tried again after 10 minutes.
  async function fetchProfileTopDecile(scholarId, papers) {
    const provider = "topdecile";
    const key = `gs:${scholarId}`;
    await ensureExternalSignalCacheLoaded();
    const cached = getExternalSignalEntry(key, provider);
    if (cached) return cached.data;
    const name = cleanProfileName(getScholarAuthorName());
    if (!name) return null;
    const get = (path) => fetchExternalJson(formatOpenAlexUrl(`https://api.openalex.org/${path}`), { timeoutMs: 20000 });
    const fail = () => {
      setExternalSignalEntry(key, provider, null, { transient: true });
      return null;
    };
    const found = await get(`authors?per_page=5&select=id&search=${encodeURIComponent(name)}`);
    if (!Array.isArray(found?.results)) return fail();
    const candidates = [];
    for (const author of found.results) {
      const authorId = String(author?.id || "").split("/").pop();
      if (!/^A\d+$/.test(authorId)) continue;
      const works = [];
      for (let page = 1; page <= 2; page += 1) {
        const data = await get(`works?filter=author.id:${authorId}&sort=cited_by_count:desc&per_page=100&page=${page}&select=display_name,publication_year,type,citation_normalized_percentile,authorships`);
        if (!Array.isArray(data?.results)) return fail();
        works.push(...data.results);
        if (data.results.length < 100) break;
      }
      candidates.push({ works });
    }
    const author = pickOpenAlexAuthor(candidates, papers);
    const result = { works: author ? topDecileWorks(author.works, name) : null };
    setExternalSignalEntry(key, provider, result);
    return result;
  }
  async function loadProfileTopDecile(papers) {
    const scholarId = new URL(window.location.href).searchParams.get("user");
    if (!scholarId) return null;
    const result = await fetchProfileTopDecile(scholarId, papers).catch(() => null);
    window.suTopDecile = { scholarId, works: result?.works || null };
    return window.suTopDecile.works;
  }
  // Opt-in "Top 10% cited" labels on profile rows. Rows that are not judged stay blank.
  function renderTopDecileLabels() {
    const rows = Array.from(document.querySelectorAll(".gsc_a_tr"));
    const works = window.suState?.settings?.showTopDecileLabels ? window.suTopDecile?.works : null;
    const statuses = works
      ? topDecileForPapers(rows.map((r) => ({ title: profileRowTitle(r), year: text(r.querySelector(".gsc_a_y .gsc_a_h")) })), works)
      : [];
    rows.forEach((row, i) => {
      const existing = row.querySelector(".su-top-decile-badge");
      if (statuses[i] !== true || row.querySelector(".su-retraction-neutral")) {
        existing?.remove();
        return;
      }
      if (existing) return;
      const grid = getOrCreateAuthorBadgeGrid(row);
      if (!grid) return;
      const badge = document.createElement("span");
      badge.className = "su-top-decile-badge";
      badge.textContent = "Top 10% cited";
      badge.title = "Among the 10% most cited papers of the same subfield, type and publication year (OpenAlex). Counts citations in the publication year and the next three.";
      placeInAuthorBadgeGrid(grid, badge, "topDecile");
    });
  }
  async function computePIndex(stats) {
    if (!stats || stats.pIndexStatus === "loading" || stats.pIndexStatus === "done") return;
    const papers = Array.isArray(stats.papers) ? stats.papers : [];
    if (papers.length < 5) {
      stats.pIndex = null;
      stats.owpiIndex = null;
      stats.fwci = null;
      stats.pIndexStatus = "done";
      return;
    }
    stats.pIndexStatus = "loading";
    // First, because it is cheap: the title searches below can use up the day's free OpenAlex allowance.
    const topDecile = await loadProfileTopDecile(papers);
    renderTopDecileLabels();
    const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
    // Cache venue-year citation distributions (group_by optimization)
    const distCache = new Map();
    async function getVenueYearDist(venueId, year) {
      const key = `${venueId}|${year}`;
      if (distCache.has(key)) return distCache.get(key);
      try {
        const shortId = String(venueId).replace("https://openalex.org/", "");
        const url = formatOpenAlexUrl(
          `https://api.openalex.org/works?filter=primary_location.source.id:${shortId},publication_year:${year}&group_by=cited_by_count&per_page=200`
        );
        const data = await fetchExternalJson(url, { timeoutMs: 15000 });
        if (!data?.group_by?.length) { distCache.set(key, null); return null; }
        const freq = new Map();
        let maxCit = 0;
        for (const g of data.group_by) {
          const cit = parseInt(g.key, 10);
          if (!isNaN(cit)) { freq.set(cit, g.count); if (cit > maxCit) maxCit = cit; }
        }
        const dist = { totalPapers: data.meta?.count || 0, freq, maxCit };
        distCache.set(key, dist);
        await sleep(120);
        return dist;
      } catch {
        distCache.set(key, null);
        return null;
      }
    }
    function percentileFromDist(citations, dist) {
      if (!dist || dist.totalPapers < 5) return null;
      let below = 0, equal = 0;
      for (const [cit, count] of dist.freq) {
        if (cit < citations) below += count;
        else if (cit === citations) equal += count;
      }
      // Handle papers beyond the group_by range
      const covered = Array.from(dist.freq.values()).reduce((a, b) => a + b, 0);
      const uncovered = dist.totalPapers - covered;
      if (uncovered > 0 && citations > dist.maxCit) {
        below += covered;
        equal = Math.max(1, uncovered);
      }
      return ((below + 0.5 * equal) / dist.totalPapers) * 100;
    }
    const ranked = [];
    const fwciWorks = [];
    const oaCounts = {};
    let oaTotal = 0;
    let apiCalls = 0;
    const authorName = (window.suState?.authorVariations?.[0] || "").trim();
    for (const paper of papers) {
      if (apiCalls >= 40) break;
      const year = Number(paper.year) || null;
      if (!year || !paper.title) continue;
      let oaWork;
      try {
        oaWork = await fetchOpenAlexWorkForPaper(paper, authorName);
        apiCalls++;
      } catch { continue; }
      if (!oaWork) continue;
      // FWCI and the top-10% share, both from OpenAlex's per-work values.
      fwciWorks.push(oaWork);
      // Open Access rollup
      if (oaWork.oaStatus) {
        oaCounts[oaWork.oaStatus] = (oaCounts[oaWork.oaStatus] || 0) + 1;
        oaTotal++;
      }
      // p-index: need venue ID for journal-year distribution
      if (!oaWork.hostVenueId) continue;
      const dist = await getVenueYearDist(oaWork.hostVenueId, year);
      const oaCites = Number(oaWork.citedByCount) || Number(paper.citations) || 0;
      const prj = percentileFromDist(oaCites, dist);
      if (prj == null) continue;
      // Determine author position for OWPI
      const authors = oaWork.authors || [];
      let position = 1;
      const totalAuthors = Math.max(1, authors.length || Number(paper.authorsCount) || 1);
      if (authors.length > 1) {
        const variations = window.suState?.authorVariations || [];
        for (let i = 0; i < authors.length; i++) {
          const aName = normalizeAuthorName(authors[i]?.name || "");
          if (variations.some((v) => normalizeAuthorName(v) === aName)) {
            position = i + 1;
            break;
          }
        }
      }
      ranked.push({ prj, weight: abbasWeight(position, totalAuthors) });
    }
    // PI = mean(PRj)
    if (ranked.length >= 3) {
      const sum = ranked.reduce((a, r) => a + r.prj, 0);
      stats.pIndex = Math.round((sum / ranked.length) * 10) / 10;
      stats.pIndexArticles = ranked.length;
      // OWPI = weighted mean(PRj * w) / sum(w)
      const wSum = ranked.reduce((a, r) => a + r.prj * r.weight, 0);
      const wTotal = ranked.reduce((a, r) => a + r.weight, 0);
      stats.owpiIndex = wTotal > 0 ? Math.round((wSum / wTotal) * 10) / 10 : null;
    } else {
      stats.pIndex = null;
      stats.owpiIndex = null;
    }
    const fwciSummary = summarizeFwci(fwciWorks);
    stats.fwci = fwciSummary.fwci;
    stats.fwciMedian = fwciSummary.fwciMedian;
    stats.fwciArticles = fwciSummary.fwciArticles;
    stats.top10Share = fwciSummary.top10Share;
    stats.top10Assessed = fwciSummary.top10Assessed;
    // The author's own list covers every paper, not only the first 40, and is what the row labels use.
    const judged = topDecileForPapers(papers, topDecile).filter((s) => s !== null);
    if (judged.length >= 3) {
      stats.top10Share = Math.round((judged.filter(Boolean).length / judged.length) * 100);
      stats.top10Assessed = judged.length;
    }
    // Open Access breakdown (gold / green / hybrid / bronze / closed)
    if (oaTotal >= 3) {
      const open = (oaCounts.gold || 0) + (oaCounts.green || 0) + (oaCounts.hybrid || 0) + (oaCounts.bronze || 0) + (oaCounts.diamond || 0);
      stats.oaBreakdown = { counts: oaCounts, total: oaTotal, openPct: Math.round((open / oaTotal) * 100) };
    } else {
      stats.oaBreakdown = null;
    }
    stats.pIndexStatus = "done";
  }

  /**
   * Influential citations via Semantic Scholar: citations where the citing
   * paper substantively used the cited work (trained classifier, not name-checks).
   * Resolves the S2 author by name + title overlap, pulls their papers in one
   * call, matches against the profile's papers, and aggregates.
   */
  async function computeInfluentialCitations(stats) {
    if (!stats || stats.influentialStatus) return;
    stats.influentialStatus = "loading";
    try {
      const papers = Array.isArray(stats.papers) ? stats.papers : [];
      const authorName = (window.suState?.authorVariations?.[0] || "").trim();
      if (papers.length < 5 || !authorName) { stats.influentialStatus = "done"; return; }
      const profileTitles = new Set(papers.map((p) => normalizeTitleForMatch(p.title)).filter(Boolean));

      const searchUrl = `https://api.semanticscholar.org/graph/v1/author/search?query=${encodeURIComponent(authorName)}&fields=name,paperCount&limit=5`;
      const search = await fetchExternalJson(searchUrl, { timeoutMs: 12000 });
      const candidates = Array.isArray(search?.data) ? search.data : [];

      let best = null;
      let bestOverlap = 0;
      for (const cand of candidates) {
        if (!cand?.authorId) continue;
        const papersUrl = `https://api.semanticscholar.org/graph/v1/author/${cand.authorId}/papers?fields=title,citationCount,influentialCitationCount&limit=200`;
        const resp = await fetchExternalJson(papersUrl, { timeoutMs: 15000 });
        const s2papers = Array.isArray(resp?.data) ? resp.data : [];
        const matched = s2papers.filter((p) => profileTitles.has(normalizeTitleForMatch(p?.title || "")));
        if (matched.length > bestOverlap) {
          bestOverlap = matched.length;
          best = matched;
        }
        if (bestOverlap >= Math.min(10, papers.length)) break;
      }

      if (best && bestOverlap >= 3) {
        let inf = 0, cites = 0;
        for (const p of best) {
          inf += Number(p.influentialCitationCount) || 0;
          cites += Number(p.citationCount) || 0;
        }
        stats.influentialCitations = inf;
        stats.influentialRate = cites > 0 ? Math.round((inf / cites) * 1000) / 10 : null;
        stats.influentialMatched = bestOverlap;
      }
    } catch { /* leave nulls */ }
    stats.influentialStatus = "done";
  }

  /**
   * RCR (Relative Citation Ratio) via NIH iCite — field-normalized article
   * influence benchmarked so 1.0 = median NIH-funded paper. PubMed-indexed
   * works only. Two calls: NCBI esearch (author PMIDs) → iCite batch, then
   * title-match against the profile to drop homonym noise.
   */
  async function computeRcrMetrics(stats) {
    if (!stats || stats.rcrStatus) return;
    stats.rcrStatus = "loading";
    try {
      const papers = Array.isArray(stats.papers) ? stats.papers : [];
      const authorName = (window.suState?.authorVariations?.[0] || "").trim();
      if (papers.length < 3 || !authorName) { stats.rcrStatus = "done"; return; }
      const parts = authorName.split(/\s+/);
      const lastName = parts[parts.length - 1];
      const initial = (parts[0] || "").charAt(0);
      if (!lastName || !initial) { stats.rcrStatus = "done"; return; }

      const term = encodeURIComponent(`${lastName} ${initial}[Author]`);
      const esearchUrl = `https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi?db=pubmed&term=${term}&retmax=200&retmode=json`;
      const es = await fetchExternalJson(esearchUrl, { timeoutMs: 15000 });
      const pmids = es?.esearchresult?.idlist || [];
      if (pmids.length === 0) { stats.rcrStatus = "done"; return; }

      const icite = await fetchExternalJson(
        `https://icite.od.nih.gov/api/pubs?pmids=${pmids.slice(0, 200).join(",")}&fl=pmid,title,relative_citation_ratio,nih_percentile`,
        { timeoutMs: 20000 }
      );
      const pubs = Array.isArray(icite?.data) ? icite.data : [];
      const profileTitles = new Set(papers.map((p) => normalizeTitleForMatch(p.title)).filter(Boolean));
      const rcrs = pubs
        .filter((p) => profileTitles.has(normalizeTitleForMatch(p?.title || "")))
        .map((p) => Number(p.relative_citation_ratio))
        .filter((v) => Number.isFinite(v) && v > 0);

      if (rcrs.length >= 2) {
        const mean = rcrs.reduce((a, b) => a + b, 0) / rcrs.length;
        stats.rcrMean = Math.round(mean * 100) / 100;
        stats.rcrMax = Math.round(Math.max(...rcrs) * 100) / 100;
        stats.rcrPapers = rcrs.length;
      }
    } catch { /* leave nulls */ }
    stats.rcrStatus = "done";
  }
  function computePoPMetrics(stats) {
    const papers = Array.isArray(stats?.papers) ? stats.papers : [];
    if (!papers.length) return null;
    const currentYear = new Date().getFullYear();
    const citations = papers.map((p) => Number(p.citations) || 0);
    const authorCounts = papers.map((p) => Math.max(1, Number(p.authorsCount) || 1));
    const totalPubs = papers.length;
    const totalCites = citations.reduce((a, b) => a + b, 0);
    const totalAuthors = authorCounts.reduce((a, b) => a + b, 0);
    const yearsSinceFirst = Math.max(1, stats?.yearsSinceFirst || (stats?.lastYear && stats?.firstYear ? (stats.lastYear - stats.firstYear + 1) : 1));
    const roundTo = (v, d = 2) => (v == null || !Number.isFinite(v)) ? null : Math.round(v * (10 ** d)) / (10 ** d);
    const mean = (list) => list.length ? list.reduce((a, b) => a + b, 0) / list.length : null;
    const median = (list) => {
      if (!list.length) return null;
      const sorted = list.slice().sort((a, b) => a - b);
      const mid = Math.floor(sorted.length / 2);
      return sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
    };
    const mode = (list) => {
      if (!list.length) return null;
      const freq = new Map();
      for (const v of list) freq.set(v, (freq.get(v) || 0) + 1);
      let best = null;
      let bestCount = 0;
      for (const [val, count] of freq.entries()) {
        if (count > bestCount || (count === bestCount && (best == null || val > best))) {
          best = val;
          bestCount = count;
        }
      }
      return bestCount > 1 ? best : null;
    };
    const hIndexFromScores = (list) => {
      if (!list || !list.length) return 0;
      const sorted = list.map((v) => Number(v) || 0).sort((a, b) => b - a);
      let h = 0;
      for (let i = 0; i < sorted.length; i++) {
        if (sorted[i] >= i + 1) h = i + 1;
        else break;
      }
      return h;
    };
    const citesPerYear = totalCites / yearsSinceFirst;
    const citesPerPaperMean = mean(citations);
    const citesPerPaperMedian = median(citations);
    const citesPerPaperMode = mode(citations);
    const citesPerAuthor = totalAuthors ? totalCites / totalAuthors : null;
    const papersPerAuthor = totalAuthors ? totalPubs / totalAuthors : null;
    const authorsPerPaperMean = mean(authorCounts);
    const authorsPerPaperMedian = median(authorCounts);
    const authorsPerPaperMode = mode(authorCounts);
    const hIndex = stats?.hIndex ?? hIndexFromScores(citations);
    const gIndex = stats?.gIndex ?? null;
    const eIndex = stats?.eIndex ?? null;
    const normCitations = citations.map((c, i) => c / (authorCounts[i] || 1));
    const hINorm = hIndexFromScores(normCitations);
    const hIAnnual = yearsSinceFirst ? hINorm / yearsSinceFirst : null;
    let avgAuthorsHCore = null;
    if (hIndex > 0) {
      const sorted = papers.slice().sort((a, b) => (b.citations || 0) - (a.citations || 0)).slice(0, hIndex);
      if (sorted.length) {
        const sum = sorted.reduce((acc, p) => acc + (Number(p.authorsCount) || 1), 0);
        avgAuthorsHCore = sum / sorted.length;
      }
    }
    const hAIndex = avgAuthorsHCore ? (hIndex / avgAuthorsHCore) : null;
    let awcr = 0;
    for (const p of papers) {
      const year = Number(p.year) || null;
      const age = year ? Math.max(1, currentYear - year + 1) : 1;
      awcr += (Number(p.citations) || 0) / age;
    }
    const awIndex = awcr > 0 ? Math.sqrt(awcr) : null;
    const awcrpA = totalAuthors ? (awcr / totalAuthors) : null;
    const acc = {
      c1: citations.filter((c) => c >= 1).length,
      c2: citations.filter((c) => c >= 2).length,
      c5: citations.filter((c) => c >= 5).length,
      c10: citations.filter((c) => c >= 10).length,
      c20: citations.filter((c) => c >= 20).length
    };
    const contemporaryScores = papers.map((p) => {
      const year = Number(p.year) || null;
      const age = year ? Math.max(1, currentYear - year + 1) : 1;
      const cite = Number(p.citations) || 0;
      return (4 / age) * cite;
    });
    const hContemporary = hIndexFromScores(contemporaryScores);
    return {
      totalPubs,
      totalCites,
      yearsSinceFirst,
      citesPerYear: roundTo(citesPerYear, 2),
      citesPerPaperMean: roundTo(citesPerPaperMean, 2),
      citesPerPaperMedian: roundTo(citesPerPaperMedian, 2),
      citesPerPaperMode: citesPerPaperMode,
      citesPerAuthor: roundTo(citesPerAuthor, 3),
      papersPerAuthor: roundTo(papersPerAuthor, 4),
      authorsPerPaperMean: roundTo(authorsPerPaperMean, 2),
      authorsPerPaperMedian: roundTo(authorsPerPaperMedian, 2),
      authorsPerPaperMode: authorsPerPaperMode,
      hIndex,
      gIndex,
      hINorm,
      hIAnnual: roundTo(hIAnnual, 3),
      hAIndex: roundTo(hAIndex, 3),
      eIndex,
      awcr: roundTo(awcr, 2),
      awcrpA: roundTo(awcrpA, 3),
      awIndex: roundTo(awIndex, 2),
      acc,
      hContemporary
    };
  }
  function getPoPMetricsCached(stats) {
    if (!stats) return null;
    const authorId = new URL(window.location.href).searchParams.get("user") || "author";
    const key = `${authorId}|${stats.totalPublications || 0}|${stats.totalCitations || 0}|${stats.firstYear || 0}|${stats.lastYear || 0}`;
    if (!window.suPopMetricsCache) window.suPopMetricsCache = {};
    const cache = window.suPopMetricsCache;
    if (cache.key === key && cache.data) {
      stats.popMetrics = cache.data;
      return cache.data;
    }
    const data = computePoPMetrics(stats);
    cache.key = key;
    cache.data = data;
    stats.popMetrics = data;
    return data;
  }
  /** Returns Δh over last 12 months from cached snapshots; saves current h for future. */
  async function getAuthorHIndexGrowth(profileUrl, currentH) {
    if (!profileUrl || typeof currentH !== "number") return null;
    const data = await getAuthorHIndexSnapshots();
    const list = Array.isArray(data[profileUrl]) ? data[profileUrl] : [];
    const now = new Date();
    const targetFrom = new Date(now.getFullYear(), now.getMonth() - 14, 1).getTime();
    const targetTo = new Date(now.getFullYear(), now.getMonth() - 10, 1).getTime();
    const inWindow = list
      .map((e) => ({ ...e, ts: new Date(e.date).getTime() }))
      .filter((e) => e.ts >= targetFrom && e.ts <= targetTo)
      .sort((a, b) => b.ts - a.ts);
    const oldSnapshot = inWindow[0];
    await setAuthorHIndexSnapshot(profileUrl, currentH);
    if (!oldSnapshot || oldSnapshot.hIndex == null) return null;
    return currentH - oldSnapshot.hIndex;
  }
  function getAuthorStatTooltipHtml(statId, stats) {
    const years = stats?.yearsSinceFirst != null ? stats.yearsSinceFirst : "n";
    const tips = {
      hindex: {
        formula: "<i>h</i> = largest number such that you have <i>h</i> papers with at least <i>h</i> citations each.",
        description: "Measures productivity and citation impact.",
        good: "<i>h</i> ≥ 10 (mid-career), ≥ 20 (senior). Field-dependent."
      },
      mindex: {
        formula: `<i>m</i> = <i>h</i> / <i>y</i> (y = ${years} yr)`,
        description: "Normalizes <i>h</i>-index by career length.",
        good: "<i>m</i> ≥ 1 solid; ≥ 1.5 strong; ≥ 2 exceptional."
      },
      lindex: {
        formula: "<i>L</i> = ln(Σ <i>c</i><sub><i>i</i></sub> / (<i>a</i><sub><i>i</i></sub> × <i>y</i><sub><i>i</i></sub>)) + 1",
        description: "Combines citations, coauthors, and age.",
        good: "Range 0–9.9. <i>L</i> ≥ 2 good; ≥ 3 strong; ≥ 4 very high impact."
      },
      eigenfactor: {
        formula: "EF-style = Σ (<i>c</i><sub><i>i</i></sub> × <i>w</i><sub><i>i</i></sub>) where <i>w</i><sub><i>i</i></sub> = 1 + ln(1 + <i>h</i><sub>5</sub>)",
        description: "Venue-weighted citation sum.",
        good: "Hundreds = solid; thousands = strong."
      },
      gindex: {
        formula: "<i>g</i> = max {<i>k</i> : Σ<sub><i>i</i>=1</sub><sup><i>k</i></sup> <i>c</i><sub><i>i</i></sub> ≥ <i>k</i><sup>2</sup>}",
        description: "Extension of <i>h</i>-index rewarding sustained impact.",
        good: "<i>g</i> ≥ <i>h</i> always. Typically 1.2–1.5× <i>h</i>."
      },
      careerAge: {
        formula: "Career age = current year − first publication year.",
        description: "Years since first publication.",
        good: "Early &lt;10 yr; mid 10–20; senior 20+."
      },
      avgTeamSize: {
        formula: "Average team size = mean number of authors per paper.",
        description: "Collaboration pattern.",
        good: "&lt;2 = solo/pairs; 2–4 = typical; 5+ = team science."
      },
      gini: {
        formula: "Gini coefficient (0 = equal, 1 = one paper has all citations).",
        description: "Measures inequality in citation distribution.",
        good: "High (0.6+) = few blockbusters; low (0.3–) = consistent."
      },
      citationHalfLife: {
        formula: "Year when cumulative citations reach 50% of total.",
        description: "Half of citations are from this year or earlier.",
        good: "Recent = current impact; older = legacy/classic."
      },
      eindex: {
        formula: "<i>e</i> = √(Σ<sub><i>i</i>=1</sub><sup><i>h</i></sup> (<i>c</i><sub><i>i</i></sub> − <i>h</i>))",
        description: "Excess citations beyond <i>h</i>-index threshold.",
        good: "Higher = top papers cited well above <i>h</i>."
      },
      hCoreShare: {
        formula: "<i>h</i>-core share = Σ<sub><i>i</i>=1</sub><sup><i>h</i></sup> <i>c</i><sub><i>i</i></sub> / Σ <i>c</i><sub><i>i</i></sub>",
        description: "Fraction of citations in the <i>h</i>-core.",
        good: "High = concentrated; low = spread across many papers."
      },
      medianCitations: {
        formula: "Median citations per paper.",
        description: "Less sensitive to outliers than mean.",
        good: "Compare with mean: mean ≫ median = few highly cited papers."
      },
      meanCitations: {
        formula: "Mean = Σ <i>c</i><sub><i>i</i></sub> / <i>n</i>",
        description: "Average citation count per publication.",
        good: "Field-dependent. Compare with median to see skew."
      },
      consistencyIndex: {
        formula: "Consistency index = <i>σ</i> / <i>μ</i>",
        description: "Coefficient of variation. Lower = more consistent.",
        good: "Low (&lt;0.8) = even spread; high (&gt;1.5) = mix of low/high impact."
      },
      flpIndex: {
        formula: "FLP = <i>N</i> × (<i>F</i>%)<sup>2</sup>",
        description: "First‑author leadership publication index.",
        good: "Higher = more first‑author leadership given output volume."
      },
      pIndex: {
        formula: "PI = mean(PR<sub>j</sub>), where PR<sub>j</sub> = articles in same journal+year with fewer citations / total articles in journal+year.",
        description: "Average citation percentile rank relative to same-journal, same-year cohort. Measures propensity for thought leadership (Pham, Wu & Wang, 2024, JCR).",
        good: "PI &gt; 60% = strong thought leader; PI &gt; 70% = exceptional. Orthogonal to h-index and productivity."
      },
      owpiIndex: {
        formula: "OWPI = Σ(PR<sub>j</sub> × <i>w<sub>j</sub></i>) / Σ<i>w<sub>j</sub></i>, where <i>w</i> = 2(<i>k</i>−<i>j</i>+1) / <i>k</i>(<i>k</i>+1). Abbas (2011).",
        description: "Authorship-weighted p-index. First authors get more credit than last/middle authors.",
        good: "OWPI &gt; PI = stronger when leading. OWPI &lt; PI = impact driven by collaborations."
      },
      fwci: {
        formula: "FWCI = mean over papers of citations / expected citations for the same field, type and year. Per-paper values from OpenAlex (fwci).",
        description: "Field-Weighted Citation Impact. 1.0 = world average for same field and year. Comparable across disciplines.",
        good: "FWCI &gt; 1.0 = above world average; &gt; 2.0 = strong; &gt; 3.0 = exceptional. Median shown alongside is robust to one blockbuster paper."
      },
      h5Index: {
        formula: "<i>h</i>5 = h-index computed over publications from the last 5 years only.",
        description: "Recent-impact variant of the h-index. Ignores older work.",
        good: "Compare with h-index: h5 ≈ h suggests impact is current, not legacy."
      },
      top10Share: {
        formula: "Papers among the 10% most cited of the same subfield, type and publication year / papers assessed (OpenAlex).",
        description: "Counts citations in the publication year and the next three, so papers from the last three years are not assessed yet. Books, chapters and preprints are left out. To mark the papers themselves, open View Settings and tick Top 10% labels.",
        good: "World baseline is 10%. Covers the papers shown on this page, and Scholar lists the most cited first, so a short list reads high."
      },
      oaShare: {
        formula: "Open-access publications / OpenAlex-indexed publications.",
        description: "Share of output that is openly accessible (gold, green, hybrid, or bronze).",
        good: "Higher = broader accessibility. Many funders now require free legal copies."
      },
      influential: {
        formula: "Influential rate = influential citations / total citations (Semantic Scholar classifier).",
        description: "Citations where the citing paper substantively used this work's methods or findings — not just a name-check.",
        good: "Typical rates run 3–8%. Higher = work that others build on, not just mention."
      },
      rcr: {
        formula: "RCR = citation rate / field-expected rate via co-citation network (NIH iCite).",
        description: "Field-normalized article influence. 1.0 = median NIH-funded paper. PubMed-indexed works only.",
        good: "Mean RCR &gt; 1.0 = above NIH median; &gt; 2.0 = strong. Complements FWCI."
      },
      hIndexGrowth: {
        formula: "Δ<i>h</i> = current <i>h</i> − <i>h</i> from ~12 months ago.",
        description: "Change in <i>h</i>-index over the last year.",
        good: "Positive = increased; 0/— = no snapshot or no change."
      }
    };
    const t = tips[statId];
    if (!t) return "";
    return `${t.formula}<br>${t.description}<br>${t.good}`;
  }
  /**
   * Summary panel (was "Narrative CV"): a short research summary drafted from the same snapshot the tenure packet uses
   * (src/common/research-summary.js, carried by content-author.js). Plain template prose, no network, no model.
   * Returns the panel's inner HTML, or a "Preparing" line while the module loads (it then fills itself in).
   */
  function narrativeInnerHtml(stats) {
    if (!_authorModule || typeof _authorModule.researchSummary !== "function") {
      getAuthorModule().then(() => refreshNarrativePanel()).catch(() => {});
      return '<p class="su-narrative-para">Preparing the summary…</p>';
    }
    let paras;
    let checks = [];
    try {
      const snapshot = collectTenureSnapshot(stats);
      paras = _authorModule.researchSummary(snapshot, { person: window.suNarrativePerson === "first" ? "first" : "third" });
      checks = typeof _authorModule.summaryChecks === "function" ? _authorModule.summaryChecks(snapshot) : [];
    } catch (_) { paras = []; }
    if (!paras.length) return '<p class="su-narrative-para">Not enough publications are loaded to write a summary.</p>';
    const person = window.suNarrativePerson === "first" ? "first" : "third";
    const btn = (p, label) => `<button type="button" class="su-narrative-opt" data-narrative-person="${p}" aria-pressed="${person === p}">${label}</button>`;
    return `<div class="su-narrative-bar"><div class="su-narrative-seg" role="group" aria-label="Voice">${btn("third", "Third person")}${btn("first", "First person")}</div><button type="button" class="su-narrative-copy" data-narrative-copy="1">Copy text</button></div>`
      + (checks.length ? `<div class="su-narrative-check" role="note"><strong>Check before use:</strong> ${checks.map(escapeHtml).join(" ")}</div>` : "")
      + `<div class="su-narrative-text">${paras.map((p) => `<p class="su-narrative-para">${escapeHtml(p)}</p>`).join("")}</div>`
      + `<div class="su-narrative-note">Drafted from this profile's figures. Check it against the profile and edit it before you use it.</div>`;
  }
  function refreshNarrativePanel() {
    const panel = document.getElementById("su-narrative");
    if (panel && window.suFullAuthorStats) panel.innerHTML = narrativeInnerHtml(window.suFullAuthorStats);
  }

  async function renderAuthorStatsWithGrowth(fullStats) {
    const growth = await getAuthorHIndexGrowth(window.location.href, fullStats.hIndex);
    if (growth != null) fullStats.hIndexGrowth = growth;
    renderAuthorStats(fullStats);
    // computePIndex also populates OWPI/top-10%-share/open-access-share, which stay
    // free — so it must run for every user. Only its p-index/FWCI numbers are gated
    // at render time (see renderAuthorStats). Influential Citations and RCR are
    // entirely Pro with no free sub-feature riding on them, so skip those network
    // calls outright for free users rather than fetching data they won't see.
    if (fullStats.pIndexStatus === "idle" && Array.isArray(fullStats.papers) && fullStats.papers.length >= 5) {
      computePIndex(fullStats).then(() => renderAuthorStats(fullStats)).catch(() => {});
    }
    if (cachedEntitlement?.paid) {
      if (!fullStats.influentialStatus && Array.isArray(fullStats.papers) && fullStats.papers.length >= 5) {
        computeInfluentialCitations(fullStats).then(() => renderAuthorStats(fullStats)).catch(() => {});
      }
      if (!fullStats.rcrStatus && Array.isArray(fullStats.papers) && fullStats.papers.length >= 3) {
        computeRcrMetrics(fullStats).then(() => {
          if (fullStats.rcrMean != null) renderAuthorStats(fullStats);
        }).catch(() => {});
      }
    }
  }
  function renderAuthorStats(stats, isLoading = false) {
    renderTopDecileLabels();
    // Find or create the stats container
    let statsContainer = document.getElementById("su-author-stats");
    if (!statsContainer) {
      // Find where to insert it - after the last .gsc_prf_il or after #gsc_prf_inw
      const profileInfo = document.querySelector("#gsc_prf_i");
      if (!profileInfo) return;
      statsContainer = document.createElement("div");
      statsContainer.id = "su-author-stats";
      statsContainer.className = "su-author-stats";
      // Insert after the last .gsc_prf_il or after #gsc_prf_inw
      const lastInfoLine = profileInfo.querySelector(".gsc_prf_il:last-of-type");
      if (lastInfoLine) {
        lastInfoLine.insertAdjacentElement("afterend", statsContainer);
      } else {
        const nameWrapper = document.querySelector("#gsc_prf_inw");
        if (nameWrapper) {
          nameWrapper.insertAdjacentElement("afterend", statsContainer);
        } else {
          profileInfo.appendChild(statsContainer);
        }
      }
      // Single delegated pointer handler (survives innerHTML updates)
      statsContainer.addEventListener("pointerdown", async (e) => {
        if (!e.target.closest(".su-metrics-dropdown")) {
          statsContainer.querySelectorAll(".su-metrics-dropdown.su-metrics-open").forEach((d) => {
            d.classList.remove("su-metrics-open");
            d.querySelector(".su-metrics-trigger")?.setAttribute("aria-expanded", "false");
          });
        }
        const sortToggle = e.target.closest("[data-sort-toggle]");
        if (sortToggle) {
          e.stopPropagation();
          e.preventDefault();
          window.suAuthorSortByVelocity = !window.suAuthorSortByVelocity;
          applyAuthorSort();
          const el = document.getElementById("su-sort-toggle");
          if (el) el.textContent = window.suAuthorSortByVelocity ? "Sort: citations/yr ✓" : "Sort by citations/yr";
          return;
        }
        const metricsTrigger = e.target.closest(".su-metrics-trigger");
        if (metricsTrigger) {
          e.stopPropagation();
          e.preventDefault();
          const dropdown = metricsTrigger.closest(".su-metrics-dropdown");
          if (dropdown) {
            const open = dropdown.classList.toggle("su-metrics-open");
            metricsTrigger.setAttribute("aria-expanded", String(open));
            if (open) {
              // Position the panel with fixed coords so it escapes any ancestor
              // overflow:hidden on Scholar's own DOM (which clips absolute children).
              const panel = dropdown.querySelector(".su-metrics-panel");
              if (panel) {
                const rect = metricsTrigger.getBoundingClientRect();
                panel.style.left = rect.left + "px";
                panel.style.top  = (rect.bottom + 4) + "px";
                // After first paint, clamp to viewport edges.
                requestAnimationFrame(() => {
                  const pr = panel.getBoundingClientRect();
                  if (pr.right > window.innerWidth - 8) {
                    panel.style.left = Math.max(8, window.innerWidth - pr.width - 8) + "px";
                  }
                  if (pr.bottom > window.innerHeight - 8) {
                    // Flip above the trigger if it would go off the bottom.
                    panel.style.top = Math.max(8, rect.top - pr.height - 4) + "px";
                  }
                });
              }
            }
          }
          return;
        }
        const positionBtn = e.target.closest("[data-position-filter]");
        if (positionBtn) {
          e.stopPropagation();
          e.preventDefault();
          window.suAuthorPositionFilter = positionBtn.dataset.positionFilter || "all";
          if (window.suProcessAll && window.suState) {
            await window.suProcessAll();
            const { results, isAuthorProfile } = scanResults();
            if (isAuthorProfile) {
              const visible = results.filter((r) => r.style.display !== "none" && !r.classList.contains("su-filtered-out"));
              const fullStats = computeAuthorStats(visible, window.suState, window.suAuthorPositionFilter);
              await renderAuthorStatsWithGrowth(fullStats);
            }
          }
          return;
        }
        const loadAllBtn = e.target.closest("[data-load-all-publications]");
        if (loadAllBtn) {
          e.stopPropagation();
          e.preventDefault();
          const waitMs = await scholarCooldownLeftMs();
          if (waitMs > 0) {
            loadAllBtn.textContent = `Scholar blocked a request recently. Try again in ${Math.ceil(waitMs / 60000)} min.`;
            setTimeout(() => { loadAllBtn.textContent = "Load all for full stats"; }, 6000);
            pauseForScholarCooldown(() => { if (loadAllBtn.isConnected) loadAllBtn.click(); });
            return;
          }
          if (window.suState) window.suState.authorAutoLoadDisabled = false;
          renderAuthorStats({ qualityCounts: { q1: 0, a: 0, vhb: 0, utd24: 0, ft50: 0, abs4star: 0 }, totalPublications: 0, totalCitations: 0, avgCitations: 0, recentActivity: { last5Years: 0 } }, true);
          try {
            const res = await loadAllPublicationsRecursively({ maxPubs: Infinity });
            const fullyLoaded = res && res.status === "complete";
            if (window.suState) {
              window.suState.allPublicationsLoaded = fullyLoaded;
              window.suState.authorStatsPartial = !fullyLoaded;
              window.suState.authorAutoLoadDisabled = !fullyLoaded;
            }
            if (window.suProcessAll) await window.suProcessAll();
          } catch {
            if (window.suState) {
              window.suState.authorStatsPartial = true;
              window.suState.authorAutoLoadDisabled = true;
            }
            if (window.suProcessAll) await window.suProcessAll();
          }
          return;
        }
        const profileExportBtn = e.target.closest("[data-profile-export]");
        if (profileExportBtn) {
          e.stopPropagation();
          e.preventDefault();
          await exportProfileShown(profileExportBtn.dataset.profileExport === "csv" ? "csv" : "bibtex");
          return;
        }
        const exportBtn = e.target.closest("[data-author-export]");
        if (exportBtn) {
          e.stopPropagation();
          e.preventDefault();
          const ok = window.confirm("Export all publications to CSV? This will first load all publications.");
          if (!ok) return;
          await loadAllPublicationsRecursively();
          await exportAuthorCsv(window.suState);
          return;
        }
        const popBtn = e.target.closest("[data-pop-report]");
        if (popBtn) {
          e.stopPropagation();
          e.preventDefault();
          const entitlement = await getEntitlementStatus();
          if (!entitlement.paid) {
            promptPro({ featureId: "popReport" });
            return;
          }
          openPoPOverlay();
          return;
        }
        const tenureBtnEl = e.target.closest("[data-tenure-packet]");
        if (tenureBtnEl) {
          e.stopPropagation();
          e.preventDefault();
          const entitlement = await getEntitlementStatus({ needPurchased: true });
          if (!canUseFeature("tenurePacket", entitlement)) {
            promptPro({ featureId: "tenurePacket" });
            return;
          }
          await openTenurePacket();
          return;
        }
        const narrativeToggle = e.target.closest("[data-narrative-toggle]");
        if (narrativeToggle) {
          e.stopPropagation();
          e.preventDefault();
          window.suNarrativeOpen = !window.suNarrativeOpen;
          const panel = document.getElementById("su-narrative");
          if (panel) panel.classList.toggle("su-narrative-hidden", !window.suNarrativeOpen);
          narrativeToggle.textContent = window.suNarrativeOpen ? "Hide summary" : "Summary";
          return;
        }
        const personBtn = e.target.closest("[data-narrative-person]");
        if (personBtn) {
          e.stopPropagation();
          e.preventDefault();
          window.suNarrativePerson = personBtn.getAttribute("data-narrative-person") === "first" ? "first" : "third";
          refreshNarrativePanel();
          document.querySelector(`#su-narrative [data-narrative-person="${window.suNarrativePerson}"]`)?.focus();
          return;
        }
        const copyBtn = e.target.closest("[data-narrative-copy]");
        if (copyBtn) {
          e.stopPropagation();
          e.preventDefault();
          const text = Array.from(document.querySelectorAll("#su-narrative .su-narrative-para")).map((p) => p.textContent.trim()).join("\n\n");
          navigator.clipboard.writeText(text).then(
            () => { copyBtn.textContent = "Copied"; setTimeout(() => { copyBtn.textContent = "Copy text"; }, 1600); },
            () => { copyBtn.textContent = "Select the text to copy"; }
          );
          return;
        }
        const trialBtn = e.target.closest("[data-start-trial]");
        if (trialBtn) {
          e.stopPropagation();
          e.preventDefault();
          chrome.runtime.sendMessage({ action: "startTrial" }, (res) => {
            void chrome.runtime.lastError;
            // Already used a trial (or something failed): the payment page is the useful next step.
            if (!res?.ok && res?.reason !== "already_paid") promptPro({ trialUsed: res?.reason === "already_used" });
          });
          return;
        }
        const unlockBtn = e.target.closest("[data-unlock-feature]");
        if (unlockBtn) {
          e.stopPropagation();
          e.preventDefault();
          promptPro({ feature: unlockBtn.dataset.unlockFeature });
          return;
        }
        const compareBtn = e.target.closest(".su-compare-authors-btn");
        if (compareBtn) {
          e.stopPropagation();
          e.preventDefault();
          const entitlement = await getEntitlementStatus();
          if (!entitlement.paid) {
            promptPro({ featureId: "compareAuthors" });
            return;
          }
          openAuthorCompareOverlay(window.suState);
          return;
        }
        const venueTag = e.target.closest("[data-venue-filter]");
        if (venueTag) {
          e.stopPropagation();
          e.preventDefault();
          const venue = String(venueTag.dataset.venueFilter || "").trim().toLowerCase();
          if (venue && window.suAuthorVenueFilter === venue) {
            window.suAuthorVenueFilter = "";
          } else {
            window.suAuthorVenueFilter = venue;
          }
          if (window.suProcessAll && window.suState) {
            await window.suProcessAll();
            const { results, isAuthorProfile } = scanResults();
            if (isAuthorProfile) {
              const visible = results.filter((r) => r.style.display !== "none" && !r.classList.contains("su-filtered-out"));
              const fullStats = computeAuthorStats(visible, window.suState, window.suAuthorPositionFilter);
              await renderAuthorStatsWithGrowth(fullStats);
            }
          }
          return;
        }
        const coSort = e.target.closest("[data-coauthor-sort]");
        if (coSort) {
          e.stopPropagation();
          e.preventDefault();
          const key = String(coSort.dataset.coauthorSort || "").trim();
          if (!key) return;
          const current = window.suCoauthorSort || { key: "count", dir: "desc" };
          if (current.key === key) {
            current.dir = current.dir === "asc" ? "desc" : "asc";
          } else {
            current.key = key;
            current.dir = "desc";
          }
          window.suCoauthorSort = current;
          updateCoauthorTable(window.suFullAuthorStats);
          return;
        }
        const topicClear = e.target.closest("[data-topic-clear]");
        if (topicClear) {
          e.stopPropagation();
          e.preventDefault();
          window.suAuthorTitleFilters = [];
          if (window.suProcessAll && window.suState) {
            await window.suProcessAll();
            const { results, isAuthorProfile } = scanResults();
            if (isAuthorProfile) {
              const visible = results.filter((r) => r.style.display !== "none" && !r.classList.contains("su-filtered-out"));
              const fullStats = computeAuthorStats(visible, window.suState, window.suAuthorPositionFilter);
              await renderAuthorStatsWithGrowth(fullStats);
            }
          }
          return;
        }
        const topicTag = e.target.closest("[data-topic-filter]");
        if (topicTag) {
          e.stopPropagation();
          e.preventDefault();
          const token = String(topicTag.dataset.topicToken || "").toLowerCase().trim();
          const active = new Set(normalizeTopicFilters(window.suAuthorTitleFilters || window.suAuthorTitleFilter));
          if (token) {
            if (active.has(token)) active.delete(token);
            else active.add(token);
          }
          window.suAuthorTitleFilters = Array.from(active);
          if (window.suProcessAll && window.suState) {
            await window.suProcessAll();
            const { results, isAuthorProfile } = scanResults();
            if (isAuthorProfile) {
              const visible = results.filter((r) => r.style.display !== "none" && !r.classList.contains("su-filtered-out"));
              const fullStats = computeAuthorStats(visible, window.suState, window.suAuthorPositionFilter);
              await renderAuthorStatsWithGrowth(fullStats);
            }
          }
          return;
        }
        const selfciteBtn = e.target.closest("[data-selfcite-refresh]");
        if (selfciteBtn) {
          e.stopPropagation();
          e.preventDefault();
          const scholarId = new URL(window.location.href).searchParams.get("user");
          if (scholarId) {
            await removeStorageKeys(`selfcite_${scholarId}`);
          }
          window.__suSelfCiteState = { key: null, loading: false, data: null };
          await ensureSelfCitationEstimate();
          return;
        }
        const badge = e.target.closest("[data-filter]");
        if (!badge) return;
        e.stopPropagation();
        e.preventDefault();
        const filter = badge.dataset.filter;
        if (filter === "clear") {
          window.suActiveFilter = null;
        } else {
          window.suActiveFilter = window.suActiveFilter === filter ? null : filter;
        }
        if (window.suProcessAll && window.suState) {
          await window.suProcessAll();
          const { results, isAuthorProfile } = scanResults();
          if (isAuthorProfile) {
            const visible = results.filter((r) => r.style.display !== "none" && !r.classList.contains("su-filtered-out"));
            const fullStats = computeAuthorStats(visible, window.suState, window.suAuthorPositionFilter);
            await renderAuthorStatsWithGrowth(fullStats);
          }
        }
      });
      statsContainer.addEventListener("input", (e) => {
        const yearInput = e.target.closest?.("[data-profile-export-year]");
        if (yearInput) {
          const side = yearInput.dataset.profileExportYear === "to" ? "suExportYearTo" : "suExportYearFrom";
          window[side] = yearInput.value || "";
          return;
        }
        const input = e.target.closest?.("#su-coauthor-search");
        if (!input) return;
        window.suCoauthorQuery = input.value || "";
        updateCoauthorTable(window.suFullAuthorStats);
      });
      statsContainer.addEventListener("change", async (e) => {
        const labelToggle = e.target.closest?.("[data-top-decile-toggle]");
        if (labelToggle) {
          const showTopDecileLabels = !!labelToggle.checked;
          window.suKeepViewSettingsOpen = true;
          if (window.suState?.settings) window.suState.settings = { ...window.suState.settings, showTopDecileLabels };
          renderTopDecileLabels();
          await setSettings({ showTopDecileLabels });
          return;
        }
        const toggle = e.target.closest?.("[data-panel-toggle]");
        if (!toggle) return;
        const key = String(toggle.dataset.panelToggle || "");
        if (!key) return;
        if (toggle.closest(".su-view-settings-dropdown")) {
          window.suKeepViewSettingsOpen = true;
        }
        const scholarId = new URL(window.location.href).searchParams.get("user");
        if (!scholarId) return;
        const current = window.suState?.authorFeatureToggles || { ...DEFAULT_AUTHOR_FEATURE_TOGGLES };
        const next = { ...current, [key]: !!toggle.checked };
        if (window.suState) window.suState.authorFeatureToggles = next;
        await setAuthorFeatureToggles(scholarId, next);
        if (key === "coauthors" && toggle.checked && window.suProcessAll) {
          await window.suProcessAll();
          return;
        }
        if (key === "graph") {
          if (!toggle.checked) closeGraphOverlay();
          renderAuthorStats(window.suFullAuthorStats);
          return;
        }
        if (key === "velocityBadge") {
          if (!toggle.checked) window.suAuthorSortByVelocity = false;
          await window.suProcessAll();
          return;
        }
        if (key === "venues") {
          if (!toggle.checked) window.suAuthorVenueFilter = "";
          if (window.suProcessAll) {
            await window.suProcessAll();
            return;
          }
        }
        if (key === "citationBands") {
          if (!toggle.checked) window.suAuthorCitationBand = null;
          if (window.suProcessAll) {
            await window.suProcessAll();
            return;
          }
        }
        if (key === "topics") {
          if (!toggle.checked) {
            window.suAuthorTitleFilters = [];
            window.suAuthorTitleFilter = "";
          }
          if (window.suProcessAll) {
            await window.suProcessAll();
            return;
          }
        }
        if (key === "filterBadges") {
          if (!toggle.checked) {
            window.suActiveFilter = null;
          }
          if (window.suProcessAll) {
            await window.suProcessAll();
            return;
          }
        }
        if (key === "researchIntel") {
          if (!toggle.checked) closePoPOverlay();
          renderAuthorStats(window.suFullAuthorStats);
          return;
        }
        renderAuthorStats(window.suFullAuthorStats);
      });
      if (!window.suRightPanelFilterHandlerAdded) {
        window.suRightPanelFilterHandlerAdded = true;
        document.addEventListener("pointerdown", async (e) => {
          const venueTag = e.target.closest("[data-venue-filter]");
          if (venueTag) {
            e.stopPropagation();
            e.preventDefault();
            const venue = String(venueTag.dataset.venueFilter || "").trim().toLowerCase();
            if (venue && window.suAuthorVenueFilter === venue) {
              window.suAuthorVenueFilter = "";
            } else {
              window.suAuthorVenueFilter = venue;
            }
            if (window.suProcessAll && window.suState) {
              await window.suProcessAll();
              const { results, isAuthorProfile } = scanResults();
              if (isAuthorProfile) {
                const visible = results.filter((r) => r.style.display !== "none" && !r.classList.contains("su-filtered-out"));
                const fullStats = computeAuthorStats(visible, window.suState, window.suAuthorPositionFilter);
                await renderAuthorStatsWithGrowth(fullStats);
              }
            }
            return;
          }
          const coauthorTag = e.target.closest("[data-coauthor-filter]");
          if (coauthorTag) {
            if (e.target.closest(".su-coauthor-link")) return;
            e.stopPropagation();
            e.preventDefault();
            const coauthor = String(coauthorTag.dataset.coauthorFilter || "").trim();
            if (coauthor && window.suAuthorCoauthorFilter === coauthor) {
              window.suAuthorCoauthorFilter = "";
            } else {
              window.suAuthorCoauthorFilter = coauthor;
            }
            updateCoauthorTable(window.suFullAuthorStats);
            if (window.suProcessAll && window.suState) {
              await window.suProcessAll();
            }
            return;
          }
          const bandTag = e.target.closest("[data-cite-band-min]");
          if (bandTag) {
            e.stopPropagation();
            e.preventDefault();
            const min = Number(bandTag.dataset.citeBandMin || "");
            const maxRaw = bandTag.dataset.citeBandMax;
            const max = maxRaw === "" ? Infinity : Number(maxRaw);
            const current = window.suAuthorCitationBand || null;
            if (current && current.min === min && current.max === max) {
              window.suAuthorCitationBand = null;
            } else {
              window.suAuthorCitationBand = { min, max };
            }
            if (window.suProcessAll && window.suState) {
              await window.suProcessAll();
              const { results, isAuthorProfile } = scanResults();
              if (isAuthorProfile) {
                const visible = results.filter((r) => r.style.display !== "none" && !r.classList.contains("su-filtered-out"));
                const fullStats = computeAuthorStats(visible, window.suState, window.suAuthorPositionFilter);
                await renderAuthorStatsWithGrowth(fullStats);
              }
            }
            return;
          }
          const coSort = e.target.closest("[data-coauthor-sort]");
          if (coSort) {
            e.stopPropagation();
            e.preventDefault();
            const key = String(coSort.dataset.coauthorSort || "").trim();
            if (!key) return;
            const current = window.suCoauthorSort || { key: "count", dir: "desc" };
            if (current.key === key) {
              current.dir = current.dir === "asc" ? "desc" : "asc";
            } else {
              current.key = key;
              current.dir = "desc";
            }
            window.suCoauthorSort = current;
            updateCoauthorTable(window.suFullAuthorStats);
            return;
          }
        });
        document.addEventListener("input", (e) => {
          const input = e.target?.closest?.("#su-coauthor-search");
          if (!input) return;
          window.suCoauthorQuery = input.value || "";
          updateCoauthorTable(window.suFullAuthorStats);
        });
      }
      if (!window.suGraphHandlersAdded) {
        window.suGraphHandlersAdded = true;
        document.addEventListener("click", async (e) => {
          if (e.target.closest("#su-graph-overlay")) return;
          const openBtn = e.target.closest("[data-graph-open]");
          if (openBtn) {
            e.preventDefault();
            const entitlement = await getEntitlementStatus();
            if (!entitlement.paid) {
              promptPro({ featureId: "citationGraph" });
              return;
            }
            await openGraphOverlay();
            return;
          }
          const buildBtn = e.target.closest("[data-graph-build]");
          if (buildBtn) {
            e.preventDefault();
            const entitlement = await getEntitlementStatus();
            if (!entitlement.paid) {
              promptPro({ featureId: "citationGraph" });
              return;
            }
            const count = Math.min(50, Math.max(3, Number(buildBtn.dataset.graphBuildCount) || 10));
            await openGraphOverlay();
            await buildGraphFromSeeds(count);
          }
        });
      }
      if (!window.suLineageHandlersAdded) {
        window.suLineageHandlersAdded = true;
        document.addEventListener("click", async (e) => {
          const closeBtn = e.target.closest("[data-lineage-close]");
          if (closeBtn) {
            e.preventDefault();
            await closeLineageOverlay();
            return;
          }
          if (e.target.closest("#su-lineage-overlay")) return;
          const lookupBtn = e.target.closest("[data-lineage-lookup]");
          if (lookupBtn) {
            e.preventDefault();
            startGenealogyLookup();
            return;
          }
          const openBtn = e.target.closest("[data-lineage-open]");
          if (openBtn) {
            e.preventDefault();
            await openLineageOverlay();
          }
        });
      }
      // Rich tooltips for h-index, m-index, L-index, EF-style (show on hover)
      function ensureFloatingTooltip() {
        let el = document.getElementById("su-metrics-floating-tooltip");
        if (!el) {
          el = document.createElement("div");
          el.id = "su-metrics-floating-tooltip";
          document.body.appendChild(el);
        }
        return el;
      }
      function ensureCoauthorTooltip() {
        let el = document.getElementById("su-coauthor-tooltip");
        if (!el) {
          el = document.createElement("div");
          el.id = "su-coauthor-tooltip";
          document.body.appendChild(el);
        }
        return el;
      }
      statsContainer.addEventListener("mouseenter", (e) => {
        const item = e.target.closest(".su-stat-item-with-tooltip[data-stat-tooltip]");
        if (!item) return;
        const tip = item.querySelector(".su-author-stat-tooltip");
        if (!tip) return;
        const inMetricsPanel = item.closest(".su-metrics-panel");
        if (inMetricsPanel) {
          statsContainer.querySelectorAll(".su-author-stat-tooltip-visible").forEach((t) => t.classList.remove("su-author-stat-tooltip-visible"));
          const floating = ensureFloatingTooltip();
          floating.innerHTML = tip.innerHTML;
          floating.style.cssText = "";
          floating.style.position = "fixed";
          floating.style.left = "-9999px";
          floating.style.top = "0px";
          floating.style.width = "480px";
          floating.style.maxWidth = "calc(100vw - 20px)";
          floating.style.zIndex = "999999";
          floating.classList.add("su-metrics-floating-tooltip-visible");
          requestAnimationFrame(() => {
            requestAnimationFrame(() => {
              const tooltipRect = floating.getBoundingClientRect();
              const rowRect = item.getBoundingClientRect();
              const panel = item.closest(".su-metrics-panel");
              const panelRect = panel ? panel.getBoundingClientRect() : rowRect;
              const tooltipWidth = tooltipRect.width;
              const tooltipHeight = tooltipRect.height;
              const margin = 10;
              let left = panelRect.right + margin;
              let top = rowRect.top;
              if (left + tooltipWidth + margin > window.innerWidth) {
                left = Math.max(margin, panelRect.left - tooltipWidth - margin);
              }
              if (left < margin) left = margin;
              if (top + tooltipHeight + margin > window.innerHeight) {
                top = Math.max(margin, window.innerHeight - tooltipHeight - margin);
              }
              if (top < margin) top = margin;
              floating.style.left = left + "px";
              floating.style.top = top + "px";
            });
          });
        } else {
          statsContainer.querySelectorAll(".su-author-stat-tooltip-visible").forEach((t) => t.classList.remove("su-author-stat-tooltip-visible"));
          document.getElementById("su-metrics-floating-tooltip")?.classList.remove("su-metrics-floating-tooltip-visible");
          tip.classList.add("su-author-stat-tooltip-visible");
        }
      }, true);
      statsContainer.addEventListener("mouseleave", (e) => {
        const item = e.target.closest(".su-stat-item-with-tooltip[data-stat-tooltip]");
        if (item) {
          const tip = item.querySelector(".su-author-stat-tooltip");
          if (tip) tip.classList.remove("su-author-stat-tooltip-visible");
          if (item.closest(".su-metrics-panel") && !e.relatedTarget?.closest?.(".su-stat-item-with-tooltip") && !e.relatedTarget?.closest?.("#su-metrics-floating-tooltip")) {
            document.getElementById("su-metrics-floating-tooltip")?.classList.remove("su-metrics-floating-tooltip-visible");
          }
        }
        if (e.target.closest?.(".su-metrics-panel") && !e.relatedTarget?.closest?.(".su-metrics-panel") && !e.relatedTarget?.closest?.("#su-metrics-floating-tooltip")) {
          document.getElementById("su-metrics-floating-tooltip")?.classList.remove("su-metrics-floating-tooltip-visible");
        }
      }, true);
      // Co-author hover tooltip (table)
      statsContainer.addEventListener("mouseenter", (e) => {
        const row = e.target.closest?.(".su-coauthor-row");
        if (!row) return;
        const raw = row.dataset.coauthorTooltip || row.getAttribute("title") || "";
        if (!raw) return;
        const text = String(raw).replace(/&#10;/g, "\n");
        const lines = text.split(/\n/).filter(Boolean);
        if (!lines.length) return;
        const tip = ensureCoauthorTooltip();
        tip.innerHTML = lines.map((line) => {
          if (line.startsWith("__EQ__")) {
            const eq = line.slice("__EQ__".length);
            return `<div class="su-coauthor-tooltip-equation">${escapeHtml(eq)}</div>`;
          }
          return `<div>${escapeHtml(line)}</div>`;
        }).join("");
        tip.classList.add("su-coauthor-tooltip-visible");
        tip.style.left = "-9999px";
        tip.style.top = "0px";
        requestAnimationFrame(() => {
          const rect = row.getBoundingClientRect();
          const tipRect = tip.getBoundingClientRect();
          const margin = 10;
          let left = rect.right + margin;
          let top = rect.top;
          if (left + tipRect.width + margin > window.innerWidth) {
            left = Math.max(margin, rect.left - tipRect.width - margin);
          }
          if (left < margin) left = margin;
          if (top + tipRect.height + margin > window.innerHeight) {
            top = Math.max(margin, window.innerHeight - tipRect.height - margin);
          }
          if (top < margin) top = margin;
          tip.style.left = `${left}px`;
          tip.style.top = `${top}px`;
        });
      }, true);
      statsContainer.addEventListener("mouseleave", (e) => {
        if (!e.target.closest?.(".su-coauthor-row")) return;
        if (e.relatedTarget?.closest?.("#su-coauthor-tooltip")) return;
        document.getElementById("su-coauthor-tooltip")?.classList.remove("su-coauthor-tooltip-visible");
      }, true);
      // Venue chip hover scroll
      statsContainer.addEventListener("mouseenter", (e) => {
        const chip = e.target.closest(".su-top-venue-chip");
        if (!chip) return;
        const textEl = chip.querySelector(".su-top-venue-text");
        if (!textEl) return;
        const max = textEl.scrollWidth - chip.clientWidth;
        if (max > 2) {
          textEl.style.transition = "transform 2.4s linear";
          textEl.style.transform = `translateX(-${max}px)`;
        }
      }, true);
      statsContainer.addEventListener("mouseleave", (e) => {
        const chip = e.target.closest(".su-top-venue-chip");
        if (!chip) return;
        const textEl = chip.querySelector(".su-top-venue-text");
        if (!textEl) return;
        textEl.style.transition = "transform 0.25s ease";
        textEl.style.transform = "translateX(0px)";
      }, true);
    }
    if (isLoading) {
      statsContainer.style.display = "block";
      statsContainer.innerHTML = '<span class="su-stat-loading">Loading publications...</span>';
      return;
    }
    if (!stats || !stats.qualityCounts) return;
    window.suFullAuthorStats = stats;
    if (!isLoading) {
      ensureSelfCitationEstimate();
    }
    try {
    // Build stats HTML with badge-style boxes
    const parts = [];
    const qc = stats.qualityCounts;
    const vis = window.suState?.settings?.authorStatsVisible || {};
    const featureToggles = window.suState?.authorFeatureToggles || DEFAULT_AUTHOR_FEATURE_TOGGLES;
    const settings = window.suState?.settings || {};
    const showResearchIntel = settings.showResearchIntel !== false && featureToggles.researchIntel !== false;
    const show = (key) => vis[key] !== false;
    const groups = [];
    const partialParts = [];
    if (window.suState?.authorStatsPartial) {
      const loadedCount = stats.totalPublications || 0;
      const note = loadedCount > 0
        ? `Stats based on ${loadedCount} loaded papers.`
        : "Stats based on loaded papers.";
      partialParts.push(`<span class="su-stat-item su-author-partial-note">${note}</span>`);
      partialParts.push(`<span class="su-stat-badge su-badge su-author-partial-action" data-load-all-publications="1" title="Load all publications to compute full stats">Load all for full stats</span>`);
      groups.push(partialParts);
    }
    const filterParts = [];
    let filterBadgeCount = 0;
    const activeFilter = window.suActiveFilter || null;
    const allowFilterBadges = featureToggles.filterBadges !== false;
    if (allowFilterBadges) {
      if (show("filterQ1") && (qc.q1 || 0) > 0) {
        const isActive = activeFilter === "q1";
        filterBadgeCount += 1;
        filterParts.push(`<span class="su-stat-badge su-badge su-quartile ${isActive ? 'su-filter-active' : ''}" data-filter="q1" title="Click to filter by Q1 papers"><span class="su-stat-label">Q1:</span> <strong>${qc.q1}</strong></span>`);
      }
      if (show("filterAbdc") && (qc.a || 0) > 0) {
        const isActive = activeFilter === "a";
        filterBadgeCount += 1;
        filterParts.push(`<span class="su-stat-badge su-badge su-abdc ${isActive ? 'su-filter-active' : ''}" data-filter="a" title="Click to filter by A-ranked papers"><span class="su-stat-label">ABDC:</span> <strong>${qc.a}</strong></span>`);
      }
      if (show("filterVhb") && (qc.vhb || 0) > 0) {
        const isActive = activeFilter === "vhb";
        filterBadgeCount += 1;
        filterParts.push(`<span class="su-stat-badge su-badge su-vhb ${isActive ? 'su-filter-active' : ''}" data-filter="vhb" title="Click to filter by VHB-ranked papers"><span class="su-stat-label">VHB:</span> <strong>${qc.vhb}</strong></span>`);
      }
      if (show("filterFt50") && (qc.ft50 || 0) > 0) {
        const isActive = activeFilter === "ft50";
        filterBadgeCount += 1;
        filterParts.push(`<span class="su-stat-badge su-badge su-ft50 ${isActive ? 'su-filter-active' : ''}" data-filter="ft50" title="Click to filter by FT50 papers"><span class="su-stat-label">FT50:</span> <strong>${qc.ft50}</strong></span>`);
      }
      if (show("filterUtd24") && (qc.utd24 || 0) > 0) {
        const isActive = activeFilter === "utd24";
        filterBadgeCount += 1;
        filterParts.push(`<span class="su-stat-badge su-badge su-utd24 ${isActive ? 'su-filter-active' : ''}" data-filter="utd24" title="Click to filter by UTD24 papers"><span class="su-stat-label">UTD24:</span> <strong>${qc.utd24}</strong></span>`);
      }
      if (show("filterAbs4star") && (qc.abs4star || 0) > 0) {
        const isActive = activeFilter === "abs4star";
        filterBadgeCount += 1;
        filterParts.push(`<span class="su-stat-badge su-badge su-abs4star ${isActive ? 'su-filter-active' : ''}" data-filter="abs4star" title="Click to filter by ABS 4* papers"><span class="su-stat-label">ABS 4*:</span> <strong>${qc.abs4star}</strong></span>`);
      }
      if (show("filterCore")) {
        const coreAStar = (qc.core?.["A*"] || 0) + (qc.core?.["A"] || 0);
        if (coreAStar > 0) {
          const isActive = activeFilter === "core";
          filterBadgeCount += 1;
          filterParts.push(`<span class="su-stat-badge su-badge su-core ${isActive ? 'su-filter-active' : ''}" data-filter="core" title="Click to filter by CORE A/A*-ranked papers"><span class="su-stat-label">CORE A/A*:</span> <strong>${coreAStar}</strong></span>`);
        }
      }
      if (activeFilter && show("filterClear")) {
        filterParts.push(`<span class="su-stat-badge su-badge" style="cursor: pointer; opacity: 0.7;" data-filter="clear" title="Click to clear filter">Clear filter</span>`);
      }
      if (filterParts.length) groups.push(filterParts);
    }
    const sortParts = [];
    if (show("sortToggle") && (window.suState?.authorFeatureToggles?.velocityBadge !== false)) {
      const sortByVelocity = !!window.suAuthorSortByVelocity;
      sortParts.push(`<span id="su-sort-toggle" class="su-stat-badge su-badge" data-sort-toggle="1" title="Toggle sort by citations per year">${sortByVelocity ? "Sort: citations/yr ✓" : "Sort by citations/yr"}</span>`);
    }
    if (sortParts.length) groups.push(sortParts);
    const viewParts = [];
    if (show("positionFilters")) {
      const posFilter = window.suAuthorPositionFilter || "all";
      const posOptions = [
        { value: "all", label: "All" },
        { value: "first", label: "1st only" },
        { value: "last", label: "Last only" },
        { value: "middle", label: "Middle only" },
        { value: "first+last", label: "1st+Last" },
        { value: "first+middle+last", label: "1st+Mid+Last" }
      ];
      viewParts.push('<span class="su-stat-item"><span class="su-stat-label">View:</span></span>');
      for (const opt of posOptions) {
        const active = posFilter === opt.value ? " su-filter-active" : "";
        viewParts.push(`<span class="su-stat-badge su-badge su-position-filter${active}" data-position-filter="${opt.value}" title="Show stats for ${opt.label}">${opt.label}</span>`);
      }
    }
    if (viewParts.length) groups.push(viewParts);
    const statsParts = [];
    if (show("papers") && (stats.totalPublications || 0) > 0) {
      statsParts.push(`<span class="su-stat-item"><span class="su-stat-label">Papers:</span> <strong>${stats.totalPublications}</strong></span>`);
    }
    if (show("citations") && (stats.totalCitations || 0) > 0) {
      statsParts.push(`<span class="su-stat-item"><span class="su-stat-label">Citations:</span> <strong>${stats.totalCitations}</strong></span>`);
    }
    if (show("firstAuthor") && (stats.firstAuthor || 0) > 0) {
      statsParts.push(`<span class="su-stat-item"><span class="su-stat-label">1st Author:</span> <strong>${stats.firstAuthor}</strong></span>`);
    }
    if (show("firstAuthorCites") && (stats.firstAuthorCitations || 0) > 0) {
      statsParts.push(`<span class="su-stat-item"><span class="su-stat-label">1st Author Cites:</span> <strong>${stats.firstAuthorCitations}</strong></span>`);
    }
    if (show("solo") && (stats.soloAuthored || 0) > 0) {
      statsParts.push(`<span class="su-stat-item"><span class="su-stat-label">Solo:</span> <strong>${stats.soloAuthored}</strong></span>`);
    }
    if (show("soloCites") && (stats.soloCitations || 0) > 0) {
      statsParts.push(`<span class="su-stat-item"><span class="su-stat-label">Solo Cites:</span> <strong>${stats.soloCitations}</strong></span>`);
    }
    const metricsItems = [];
    if ((stats.hIndex || 0) > 0) {
      const tip = getAuthorStatTooltipHtml("hindex", stats);
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="hindex"><span class="su-stat-label">h-index:</span> <strong>${stats.hIndex}</strong><span class="su-author-stat-tooltip">${tip}</span></span>`);
    }
    if (stats.mIndex != null && stats.mIndex > 0) {
      const mDisplay = stats.mIndex >= 10 ? Math.round(stats.mIndex) : (stats.mIndex % 1 === 0 ? stats.mIndex : stats.mIndex.toFixed(2));
      const tip = getAuthorStatTooltipHtml("mindex", stats);
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="mindex"><span class="su-stat-label">m-index:</span> <strong>${mDisplay}</strong><span class="su-author-stat-tooltip">${tip}</span></span>`);
    }
    if (stats.lIndex != null && stats.lIndex >= 0) {
      const lDisplay = stats.lIndex >= 10 ? Math.round(stats.lIndex) : (stats.lIndex % 1 === 0 ? stats.lIndex : stats.lIndex.toFixed(2));
      const tip = getAuthorStatTooltipHtml("lindex", stats);
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="lindex"><span class="su-stat-label">L-index:</span> <strong>${lDisplay}</strong><span class="su-author-stat-tooltip">${tip}</span></span>`);
    }
    if (stats.eigenfactorStyle != null && stats.eigenfactorStyle > 0) {
      const efDisplay = stats.eigenfactorStyle >= 1000 ? Math.round(stats.eigenfactorStyle) : (stats.eigenfactorStyle % 1 === 0 ? stats.eigenfactorStyle : stats.eigenfactorStyle.toFixed(2));
      const tip = getAuthorStatTooltipHtml("eigenfactor", stats);
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="eigenfactor"><span class="su-stat-label">EF-style:</span> <strong>${efDisplay}</strong><span class="su-author-stat-tooltip">${tip}</span></span>`);
    }
    if (stats.gIndex != null && stats.gIndex > 0) {
      const tip = getAuthorStatTooltipHtml("gindex", stats);
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="gindex"><span class="su-stat-label">g-index:</span> <strong>${stats.gIndex}</strong><span class="su-author-stat-tooltip">${tip}</span></span>`);
    }
    if (stats.careerAge != null && stats.careerAge >= 0) {
      const tip = getAuthorStatTooltipHtml("careerAge", stats);
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="careerAge"><span class="su-stat-label">Career age:</span> <strong>${stats.careerAge}</strong> yr<span class="su-author-stat-tooltip">${tip}</span></span>`);
    }
    if (stats.avgTeamSize != null && stats.avgTeamSize > 0) {
      const tip = getAuthorStatTooltipHtml("avgTeamSize", stats);
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="avgTeamSize"><span class="su-stat-label">Avg team size:</span> <strong>${stats.avgTeamSize}</strong><span class="su-author-stat-tooltip">${tip}</span></span>`);
    }
    if (stats.citationGini != null && stats.citationGini >= 0) {
      const tip = getAuthorStatTooltipHtml("gini", stats);
      const giniDisplay = stats.citationGini % 1 === 0 ? stats.citationGini : stats.citationGini.toFixed(2);
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="gini"><span class="su-stat-label">Citation Gini:</span> <strong>${giniDisplay}</strong><span class="su-author-stat-tooltip">${tip}</span></span>`);
    }
    if (stats.citationHalfLifeYear != null) {
      const tip = getAuthorStatTooltipHtml("citationHalfLife", stats);
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="citationHalfLife"><span class="su-stat-label">Citation half-life:</span> <strong>${stats.citationHalfLifeYear}</strong><span class="su-author-stat-tooltip">${tip}</span></span>`);
    }
    if (stats.eIndex != null && stats.eIndex > 0) {
      const tip = getAuthorStatTooltipHtml("eindex", stats);
      const eDisplay = stats.eIndex >= 10 ? Math.round(stats.eIndex) : (stats.eIndex % 1 === 0 ? stats.eIndex : stats.eIndex.toFixed(2));
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="eindex"><span class="su-stat-label">e-index:</span> <strong>${eDisplay}</strong><span class="su-author-stat-tooltip">${tip}</span></span>`);
    }
    if (stats.hCoreShare != null && stats.hCoreShare >= 0) {
      const tip = getAuthorStatTooltipHtml("hCoreShare", stats);
      const pct = Math.round(stats.hCoreShare * 1000) / 10;
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="hCoreShare"><span class="su-stat-label">h-core share:</span> <strong>${pct}%</strong><span class="su-author-stat-tooltip">${tip}</span></span>`);
    }
    const selfCiteState = window.__suSelfCiteState || { key: null, loading: false, data: null };
    const selfData = selfCiteState.data;
    if (selfCiteState.loading) {
      const tip = "Estimating self-citation rate using OpenAlex for the top cited works.";
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="selfcite"><span class="su-stat-label">Self-cite (est.):</span> <strong>…</strong><span class="su-author-stat-tooltip">${tip}</span></span>`);
      metricsItems.push(`<span class="su-stat-item"><button type="button" class="su-metrics-mini-btn" data-selfcite-refresh="1">Refresh self-cite</button></span>`);
    } else if (selfData && selfData.status === "success") {
      const pct = Math.round(selfData.rate * 1000) / 10;
      const tip = `Definition: a self-citation is when a citing work shares any author with the cited work.<br><br>Method: match the author to OpenAlex, take the top ${selfData.sampleWorks} most-cited works, then compute self-citations among citing works.<br><br>Data source: ${selfData.source}.`;
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="selfcite"><span class="su-stat-label">Self-cite (est.):</span> <strong>${pct}%</strong><span class="su-author-stat-tooltip">${tip}</span></span>`);
      metricsItems.push(`<span class="su-stat-item"><button type="button" class="su-metrics-mini-btn" data-selfcite-refresh="1">Refresh self-cite</button></span>`);
    } else if (selfData && selfData.status === "error") {
      const tip = escapeHtml(selfData.message || "Unavailable");
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="selfcite"><span class="su-stat-label">Self-cite (est.):</span> <strong>—</strong><span class="su-author-stat-tooltip">${tip}</span></span>`);
      metricsItems.push(`<span class="su-stat-item"><button type="button" class="su-metrics-mini-btn" data-selfcite-refresh="1">Retry self-cite</button></span>`);
    }
    if (stats.medianCitations != null && stats.medianCitations >= 0) {
      const tip = getAuthorStatTooltipHtml("medianCitations", stats);
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="medianCitations"><span class="su-stat-label">Median cites/paper:</span> <strong>${stats.medianCitations}</strong><span class="su-author-stat-tooltip">${tip}</span></span>`);
    }
    if (stats.meanCitations != null && stats.meanCitations >= 0) {
      const tip = getAuthorStatTooltipHtml("meanCitations", stats);
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="meanCitations"><span class="su-stat-label">Mean cites/paper:</span> <strong>${stats.meanCitations}</strong><span class="su-author-stat-tooltip">${tip}</span></span>`);
    }
    if (stats.consistencyIndex != null && stats.consistencyIndex >= 0) {
      const tip = getAuthorStatTooltipHtml("consistencyIndex", stats);
      const cvDisplay = stats.consistencyIndex % 1 === 0 ? stats.consistencyIndex : stats.consistencyIndex.toFixed(2);
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="consistencyIndex"><span class="su-stat-label">Consistency (CV):</span> <strong>${cvDisplay}</strong><span class="su-author-stat-tooltip">${tip}</span></span>`);
    }
    if (stats.flpIndex != null && stats.flpIndex >= 0) {
      const fPct = stats.firstAuthorPct != null ? stats.firstAuthorPct : 0;
      const tip = `FLP = N × (F%)²<br>N = ${stats.totalPublications || 0}<br>F% = ${fPct.toFixed(2)}`;
      const flpDisplay = stats.flpIndex % 1 === 0 ? stats.flpIndex : stats.flpIndex.toFixed(2);
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="flpIndex"><span class="su-stat-label">FLP Index:</span> <strong>${flpDisplay}</strong><span class="su-author-stat-tooltip">${tip}</span></span>`);
    }
    const isPaidUser = !!cachedEntitlement?.paid;
    {
      const loading = stats.pIndexStatus === "loading";
      const done = stats.pIndexStatus === "done";
      const fmtPct = (v) => v == null ? "—" : (v % 1 === 0 ? v + "%" : v.toFixed(1) + "%");
      // p-index (PI) — Pro (Scholar Utility Belt Pro)
      if (isPaidUser) {
        const pTip = getAuthorStatTooltipHtml("pIndex", stats);
        if (done && stats.pIndex != null) {
          metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="pIndex"><span class="su-stat-label">p-index:</span> <strong>${fmtPct(stats.pIndex)}</strong><span class="su-author-stat-tooltip">${pTip}</span></span>`);
        } else {
          metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="pIndex"><span class="su-stat-label">p-index:</span> <strong>${loading ? "…" : "—"}</strong><span class="su-author-stat-tooltip">${pTip}</span></span>`);
        }
      }
      // OWPI (authorship-weighted p-index)
      if (done && stats.owpiIndex != null) {
        const owTip = getAuthorStatTooltipHtml("owpiIndex", stats);
        metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="owpiIndex"><span class="su-stat-label">OWPI:</span> <strong>${fmtPct(stats.owpiIndex)}</strong><span class="su-author-stat-tooltip">${owTip}</span></span>`);
      }
      // FWCI (mean + median) — Pro (Scholar Utility Belt Pro)
      if (isPaidUser && done && stats.fwci != null) {
        const fTip = getAuthorStatTooltipHtml("fwci", stats);
        const med = stats.fwciMedian != null ? ` / ${stats.fwciMedian.toFixed(2)} med` : "";
        metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="fwci"><span class="su-stat-label">FWCI:</span> <strong>${stats.fwci.toFixed(2)}${med}</strong><span class="su-author-stat-tooltip">${fTip}</span></span>`);
      }
      // Top-10% papers share
      if (done && stats.top10Share != null) {
        const tTip = getAuthorStatTooltipHtml("top10Share", stats);
        metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="top10Share"><span class="su-stat-label">Top-10% papers:</span> <strong>${stats.top10Share}% of ${stats.top10Assessed}</strong><span class="su-author-stat-tooltip">${tTip}</span></span>`);
      }
      // Open access share
      if (done && stats.oaBreakdown) {
        const oTip = getAuthorStatTooltipHtml("oaShare", stats);
        metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="oaShare"><span class="su-stat-label">Open access:</span> <strong>${stats.oaBreakdown.openPct}%</strong><span class="su-author-stat-tooltip">${oTip}</span></span>`);
      }
    }
    if (stats.h5Index != null) {
      const h5Tip = getAuthorStatTooltipHtml("h5Index", stats);
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="h5Index"><span class="su-stat-label">h5 (5 yr):</span> <strong>${stats.h5Index}</strong><span class="su-author-stat-tooltip">${h5Tip}</span></span>`);
    }
    if (isPaidUser && stats.influentialCitations != null) {
      const iTip = getAuthorStatTooltipHtml("influential", stats);
      const rate = stats.influentialRate != null ? ` (${stats.influentialRate}%)` : "";
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="influential"><span class="su-stat-label">Influential cites:</span> <strong>${stats.influentialCitations}${rate}</strong><span class="su-author-stat-tooltip">${iTip}</span></span>`);
    }
    if (isPaidUser && stats.rcrMean != null) {
      const rTip = getAuthorStatTooltipHtml("rcr", stats);
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="rcr"><span class="su-stat-label">RCR (mean):</span> <strong>${stats.rcrMean}</strong><span class="su-author-stat-tooltip">${rTip}</span></span>`);
    }
    if (stats.hIndexGrowth != null) {
      const tip = getAuthorStatTooltipHtml("hIndexGrowth", stats);
      const sign = stats.hIndexGrowth >= 0 ? "+" : "";
      metricsItems.push(`<span class="${CLS_METRIC}" data-stat-tooltip="hIndexGrowth"><span class="su-stat-label">Δh (12 mo):</span> <strong>${sign}${stats.hIndexGrowth}</strong><span class="su-author-stat-tooltip">${tip}</span></span>`);
    }
    const metricsDropdownHtml =
      metricsItems.length > 0
        ? `<span class="su-stat-item su-metrics-dropdown">
        <button type="button" class="su-metrics-trigger" aria-expanded="false" aria-haspopup="true">Metrics (${metricsItems.length}) ▼</button>
        <div class="su-metrics-panel" role="menu"><div class="su-metrics-panel-scroll">${metricsItems.join("")}</div></div>
      </span>`
        : "";
    const topDecileUnavailable = !!window.suTopDecile && !window.suTopDecile.works;
    const panelsDropdownHtml = `<span class="su-stat-item su-metrics-dropdown su-panels-dropdown su-view-settings-dropdown">
        <button type="button" class="su-metrics-trigger su-view-settings-trigger" aria-expanded="false" aria-haspopup="true">View Settings ▼</button>
        <div class="su-metrics-panel" role="menu">
          <div class="su-metrics-panel-scroll">
            <label class="su-panel-toggle">
              <input type="checkbox" data-panel-toggle="citedBy" ${featureToggles.citedBy !== false ? "checked" : ""} />
              Enhanced cited‑by table
            </label>
            <label class="su-panel-toggle">
              <input type="checkbox" data-panel-toggle="coauthors" ${featureToggles.coauthors !== false ? "checked" : ""} />
              Co‑author insights
            </label>
            <label class="su-panel-toggle">
              <input type="checkbox" data-panel-toggle="graph" ${featureToggles.graph !== false ? "checked" : ""} />
              Citation Atlas
            </label>
            <label class="su-panel-toggle">
              <input type="checkbox" data-panel-toggle="velocityBadge" ${featureToggles.velocityBadge !== false ? "checked" : ""} />
              Citations/yr badges
            </label>
            <label class="su-panel-toggle">
              <input type="checkbox" data-panel-toggle="venues" ${featureToggles.venues !== false ? "checked" : ""} />
              Top venues
            </label>
            <label class="su-panel-toggle">
              <input type="checkbox" data-panel-toggle="citationBands" ${featureToggles.citationBands !== false ? "checked" : ""} />
              Citation bands
            </label>
            <label class="su-panel-toggle">
              <input type="checkbox" data-panel-toggle="topics" ${featureToggles.topics !== false ? "checked" : ""} />
              Topics
            </label>
            <label class="su-panel-toggle">
              <input type="checkbox" data-panel-toggle="filterBadges" ${featureToggles.filterBadges !== false ? "checked" : ""} />
              Badge filters
            </label>
            <label class="su-panel-toggle">
              <input type="checkbox" data-panel-toggle="researchIntel" ${featureToggles.researchIntel !== false ? "checked" : ""} />
              Research intelligence
            </label>
            <label class="su-panel-toggle"${topDecileUnavailable ? ` title="No single OpenAlex author matches this profile, or OpenAlex did not answer."` : ""}>
              <input type="checkbox" data-top-decile-toggle ${window.suState?.settings?.showTopDecileLabels ? "checked" : ""} ${topDecileUnavailable ? "disabled" : ""} />
              Top 10% labels${topDecileUnavailable ? " (not available here)" : ""}
            </label>
          </div>
        </div>
      </span>`;
    // Co-author stats
    if (show("coauthors") && (stats.uniqueCoAuthors || 0) > 0) {
      statsParts.push(`<span class="su-stat-item"><span class="su-stat-label">Co-authors:</span> <strong>${stats.uniqueCoAuthors}</strong></span>`);
    }
    // Collaboration shape: % solo / % first / % middle / % last
    if (show("collabShape") && (stats.totalPublications || 0) > 0) {
      const total = stats.totalPublications || 1;
      // Exclusive buckets (sole, first but not sole, last but not first, other), so the four parts add up to 100%.
      const shape = stats.__shape || { solo: 0, first: 0, last: 0, middle: 0 };
      const soloPct = Math.round((shape.solo / total) * 100);
      const firstPct = Math.round((shape.first / total) * 100);
      let middlePct = Math.round((shape.middle / total) * 100);
      let lastPct = Math.round((shape.last / total) * 100);
      const sumPct = soloPct + firstPct + middlePct + lastPct;
      if (sumPct !== 100) lastPct = Math.max(0, lastPct + (100 - sumPct));
      statsParts.push(`
        <span class="su-stat-item su-collab-shape" title="Collaboration shape: % solo, % first-author, % middle-author">
          <span class="su-stat-label">Collab:</span>
          <span class="su-collab-legend">${soloPct}% solo · ${firstPct}% first · ${middlePct}% middle · ${lastPct}% last</span>
        </span>
      `);
    }
    if (show("drift") && stats.authorshipDrift) {
      statsParts.push(`
        <span class="su-stat-item su-stat-item-with-tooltip" data-stat-tooltip="1">
          <span class="su-stat-label">Drift:</span>
          <strong>${stats.authorshipDrift.label}</strong>
          <span class="su-author-stat-tooltip">
            <div class="su-tooltip-title">Authorship drift</div>
            <div>Compares early vs. late publications to see how your role mix changes over time.</div>
            <div>We split your papers in half by year (early vs. late) and compute the share of roles: solo, first, middle, last.</div>
            <div><strong>Drift</strong> reports the dominant role in each half (e.g., “first → middle”), or “stable” if there’s no meaningful shift.</div>
            <div class="su-tooltip-muted">${stats.authorshipDrift.detail}</div>
          </span>
        </span>
      `);
    }
    if (statsParts.length) groups.push(statsParts);
    const hasFilterBadges = filterBadgeCount > 0;
    for (const group of groups) {
      if (!group.length) continue;
      if (parts.length > 0) parts.push('<span class="su-stat-separator">|</span>');
      parts.push(...group);
    }
    // Close the stats row and add co-author table
    if (parts.length > 0) {
      statsContainer.style.display = "block";
      const coStats = Array.isArray(stats.coAuthorStats) ? stats.coAuthorStats : [];
      const coSort = window.suCoauthorSort || { key: "count", dir: "desc" };
      window.suCoauthorSort = coSort;
      const sortKey = coSort.key || "count";
      const sortDir = coSort.dir === "asc" ? "asc" : "desc";
      const sortedCo = coStats.slice().sort((a, b) => {
        if (sortKey === "name") {
          const cmp = String(a?.name || "").localeCompare(String(b?.name || ""));
          return sortDir === "asc" ? cmp : -cmp;
        }
        const va = Number(a?.[sortKey]) || 0;
        const vb = Number(b?.[sortKey]) || 0;
        if (va === vb) return String(a?.name || "").localeCompare(String(b?.name || ""));
        return sortDir === "asc" ? va - vb : vb - va;
      });
      const coauthorDisplayLimit = 10;
      const topCoAuthors = sortedCo.slice(0, coauthorDisplayLimit);
      const sortArrow = (k) => (sortKey === k ? (sortDir === "asc" ? " ▲" : " ▼") : "");
      const topics = Array.isArray(stats.topTitleTokens) ? stats.topTitleTokens.slice(0, 10) : [];
      const maxTopicCount = topics.length ? Math.max(...topics.map((t) => Number(t.count) || 1)) : 1;
      const activeTopicList = normalizeTopicFilters(window.suAuthorTitleFilters || window.suAuthorTitleFilter);
      const activeTopicSet = new Set(activeTopicList);
      const topicHtml = featureToggles.topics !== false && topics.length
        ? `<div class="su-topic-tags"><span class="su-topic-label">Topics:</span>${topics.map((t) => {
            const count = Number(t.count) || 1;
            const weight = maxTopicCount ? count / maxTopicCount : 1;
            const opacity = Math.max(0.6, Math.min(1, 0.6 + weight * 0.4));
            const display = escapeHtml(t.display || t.token || "");
            const token = String(t.token || "").toLowerCase();
            const isActive = activeTopicSet.has(token);
            const title = `${count} title${count === 1 ? "" : "s"} · click to filter`;
            return `<span class="su-topic-tag${isActive ? " su-topic-tag-active" : ""}" data-topic-filter="1" data-topic-token="${escapeHtml(token)}" style="opacity:${opacity.toFixed(2)}" title="${title}">${display}</span>`;
          }).join("")}${activeTopicList.length ? `<span class="su-topic-tag su-topic-tag-clear" data-topic-clear="1" title="Clear topic filters">Clear</span>` : ""}</div>`
        : "";
      const topVenues = Array.isArray(stats.topVenues) ? stats.topVenues.slice(0, 3) : [];
      const activeVenue = String(window.suAuthorVenueFilter || "").trim().toLowerCase();
      const topVenueHtml = topVenues.length
        ? `<div class="su-top-venues"><span class="su-top-venues-label">Top venues:</span>${topVenues.map(v => {
            const label = normalizeVenueDisplay(String(v.venue || "").trim());
            const count = Number(v.count) || 0;
            const key = String(v.key || label.toLowerCase());
            const isActive = activeVenue && key === activeVenue;
            const display = `${label} (${count})`;
            return `<span class="su-top-venue-chip${isActive ? " su-top-venue-chip-active" : ""}" data-venue-filter="${escapeHtml(key)}" title="${escapeHtml(display)}"><span class="su-top-venue-text">${escapeHtml(display)}</span></span>`;
          }).join("")}${activeVenue ? `<span class="su-top-venue-chip su-top-venue-chip-clear" data-venue-filter="" title="Clear venue filter"><span class="su-top-venue-text">Clear</span></span>` : ""}</div>`
        : "";
      const selfCiteHtml = "";
      const popReportBtn = showResearchIntel
        ? `<button type="button" class="su-compare-authors-btn" data-pop-report="1">PoP report</button>`
        : "";
      const profileExportHtml = `<div class="su-profile-export" role="group" aria-label="Export the publications shown">
          <span class="su-profile-export-label">Export shown:</span>
          <label class="su-profile-export-year">From <input type="number" class="su-profile-export-input" inputmode="numeric" min="1000" max="9999" placeholder="any" data-profile-export-year="from" value="${escapeHtml(String(window.suExportYearFrom || ""))}" /></label>
          <label class="su-profile-export-year">To <input type="number" class="su-profile-export-input" inputmode="numeric" min="1000" max="9999" placeholder="any" data-profile-export-year="to" value="${escapeHtml(String(window.suExportYearTo || ""))}" /></label>
          <button type="button" class="su-compare-authors-btn" data-profile-export="bibtex" title="Download the publications shown on this profile as a BibTeX file">BibTeX</button>
          <button type="button" class="su-compare-authors-btn" data-profile-export="csv" title="Download the publications shown on this profile as a CSV file">CSV</button>
          <span class="su-profile-export-status" role="status" aria-live="polite"></span>
        </div>`;
      const tenureBtn = `<button type="button" class="su-compare-authors-btn" data-tenure-packet="1" title="Build a report on this profile for a tenure, promotion, grant or job file">Profile report</button>`;
      const activeCoauthor = String(window.suAuthorCoauthorFilter || "").trim();
      const coauthorInsights = window.suState?.authorFeatureToggles?.coauthors !== false;
      const coauthorQuery = coauthorInsights ? String(window.suCoauthorQuery || "") : "";
      const activeSortKey = window.suCoauthorSort?.key || "count";
      const coauthorsHtml = coauthorInsights && topCoAuthors.length > 0 ? `
        <div class="su-coauthors-table">
          <div class="su-coauthors-header">Top Collaborators</div>
          ${coauthorInsights ? `<div class="su-coauthors-controls">
            <input type="search" id="su-coauthor-search" class="su-coauthor-search" placeholder="Search co-authors" value="${escapeHtml(coauthorQuery)}" />
            <div class="su-coauthor-sort-row">
              ${[
                { key: "score", label: "Rank" },
                { key: "count", label: "Papers" },
                { key: "citations", label: "Cites" },
                { key: "recent", label: "Recent" }
              ].map((opt) => {
                const active = activeSortKey === opt.key ? " su-coauthor-sort-active" : "";
                return `<button type="button" class="su-coauthor-sort-chip${active}" data-coauthor-sort="${opt.key}">${opt.label}</button>`;
              }).join("")}
            </div>
          </div>` : ""}
          <table class="su-coauthors-table-inner">
          <colgroup>
            <col class="su-co-col-rank" />
            <col class="su-co-col-author" />
            <col class="su-co-col-papers" />
            <col class="su-co-col-cites" />
            <col class="su-co-col-h" />
          </colgroup>
          <thead>
            <tr>
              <th class="su-coauthor-rank"></th>
              <th class="su-coauthor-name" data-coauthor-sort="name" data-coauthor-label="Co-Author">Co-Author${sortArrow("name")}</th>
              <th class="su-coauthor-metric" data-coauthor-sort="count" data-coauthor-label="Co-Papers">Co-Papers${sortArrow("count")}</th>
              <th class="su-coauthor-metric" data-coauthor-sort="citations" data-coauthor-label="Co-Cites">Co-Cites${sortArrow("citations")}</th>
              <th class="su-coauthor-metric" data-coauthor-sort="hIndex" data-coauthor-label="Co-h">Co-h${sortArrow("hIndex")}</th>
            </tr>
          </thead>
          <tbody>
            ${topCoAuthors.map((coAuthor, idx) => {
              const coKey = normalizeAuthorName(String(coAuthor?.name ?? ""));
              const isActive = activeCoauthor && coKey === activeCoauthor;
              return `
              <tr>
                <td class="su-coauthor-rank">${idx + 1}.</td>
                <td class="su-coauthor-name${isActive ? " su-coauthor-name-active" : ""}" data-coauthor-filter="${escapeHtml(coKey)}">${String(coAuthor?.name ?? "")}</td>
                <td class="su-coauthor-count"><strong>${Number(coAuthor?.count) || 0}</strong></td>
                <td class="su-coauthor-cites"><strong>${Number(coAuthor?.citations) || 0}</strong></td>
                <td class="su-coauthor-h"><strong>${Number(coAuthor?.hIndex) || 0}</strong></td>
              </tr>
            `;
            }).join("")}
          </tbody>
        </table>
        </div>
      ` : "";
      const narrativeHtml = isPaidUser && stats.totalPublications ? narrativeInnerHtml(stats) : "";
      const narrativeOpen = !!window.suNarrativeOpen;
      const narrativeBlock = isPaidUser
        ? (narrativeHtml
            ? `<div id="su-narrative" class="su-narrative${narrativeOpen ? "" : " su-narrative-hidden"}">${narrativeHtml}</div>`
            : "")
        : renderLockedFeature("narrative-cv", "The research summary, p-index, FWCI, RCR, and Influential Citations are part of Scholar Utility Belt Pro.");
      const narrativeBtn = isPaidUser && narrativeHtml
        ? `<button type="button" class="su-compare-authors-btn" data-narrative-toggle="1" title="A short research summary drafted from this profile, to edit and paste">${narrativeOpen ? "Hide summary" : "Summary"}</button>`
        : "";
      statsContainer.innerHTML = `
        ${hasFilterBadges ? '<div class="su-filter-hint">Click a badge to filter papers.</div>' : ''}
        <div class="su-stats-row">${parts.join("")}</div>
        ${topicHtml}
        <div class="su-compare-authors-row"><button type="button" class="su-compare-authors-btn" id="su-compare-authors-btn">Compare authors</button><button type="button" class="su-compare-authors-btn" data-author-export="1">Download CSV</button>${narrativeBtn}${popReportBtn}${tenureBtn}${metricsDropdownHtml}${panelsDropdownHtml}</div>
        ${profileExportHtml}
        ${narrativeBlock}
      `;
      window.suLastCoauthorsHtml = coauthorsHtml || "";
      // Restore open settings panel immediately — operates on statsContainer, not right panel
      if (window.suKeepViewSettingsOpen) {
        const dropdown = statsContainer.querySelector(".su-view-settings-dropdown");
        const trigger = dropdown?.querySelector(".su-view-settings-trigger");
        const panel = dropdown?.querySelector(".su-metrics-panel");
        if (dropdown && trigger && panel) {
          dropdown.classList.add("su-metrics-open");
          trigger.setAttribute("aria-expanded", "true");
          const rect = trigger.getBoundingClientRect();
          panel.style.left = rect.left + "px";
          panel.style.top = (rect.bottom + 4) + "px";
          requestAnimationFrame(() => {
            const pr = panel.getBoundingClientRect();
            if (pr.right > window.innerWidth - 8) {
              panel.style.left = Math.max(8, window.innerWidth - pr.width - 8) + "px";
            }
            if (pr.bottom > window.innerHeight - 8) {
              panel.style.top = Math.max(8, rect.top - pr.height - 4) + "px";
            }
          });
        }
        window.suKeepViewSettingsOpen = false;
      }
      // Defer right panel + chart enhancement (Option B): sidebar is non-critical
      // for paper-row interaction. Use requestIdleCallback so the browser renders
      // the badge/stats row first, then fills in the right column when idle.
      const _rStats = stats, _rCoauthorsHtml = coauthorsHtml;
      const _renderSidebar = () => {
        renderRightPanel(_rStats, _rCoauthorsHtml);
        applyAuthorFeatureToggles(window.suState);
        ensureCitedByChartObserver();
      };
      if (typeof requestIdleCallback === "function") {
        requestIdleCallback(_renderSidebar, { timeout: 600 });
      } else {
        setTimeout(_renderSidebar, 50);
      }
      // Self-citation estimate handled via metrics dropdown.
    } else {
      statsContainer.style.display = "none";
    }
    } catch (_) {
      statsContainer.style.display = "none";
    }
  }
  function enhanceCitedByChart() {
    const container = document.getElementById("gsc_rsb_cit");
    if (!container) return;
    const bars = Array.from(container.querySelectorAll(".gsc_g_a"));
    if (!bars.length) return;
    container.classList.add("su-citedby-enhanced");
    const theme = document.body?.getAttribute("data-su-theme") || "light";
    const isDark = theme === "dark";
    const scheme = window.suState?.citedByColorScheme || DEFAULT_CITEDBY_COLOR_SCHEME;
    ensureCitedByColorMenu(container, scheme);
    const widthScale = 1.5;
    const heights = bars.map((bar) => bar.getBoundingClientRect().height || 0);
    const maxH = Math.max(...heights, 0);
    const minH = Math.min(...heights.filter((h) => h > 0), maxH || 0);
    const getGradient = (t) => {
      const clamp = (v) => Math.max(0, Math.min(1, v));
      const mix = (a, b, x) => a + (b - a) * x;
      const tt = clamp(t);
      let hue;
      let sat = 78;
      if (scheme === "red-green") {
        hue = Math.round(120 * (1 - tt));
      } else if (scheme === "sunset") {
        hue = Math.round(45 * (1 - tt));
        sat = 80;
      } else if (scheme === "purple-teal") {
        hue = Math.round(180 + 100 * tt);
        sat = 70;
      } else if (scheme === "slate") {
        hue = 215;
        sat = 10;
      } else {
        // red-blue (default)
        hue = Math.round(210 * (1 - tt));
      }
      const baseMid = isDark ? 40 : 46;
      const lightMid = mix(baseMid + 4, baseMid - 2, tt);
      const lightTop = Math.min(isDark ? 62 : 68, lightMid + 12);
      const lightBot = Math.max(isDark ? 24 : 30, lightMid - 12);
      const top = `hsl(${hue}, ${sat}%, ${lightTop}%)`;
      const bot = `hsl(${hue}, ${sat}%, ${lightBot}%)`;
      const border = `hsl(${hue}, ${sat}%, ${Math.max(isDark ? 20 : 26, lightBot - 6)}%)`;
      return { top, bot, border };
    };
    bars.forEach((bar) => {
      if (bar.dataset.suOrigRight === undefined) {
        bar.dataset.suOrigRight = bar.style.right || "";
      }
      if (bar.dataset.suOrigLeft === undefined) {
        bar.dataset.suOrigLeft = bar.style.left || "";
      }
      if (bar.dataset.suOrigWidth === undefined) {
        bar.dataset.suOrigWidth = bar.style.width || "";
      }
      if (bar.dataset.suOrigBg === undefined) {
        bar.dataset.suOrigBg = bar.style.background || "";
      }
      if (bar.dataset.suOrigBorder === undefined) {
        bar.dataset.suOrigBorder = bar.style.borderColor || "";
      }
      bar.classList.add("su-citedby-bar");
      bar.classList.remove(
        "su-citedby-recent-1",
        "su-citedby-recent-2",
        "su-citedby-recent-3",
        "su-citedby-recent-4",
        "su-citedby-recent-5"
      );
      if (bar.dataset.suSlimScale !== String(widthScale)) {
        const style = window.getComputedStyle(bar);
        const w = parseFloat(style.width || "0") || 15;
        const newW = Math.max(12, w * widthScale);
        const styleRight = style.right;
        const styleLeft = style.left;
        const inlineRight = bar.style.right;
        const inlineLeft = bar.style.left;
        const rightDefined = inlineRight || (styleRight && styleRight !== "auto" && styleLeft === "auto");
        const leftDefined = inlineLeft || (styleLeft && styleLeft !== "auto" && styleRight === "auto");
        const canUseRight = !!rightDefined && !leftDefined;
        const canUseLeft = !!leftDefined && !canUseRight;
        if (canUseRight) {
          const rightVal = parseFloat(inlineRight || styleRight || "0");
          if (Number.isFinite(rightVal)) {
            const newRight = rightVal + (w - newW) / 2;
            bar.style.right = `${newRight}px`;
          }
        } else if (canUseLeft) {
          const leftVal = parseFloat(inlineLeft || styleLeft || "0");
          if (Number.isFinite(leftVal)) {
            const newLeft = leftVal - (w - newW) / 2;
            bar.style.left = `${newLeft}px`;
          }
        }
        bar.style.width = `${newW}px`;
        bar.dataset.suSlimScale = String(widthScale);
      }
      // Dynamic color scale: best years (tallest bars) → red, worst years → blue/green.
      const h = bar.getBoundingClientRect().height || 0;
      const t = maxH > minH ? Math.max(0, Math.min(1, (h - minH) / (maxH - minH))) : 0.5;
      const grad = getGradient(t);
      bar.style.setProperty("background", `linear-gradient(180deg, ${grad.top}, ${grad.bot})`, "important");
      bar.style.setProperty("border-color", grad.border, "important");
      bar.dataset.suTheme = isDark ? "dark" : "light";
    });
    const lastFive = bars.slice(-5);
    lastFive.forEach((bar, idx) => {
      bar.classList.add(`su-citedby-recent-${idx + 1}`);
    });
    adjustCitedByScroll(container);
  }
  function resetCitedByChart() {
    const container = document.getElementById("gsc_rsb_cit");
    if (!container) return;
    const bars = Array.from(container.querySelectorAll(".gsc_g_a"));
    bars.forEach((bar) => {
      bar.classList.remove(
        "su-citedby-bar",
        "su-citedby-recent-1",
        "su-citedby-recent-2",
        "su-citedby-recent-3",
        "su-citedby-recent-4",
        "su-citedby-recent-5"
      );
      if (bar.dataset.suOrigRight !== undefined) {
        bar.style.right = bar.dataset.suOrigRight;
      } else {
        bar.style.right = "";
      }
      if (bar.dataset.suOrigLeft !== undefined) {
        bar.style.left = bar.dataset.suOrigLeft;
      } else {
        bar.style.left = "";
      }
      if (bar.dataset.suOrigWidth !== undefined) {
        bar.style.width = bar.dataset.suOrigWidth;
      } else {
        bar.style.width = "";
      }
      if (bar.dataset.suOrigBg !== undefined) {
        bar.style.background = bar.dataset.suOrigBg;
      } else {
        bar.style.background = "";
      }
      if (bar.dataset.suOrigBorder !== undefined) {
        bar.style.borderColor = bar.dataset.suOrigBorder;
      } else {
        bar.style.borderColor = "";
      }
      delete bar.dataset.suSlimScale;
    });
    container.classList.remove("su-citedby-enhanced");
    const histWrap = container.querySelector(".gsc_md_hist_w");
    const histBody = histWrap?.querySelector(".gsc_md_hist_b");
    if (histBody) histBody.style.minWidth = "";
  }
  function resetCitedByStats() {
    const container = document.getElementById("gsc_rsb_cit");
    if (!container) return;
    const table = container.querySelector("#gsc_rsb_st");
    if (!table) return;
    table.querySelectorAll('[data-su-delta="1"]').forEach((el) => el.remove());
    table.querySelectorAll(".su-citedby-num").forEach((el) => {
      el.classList.remove("su-citedby-num", "su-citedby-delta");
    });
    table.querySelectorAll(".su-citedby-metric-badge").forEach((el) => {
      el.classList.remove("su-citedby-metric-badge");
    });
    table.classList.remove("su-citedby-table-enhanced");
  }
  function applyAuthorFeatureToggles(state) {
    const toggles = state?.authorFeatureToggles || DEFAULT_AUTHOR_FEATURE_TOGGLES;
    if (toggles.citedBy !== false) {
      enhanceCitedByChart();
      enhanceCitedByStats();
    } else {
      resetCitedByChart();
      resetCitedByStats();
    }
    updateCoauthorTable(window.suFullAuthorStats);
  }
  function enhanceCitedByStats() {
    const container = document.getElementById("gsc_rsb_cit");
    if (!container) return;
    const table = container.querySelector("#gsc_rsb_st");
    if (!table) return;
    const headerCells = table.querySelectorAll("thead th");
    const allLabelRaw = headerCells[1] ? text(headerCells[1]) : "All";
    const sinceLabelRaw = headerCells[2] ? text(headerCells[2]) : "Since";
    const allLabel = allLabelRaw?.trim() || "All";
    const sinceLabel = sinceLabelRaw?.trim() || "Since";
    const rows = Array.from(table.querySelectorAll("tbody tr"));
    if (!rows.length) return;
    const toNumber = (val) => {
      const n = parseInt(String(val || "").replace(/[^0-9]/g, ""), 10);
      return Number.isFinite(n) ? n : null;
    };
    const fmtPct = (n) => {
      if (!Number.isFinite(n)) return "—";
      const rounded = n >= 10 ? Math.round(n) : Math.round(n * 10) / 10;
      return `${rounded}%`;
    };
    const existingDeltaHeader = table.querySelector('thead th[data-su-delta="1"]');
    if (!existingDeltaHeader) {
      const deltaTh = document.createElement("th");
      deltaTh.className = "gsc_rsb_sth su-citedby-delta-head";
      deltaTh.dataset.suDelta = "1";
      deltaTh.title = `${sinceLabel} as % of ${allLabel}`;
      deltaTh.textContent = "Δ%";
      table.querySelector("thead tr")?.appendChild(deltaTh);
    }
    rows.forEach((row) => {
      const labelCell = row.querySelector(".gsc_rsb_sc1");
      if (labelCell) {
        const labelLink = labelCell.querySelector("a");
        if (labelLink) labelLink.classList.add("su-citedby-metric-badge");
      }
      const values = row.querySelectorAll(".gsc_rsb_std");
      if (values[0]) values[0].classList.add("su-citedby-num");
      if (values[1]) values[1].classList.add("su-citedby-num");
      if (row.querySelector('td[data-su-delta="1"]')) return;
      const allVal = toNumber(values[0]?.textContent);
      const sinceVal = toNumber(values[1]?.textContent);
      const ratio = allVal && sinceVal != null ? (sinceVal / allVal) * 100 : null;
      const deltaTd = document.createElement("td");
      deltaTd.className = "gsc_rsb_std su-citedby-num su-citedby-delta";
      deltaTd.dataset.suDelta = "1";
      deltaTd.textContent = fmtPct(ratio);
      row.appendChild(deltaTd);
    });
    const cards = container.querySelector("#su-citedby-cards");
    if (cards) cards.remove();
    table.classList.remove("su-citedby-hidden");
    table.removeAttribute("aria-hidden");
    table.classList.add("su-citedby-table-enhanced");
    container.classList.add("su-citedby-enhanced");
  }
  function adjustCitedByScroll(container) {
    const histWrap = container.querySelector(".gsc_md_hist_w");
    const histBody = histWrap?.querySelector(".gsc_md_hist_b");
    if (!histWrap || !histBody) return;
    const items = Array.from(histBody.querySelectorAll(".gsc_g_a, .gsc_g_t"));
    if (!items.length) return;
    const bodyRect = histBody.getBoundingClientRect();
    let maxRight = 0;
    for (const el of items) {
      const rect = el.getBoundingClientRect();
      const span = rect.right - bodyRect.left;
      if (span > maxRight) maxRight = span;
    }
    const minWidth = Math.ceil(maxRight + 16);
    if (Number.isFinite(minWidth) && minWidth > histWrap.clientWidth) {
      histBody.style.minWidth = `${minWidth}px`;
    } else {
      histBody.style.minWidth = "";
    }
  }
  function ensureCitedByColorMenu(container, activeScheme) {
    if (!container) return;
    const existing = container.querySelector(".su-citedby-color-menu");
    const scheme = activeScheme || DEFAULT_CITEDBY_COLOR_SCHEME;
    const options = [
      { value: "red-blue", label: "Red → Blue" },
      { value: "red-green", label: "Red → Green" },
      { value: "sunset", label: "Red → Gold" },
      { value: "purple-teal", label: "Purple → Teal" },
      { value: "slate", label: "Slate" }
    ];
    const menu = existing || document.createElement("div");
    if (!existing) {
      menu.className = "su-citedby-color-menu";
      menu.innerHTML = `
        <label class="su-citedby-color-label" for="su-citedby-color-select">Colors</label>
        <select id="su-citedby-color-select" class="su-citedby-color-select">
          ${options.map((opt) => `<option value="${opt.value}">${opt.label}</option>`).join("")}
        </select>
      `;
      container.appendChild(menu);
    }
    const select = menu.querySelector(".su-citedby-color-select");
    if (select) {
      if (select.value !== scheme) select.value = scheme;
      if (!select.dataset.bound) {
        select.dataset.bound = "1";
        select.addEventListener("change", async (e) => {
          const next = String(e.target.value || DEFAULT_CITEDBY_COLOR_SCHEME);
          if (window.suState) window.suState.citedByColorScheme = next;
          const scholarId = new URL(window.location.href).searchParams.get("user");
          if (scholarId) await setAuthorCitedByColorScheme(scholarId, next);
          enhanceCitedByChart();
        });
      }
    }
  }
  function ensureCitedByChartObserver() {
    if (window.__suCitedByObserver) return;
    const container = document.getElementById("gsc_rsb_cit");
    if (!container) return;
    const observer = new MutationObserver(() => {
      applyAuthorFeatureToggles(window.suState);
    });
    observer.observe(container, { childList: true, subtree: true });
    window.__suCitedByObserver = observer;
  }
  function updateCoauthorTable(stats) {
    if (!stats) return;
    const panel = document.getElementById("su-right-panel");
    if (!panel) return;
    const table = panel.querySelector(".su-coauthors-table-inner");
    if (!table) return;
    const tbody = table.querySelector("tbody");
    if (!tbody) return;
    const coStatsRaw = Array.isArray(stats.coAuthorStats) ? stats.coAuthorStats : [];
    const insightsOn = window.suState?.authorFeatureToggles?.coauthors !== false;
    const query = insightsOn ? String(window.suCoauthorQuery || "").trim().toLowerCase() : "";
    const coStats = query
      ? coStatsRaw.filter((c) => String(c?.name || "").toLowerCase().includes(query))
      : coStatsRaw.slice();
    const coSort = window.suCoauthorSort || { key: "count", dir: "desc" };
    if (!insightsOn && (coSort.key === "score" || coSort.key === "recent")) {
      coSort.key = "count";
      coSort.dir = "desc";
    }
    window.suCoauthorSort = coSort;
    const sortKey = coSort.key || "count";
    const sortDir = coSort.dir === "asc" ? "asc" : "desc";
    const currentYear = new Date().getFullYear();
    const scoreRawByKey = new Map();
    let maxScoreRaw = 1;
    if (insightsOn) {
      for (const c of coStatsRaw) {
        const count = Number(c?.count) || 0;
        const cites = Number(c?.citations) || 0;
        const lastYear = Number(c?.lastYear) || null;
        const yearsSince = lastYear ? Math.max(0, currentYear - lastYear) : 10;
        const recencyScore = Math.max(0, 10 - yearsSince);
        const raw = (count * 2) + (Math.log1p(cites) * 4) + recencyScore;
        scoreRawByKey.set(c.key, raw);
        if (raw > maxScoreRaw) maxScoreRaw = raw;
      }
    }
    const getScore = (c) => {
      if (!insightsOn) return 0;
      const raw = scoreRawByKey.get(c.key) || 0;
      return Math.round((raw / maxScoreRaw) * 100);
    };
    const sortedCo = coStats.slice().sort((a, b) => {
      if (sortKey === "name") {
        const cmp = String(a?.name || "").localeCompare(String(b?.name || ""));
        return sortDir === "asc" ? cmp : -cmp;
      }
      if (sortKey === "recent") {
        const va = Number(a?.lastYear) || 0;
        const vb = Number(b?.lastYear) || 0;
        if (va === vb) return String(a?.name || "").localeCompare(String(b?.name || ""));
        return sortDir === "asc" ? va - vb : vb - va;
      }
      if (sortKey === "score") {
        const va = getScore(a);
        const vb = getScore(b);
        if (va === vb) return String(a?.name || "").localeCompare(String(b?.name || ""));
        return sortDir === "asc" ? va - vb : vb - va;
      }
      const va = Number(a?.[sortKey]) || 0;
      const vb = Number(b?.[sortKey]) || 0;
      if (va === vb) return String(a?.name || "").localeCompare(String(b?.name || ""));
      return sortDir === "asc" ? va - vb : vb - va;
    });
    const displayLimit = insightsOn && query ? 20 : 10;
    const topCoAuthors = sortedCo.slice(0, displayLimit);
    const activeCoauthor = String(window.suAuthorCoauthorFilter || "").trim();
    const sharedCache = stats.__sharedCoauthorsCache || new Map();
    stats.__sharedCoauthorsCache = sharedCache;
    const getMentorshipBadge = (coAuthor) => {
      const count = Number(coAuthor?.positionDeltaCount) || 0;
      const sum = Number(coAuthor?.positionDeltaSum) || 0;
      if (!count) return { label: "Collaborator", cls: "su-coauthor-type-collab", avg: null };
      const avg = sum / Math.max(1, count);
      const threshold = 0.15;
      const minCount = 2;
      if (count >= minCount && Math.abs(avg) >= threshold) {
        if (avg < 0) return { label: "Mentor", cls: "su-coauthor-type-mentor", avg };
        return { label: "Mentee", cls: "su-coauthor-type-mentee", avg };
      }
      return { label: "Collaborator", cls: "su-coauthor-type-collab", avg };
    };
    const getShared = (key, limit = 2) => {
      if (!insightsOn) return [];
      const cacheKey = `${key}|${limit}`;
      if (sharedCache.has(cacheKey)) return sharedCache.get(cacheKey);
      const sets = Array.isArray(stats.__coauthorPaperSets) ? stats.__coauthorPaperSets : [];
      const counts = new Map();
      for (const set of sets) {
        if (!Array.isArray(set) || !set.includes(key)) continue;
        for (const other of set) {
          if (other === key) continue;
          counts.set(other, (counts.get(other) || 0) + 1);
        }
      }
      const sorted = Array.from(counts.entries())
        .sort((a, b) => b[1] - a[1])
        .slice(0, limit)
        .map(([k, c]) => {
          const name = stats.coAuthors?.get(k)?.name || k;
          return { key: k, name, count: c };
        });
      sharedCache.set(cacheKey, sorted);
      return sorted;
    };
    const getCoauthorLinkMap = () => {
      const map = new Map();
      const items = document.querySelectorAll(".gsc_rsb_a_desc a");
      items.forEach((a) => {
        const name = text(a).trim();
        const href = a.getAttribute("href") || "";
        if (!name || !href) return;
        map.set(normalizeAuthorName(name), href);
      });
      return map;
    };
    const getCoauthorAffiliationMap = () => {
      const map = new Map();
      const items = document.querySelectorAll(".gsc_rsb_a_desc");
      items.forEach((el) => {
        const link = el.querySelector("a");
        const name = link ? text(link).trim() : "";
        if (!name) return;
        let full = text(el).trim();
        let aff = full.replace(name, "").trim();
        aff = aff.replace(/^[-–—,]/, "").trim();
        if (aff) map.set(normalizeAuthorName(name), aff);
      });
      return map;
    };
    const coauthorLinks = getCoauthorLinkMap();
    const coauthorAffiliations = getCoauthorAffiliationMap();
    tbody.innerHTML = topCoAuthors.map((coAuthor, idx) => {
      const coKey = coAuthor.key || normalizeAuthorName(String(coAuthor?.name ?? ""));
      const isActive = activeCoauthor && coKey === activeCoauthor;
      const score = getScore(coAuthor);
      const lastYear = Number(coAuthor?.lastYear) || null;
      const firstYear = Number(coAuthor?.firstYear) || null;
      const recent = lastYear && (currentYear - lastYear <= 2);
      const relationBadge = getMentorshipBadge(coAuthor);
      const shared = getShared(coKey, 2);
      const sharedNames = shared.map((s) => String(s.name || "")).filter(Boolean);
      const sharedLabel = sharedNames.length ? `With ${sharedNames.join(", ")}` : "With —";
      const metaText = `Score ${score} · Last ${lastYear || "—"} · ${sharedLabel}`;
      const metaLine = metaText;
      const metaHtml = insightsOn ? `<div class="su-coauthor-meta-line ${recent ? "su-coauthor-recent" : ""}" title="${escapeHtml(metaLine)}">${escapeHtml(metaText)}</div>` : "";
      const roleCounts = coAuthor?.roleCounts || { solo: 0, first: 0, middle: 0, last: 0 };
      const roleLine = `Co-author roles: first ${Number(roleCounts.first) || 0}, middle ${Number(roleCounts.middle) || 0}, last ${Number(roleCounts.last) || 0}, solo ${Number(roleCounts.solo) || 0}`;
      const avgDelta = relationBadge.avg;
      const avgDeltaLabel = avgDelta == null ? null : `${avgDelta >= 0 ? "+" : ""}${avgDelta.toFixed(2)}`;
      const tooltipLines = [
        `Co-author: ${String(coAuthor?.name ?? "")}`,
        `Co-papers: ${Number(coAuthor?.count) || 0}`,
        `Co-cites: ${Number(coAuthor?.citations) || 0}`,
        `Co-h: ${Number(coAuthor?.hIndex) || 0}`,
        roleLine
      ];
      if (insightsOn) {
        if (avgDeltaLabel) {
          let direction = "near";
          if (avgDelta < -0.05) direction = "before";
          else if (avgDelta > 0.05) direction = "after";
          tooltipLines.push(`Avg position Δ: ${avgDeltaLabel} (${direction} you)`);
        }
        tooltipLines.push(`Score: ${score}`);
        tooltipLines.push(`__EQ__Score = 2×papers + 4×ln(1+cites) + max(0, 10 − years since last)`);
        tooltipLines.push(`First year: ${firstYear || "—"}`);
        tooltipLines.push(`Last year: ${lastYear || "—"}`);
        tooltipLines.push(`Shared with: ${sharedNames.length ? sharedNames.join(", ") : "—"}`);
      }
      const affiliation = coauthorAffiliations.get(coKey) || "";
      if (affiliation) tooltipLines.push(`Affiliation: ${affiliation}`);
      const rorKey = affiliation ? makeExternalKey("ror", affiliation) : null;
      const rorEntry = rorKey ? getExternalSignalEntry(rorKey, "ror") : null;
      if (insightsOn && affiliation && !rorEntry) enqueueExternalSignalFetch(rorKey, "ror", fetchRorSignal, affiliation);
      const ror = rorEntry?.data || null;
      if (ror?.name) {
        const country = ror.country ? ` (${ror.country})` : "";
        tooltipLines.push(`ROR: ${ror.name}${country}`);
      }
      const dblpKey = makeExternalKey("dblp", String(coAuthor?.name || ""));
      const dblpEntry = dblpKey ? getExternalSignalEntry(dblpKey, "dblp") : null;
      if (insightsOn && dblpKey && !dblpEntry) enqueueExternalSignalFetch(dblpKey, "dblp", fetchDblpAuthorSignal, String(coAuthor?.name || ""));
      const dblp = dblpEntry?.data || null;
      if (dblp?.url) {
        tooltipLines.push(`DBLP: ${dblp.url}`);
        const dblpCountEntry = getExternalSignalEntry(dblpKey, "dblp_sparql");
        if (insightsOn && !dblpCountEntry) enqueueExternalSignalFetch(dblpKey, "dblp_sparql", fetchDblpSparqlSignal, dblp.url);
        const dblpCount = dblpCountEntry?.data?.count;
        if (Number.isFinite(dblpCount) && dblpCount > 0) {
          tooltipLines.push(`DBLP pubs: ${dblpCount}`);
        }
      }
      const tooltipRaw = tooltipLines.join("\n");
      const tooltipAttr = escapeHtml(tooltipRaw).replace(/\n/g, "&#10;");
      const link = coauthorLinks.get(coKey);
      const safeName = escapeHtml(String(coAuthor?.name ?? ""));
      const nameHtml = safeHref(link)
        ? `<a class="su-coauthor-link" href="${escapeHtml(safeHref(link))}" target="_blank" rel="noopener" title="${tooltipAttr}">${safeName}</a>`
        : safeName;
      return `
              <tr class="su-coauthor-row" data-coauthor-tooltip="${tooltipAttr}">
                <td class="su-coauthor-rank">${idx + 1}.</td>
                <td class="su-coauthor-name${isActive ? " su-coauthor-name-active" : ""}" data-coauthor-filter="${escapeHtml(coKey)}" data-coauthor-tooltip="${tooltipAttr}" title="${tooltipAttr}">
                  <div class="su-coauthor-name-text" title="${tooltipAttr}">${nameHtml}</div>
                  ${metaHtml}
                </td>
                <td class="su-coauthor-count"><strong>${Number(coAuthor?.count) || 0}</strong></td>
                <td class="su-coauthor-cites"><strong>${Number(coAuthor?.citations) || 0}</strong></td>
                <td class="su-coauthor-h"><strong>${Number(coAuthor?.hIndex) || 0}</strong></td>
              </tr>
      `;
    }).join("");
    table.querySelectorAll("th[data-coauthor-sort]").forEach((th) => {
      const label = th.dataset.coauthorLabel || String(th.textContent || "").replace(/[▲▼]/g, "").trim();
      th.dataset.coauthorLabel = label;
      const key = String(th.dataset.coauthorSort || "").trim();
      const arrow = key && key === sortKey ? (sortDir === "asc" ? " ▲" : " ▼") : "";
      th.textContent = `${label}${arrow}`;
    });
    if (insightsOn) {
      panel.querySelectorAll(".su-coauthor-sort-chip").forEach((btn) => {
        const key = String(btn.dataset.coauthorSort || "");
        btn.classList.toggle("su-coauthor-sort-active", key === sortKey);
      });
      const searchInput = panel.querySelector("#su-coauthor-search");
      if (searchInput && searchInput.value !== String(window.suCoauthorQuery || "")) {
        searchInput.value = String(window.suCoauthorQuery || "");
      }
    }
  }
  function renderRightPanel(stats, coauthorsHtml) {
    const sidebar = document.querySelector(".gsc_rsb") || document.getElementById("gsc_rsb");
    if (!sidebar) return;
    let container = document.getElementById("su-right-panel");
    if (!container) {
      container = document.createElement("div");
      container.id = "su-right-panel";
      container.className = "su-right-panel";
    }
    const citedBox = document.getElementById("gsc_rsb_cit") || sidebar.querySelector("#gsc_rsb_st")?.closest(".gsc_rsb_s");
    const publicAccessBox = document.getElementById("gsc_rsb_mnd") || Array.from(sidebar.querySelectorAll(".gsc_rsb_s,div,section,table"))
      .find((el) => /public access/i.test(el.textContent || "")) || null;
    if (!container.parentElement) {
      if (citedBox) {
        citedBox.insertAdjacentElement("afterend", container);
      } else {
        sidebar.insertAdjacentElement("afterbegin", container);
      }
    }
    if (publicAccessBox) {
      publicAccessBox.remove();
    }
    const featureToggles = window.suState?.authorFeatureToggles || DEFAULT_AUTHOR_FEATURE_TOGGLES;
    const showVenues = featureToggles.venues !== false;
    const showBands = featureToggles.citationBands !== false;
    const showGraph = featureToggles.graph !== false;
    const topVenues = Array.isArray(stats.topVenues) ? stats.topVenues.slice(0, 3) : [];
    const activeVenue = String(window.suAuthorVenueFilter || "").trim().toLowerCase();
    const topVenueHtml = showVenues && topVenues.length
      ? `<div class="su-right-card">
          <div class="su-right-title">Top venues</div>
          <div class="su-right-chiplist">${topVenues.map(v => {
            const label = normalizeVenueDisplay(String(v.venue || "").trim());
            const count = Number(v.count) || 0;
            const key = String(v.key || label.toLowerCase());
            const isActive = activeVenue && key === activeVenue;
            const display = `${label} (${count})`;
            return `<span class="su-top-venue-chip${isActive ? " su-top-venue-chip-active" : ""}" data-venue-filter="${escapeHtml(key)}" title="${escapeHtml(display)}"><span class="su-top-venue-text">${escapeHtml(display)}</span></span>`;
          }).join("")}${activeVenue ? `<span class="su-top-venue-chip su-top-venue-chip-clear" data-venue-filter="" title="Clear venue filter"><span class="su-top-venue-text">Clear</span></span>` : ""}</div>
        </div>`
      : "";
    const bands = Array.isArray(stats.citationBands) ? stats.citationBands : [];
    const maxBand = bands.length ? Math.max(...bands.map((b) => b.count || 0)) : 1;
    const activeBand = window.suAuthorCitationBand || null;
    const bandsHtml = showBands && bands.length
      ? `<div class="su-right-card">
          <div class="su-right-title">Citation bands</div>
          <div class="su-right-bands">${bands.map((b) => {
            const w = maxBand ? Math.round((b.count / maxBand) * 100) : 0;
            const isActive = activeBand && activeBand.min === b.min && activeBand.max === b.max;
            return `<div class="su-right-band${isActive ? " su-right-band-active" : ""}" data-cite-band-min="${b.min}" data-cite-band-max="${Number.isFinite(b.max) ? b.max : ""}">
              <span class="su-right-band-label">${escapeHtml(b.label)}</span>
              <span class="su-right-band-bar"><span class="su-right-band-fill" style="width:${w}%"></span></span>
              <span class="su-right-band-count">${b.count}</span>
            </div>`;
          }).join("")}</div>
        </div>`
      : "";
    const graphState = window.suGraphState || null;
    const graphNodeCount = graphState?.nodes ? graphState.nodes.size : 0;
    const graphEdgeCount = graphState?.edges ? graphState.edges.length : 0;
    const graphHtml = showGraph
      ? `<div class="su-right-card su-graph-card">
          <div class="su-right-title">Citation Atlas</div>
          <div class="su-graph-card-body">
            <div class="su-graph-card-meta">${graphNodeCount ? `${graphNodeCount} nodes · ${graphEdgeCount} edges` : "Build a local citation map from your top papers."}</div>
            <div class="su-graph-card-actions">
              <button type="button" class="su-graph-btn" data-graph-open="1" title="Open the interactive citation map">Open map</button>
              <button type="button" class="${CLS_BTN_SEC}" data-graph-build="1" data-graph-build-count="10" title="Build a map from the 10 most-cited papers on this page">Build top 10</button>
            </div>
          </div>
        </div>`
      : "";
    const authorName = (window.suState?.authorVariations?.[0] || extractAuthorName() || "").trim();
    const authorVariations = window.suState?.authorVariations || (authorName ? generateAuthorNameVariations(authorName) : []);
    // The lineage dataset is large (7.6 MB compressed, about 18 MB of names to parse and index), so it is
    // not loaded on every author profile any more. The card offers a lookup and loads it on request.
    const genealogyMatch = getGenealogyMatchState();
    const lineageCard = (inner) => `<div class="su-right-card su-lineage-card">
          <div class="su-right-title">Academic lineage</div>
          <div class="su-lineage-card-body">${inner}</div>
        </div>`;
    const genealogyReady = genealogyMatch?.status === "ready" && genealogyMatch?.matchIndex != null;
    const genealogyHtml = !authorName
      ? ""
      : genealogyReady
        ? lineageCard(`
            <div class="su-lineage-card-name">${escapeHtml(genealogyMatch.matchName || authorName)}</div>
            <div class="su-lineage-card-meta">Advisor–student genealogy</div>
            <button type="button" class="su-graph-btn" data-lineage-open="1">View lineage</button>`)
        : genealogyMatch?.status === "loading"
          ? lineageCard('<div class="su-lineage-card-meta" role="status">Looking up this name…</div>')
          : genealogyMatch?.status === "unmatched"
            ? lineageCard('<div class="su-lineage-card-meta">No advisor–student record found for this name.</div>')
            : lineageCard(`
                <div class="su-lineage-card-meta">Advisor–student genealogy, from a dataset of about 900,000 researchers bundled with the extension. It loads only when you ask.</div>
                <button type="button" class="su-graph-btn" data-lineage-lookup="1">Look up lineage</button>`);
    container.innerHTML = `
      ${graphHtml}
      ${genealogyHtml}
      ${coauthorsHtml || ""}
      ${topVenueHtml}
      ${bandsHtml}
    `;
  }
  const GRAPH_MAX_NODES = 90;
  const GRAPH_MAX_EDGES = 200;
  function hashString(str) {
    let h = 0;
    const s = String(str || "");
    for (let i = 0; i < s.length; i++) {
      h = (h << 5) - h + s.charCodeAt(i);
      h |= 0;
    }
    return (h >>> 0).toString(36);
  }
  async function mapWithConcurrency(items, limit, fn) {
    const results = [];
    const queue = Array.isArray(items) ? items.slice() : [];
    let active = 0;
    return await new Promise((resolve) => {
      const next = () => {
        if (!queue.length && active === 0) return resolve(results);
        while (active < limit && queue.length) {
          const item = queue.shift();
          const idx = results.length;
          results.push(null);
          active += 1;
          Promise.resolve()
            .then(() => fn(item, idx))
            .then((res) => { results[idx] = res; })
            .catch(() => { results[idx] = null; })
            .finally(() => { active -= 1; next(); });
        }
      };
      next();
    });
  }
  function createGraphState(authorId, authorName) {
    return {
      authorId,
      authorName,
      nodes: new Map(),
      edges: [],
      edgeKeys: new Set(),
      seedIds: new Set(),
      layout: new Map(),
      selectedId: null,
      view: "papers",
      loading: false,
      lastUpdated: null,
      concepts: [],
      conceptColors: new Map(),
      recommendations: [],
      authorGraph: null,
      collections: [],
      viewTransforms: {},
      annotations: {},
      alerts: [],
      unreadCount: 0,
      monitorEnabled: false,
      lastMonitorCheck: null
    };
  }
  function serializeGraphState(graph) {
    if (!graph) return null;
    const nodes = Array.from(graph.nodes.values()).map((n) => {
      const pos = graph.layout.get(n.id);
      return { ...n, _pos: pos || null };
    });
    return {
      nodes,
      edges: graph.edges || [],
      seedIds: Array.from(graph.seedIds || []),
      selectedId: graph.selectedId || null,
      view: graph.view || "papers",
      lastUpdated: graph.lastUpdated || null,
      viewTransforms: graph.viewTransforms || {},
      annotations: graph.annotations || {}
    };
  }
  function deserializeGraphState(raw, authorId, authorName) {
    const graph = createGraphState(authorId, authorName);
    if (!raw || typeof raw !== "object") return graph;
    const nodes = Array.isArray(raw.nodes) ? raw.nodes : [];
    nodes.forEach((n) => {
      if (!n || !n.id) return;
      const pos = n._pos || null;
      const clean = { ...n };
      delete clean._pos;
      graph.nodes.set(clean.id, clean);
      if (pos && Number.isFinite(pos.x) && Number.isFinite(pos.y)) {
        graph.layout.set(clean.id, { x: pos.x, y: pos.y, vx: pos.vx || 0, vy: pos.vy || 0 });
      }
    });
    graph.edges = Array.isArray(raw.edges) ? raw.edges : [];
    graph.edgeKeys = new Set(graph.edges.map((e) => `${e.source}|${e.target}|${e.type}`));
    graph.seedIds = new Set(Array.isArray(raw.seedIds) ? raw.seedIds : []);
    graph.selectedId = raw.selectedId || null;
    graph.view = raw.view || "papers";
    graph.lastUpdated = raw.lastUpdated || null;
    graph.viewTransforms = raw.viewTransforms && typeof raw.viewTransforms === "object" ? raw.viewTransforms : {};
    graph.annotations = raw.annotations && typeof raw.annotations === "object" ? raw.annotations : {};
    return graph;
  }
  function getGraphTransform(graph, mode) {
    if (!graph.viewTransforms) graph.viewTransforms = {};
    const key = mode || "papers";
    const t = graph.viewTransforms[key];
    if (t && Number.isFinite(t.x) && Number.isFinite(t.y) && Number.isFinite(t.scale)) return t;
    const next = { x: 0, y: 0, scale: 1 };
    graph.viewTransforms[key] = next;
    return next;
  }
  function setGraphTransform(graph, mode, t) {
    if (!graph.viewTransforms) graph.viewTransforms = {};
    const key = mode || "papers";
    graph.viewTransforms[key] = {
      x: Number(t?.x) || 0,
      y: Number(t?.y) || 0,
      scale: Number(t?.scale) || 1
    };
  }
  async function ensureGraphStateForAuthor(authorId, authorName) {
    if (window.suGraphState && window.suGraphState.authorId === authorId) return window.suGraphState;
    const stored = await getAuthorGraphState(authorId);
    const graph = deserializeGraphState(stored, authorId, authorName);
    graph.collections = await getAuthorGraphCollections(authorId);
    const alerts = await getAuthorGraphAlerts(authorId);
    if (alerts) {
      graph.alerts = Array.isArray(alerts.alerts) ? alerts.alerts : [];
      graph.unreadCount = Number(alerts.unreadCount) || 0;
      graph.monitorEnabled = !!alerts.enabled;
      graph.lastMonitorCheck = alerts.lastCheck || null;
    }
    window.suGraphState = graph;
    return graph;
  }
  function graphAddNode(graph, node) {
    if (!graph || !node || !node.id) return null;
    const existing = graph.nodes.get(node.id);
    if (existing) {
      Object.assign(existing, node);
      return existing;
    }
    if (graph.nodes.size >= GRAPH_MAX_NODES) return null;
    graph.nodes.set(node.id, node);
    return node;
  }
  function graphAddEdge(graph, source, target, type) {
    if (!graph || !source || !target || source === target) return;
    if (graph.edges.length >= GRAPH_MAX_EDGES) return;
    const key = `${source}|${target}|${type || "link"}`;
    if (graph.edgeKeys.has(key)) return;
    graph.edgeKeys.add(key);
    graph.edges.push({ source, target, type: type || "link" });
  }
  function nodeFromOpenAlex(work, isSeed) {
    const id = work?.openalexId || normalizeOpenAlexId(work?.id || "");
    if (!id) return null;
    return {
      id,
      openalexId: id,
      type: "paper",
      title: work.title || "",
      year: work.year || null,
      doi: work.doi || "",
      url: work.url || "",
      citedByCount: work.citedByCount || 0,
      referencedWorks: work.referencedWorks || [],
      relatedWorks: work.relatedWorks || [],
      citedByApi: work.citedByApi || "",
      hostVenue: work.hostVenue || "",
      authors: Array.isArray(work.authors) ? work.authors.map((a) => a.name).filter(Boolean) : [],
      concepts: Array.isArray(work.concepts) ? work.concepts : [],
      isSeed: !!isSeed
    };
  }
  function nodeFromPaperFallback(paper, isSeed) {
    const title = paper?.title || "Untitled";
    const year = Number(paper?.year) || null;
    const id = `seed_${hashString(`${title}_${year || ""}`)}`;
    return {
      id,
      type: "paper",
      title,
      year,
      doi: normalizeDoi(paper?.doi || "") || "",
      url: paper?.url || "",
      citedByCount: 0,
      referencedWorks: [],
      relatedWorks: [],
      citedByApi: "",
      hostVenue: paper?.venue || "",
      authors: [],
      concepts: [],
      isSeed: !!isSeed
    };
  }
  async function resolveNodeWork(node, authorName) {
    if (!node || node._resolved) return node?._resolved || null;
    let work = null;
    if (node.openalexId) work = await fetchOpenAlexWorkById(node.openalexId);
    if (!work && node.doi) work = await fetchOpenAlexWorkByDoi(node.doi);
    if (!work && node.title) work = await searchOpenAlexWorkByTitle(node.title, node.year, authorName);
    if (work) {
      const merged = nodeFromOpenAlex(work, node.isSeed);
      graphAddNode(window.suGraphState, merged);
      Object.assign(node, merged);
    }
    node._resolved = work || null;
    return work;
  }
  function getSeedPapersFromAuthorPage(limit = 10) {
    const rows = Array.from(document.querySelectorAll(".gsc_a_tr"));
    const items = rows.map((tr) => {
      const paper = getCachedAuthorPaper(tr);
      const citations = getCachedAuthorCitationCount(tr) || 0;
      return { paper, citations };
    }).filter((p) => p.paper && p.paper.title);
    items.sort((a, b) => b.citations - a.citations);
    return items.slice(0, Math.max(3, limit)).map((p) => p.paper);
  }
  async function hydrateGraphNodes(graph, ids) {
    if (!graph || !ids || !ids.length) return;
    const unique = Array.from(new Set(ids));
    await mapWithConcurrency(unique, 2, async (id) => {
      const work = await fetchOpenAlexWorkById(id);
      if (!work) return null;
      const node = nodeFromOpenAlex(work, false);
      graphAddNode(graph, node);
      return node;
    });
  }
  function computeGraphConcepts(graph) {
    if (!graph) return;
    const counts = new Map();
    graph.nodes.forEach((n) => {
      if (n.type !== "paper") return;
      const concepts = Array.isArray(n.concepts) ? n.concepts : [];
      if (!concepts.length) return;
      const top = concepts.slice().sort((a, b) => (b.score || 0) - (a.score || 0))[0];
      if (top?.name) {
        n.primaryConcept = top.name;
        counts.set(top.name, (counts.get(top.name) || 0) + 1);
      }
    });
    const list = Array.from(counts.entries()).map(([name, count]) => ({ name, count }));
    list.sort((a, b) => b.count - a.count);
    graph.concepts = list.slice(0, 10);
    const palette = ["#1a73e8", "#d93025", "#188038", "#f9ab00", "#9334e6", "#12b5cb", "#d56e0c", "#3c4043", "#c5221f", "#7b1fa2"];
    graph.conceptColors = new Map();
    graph.concepts.forEach((c, idx) => graph.conceptColors.set(c.name, palette[idx % palette.length]));
  }
  function buildAuthorGraph(graph) {
    if (!graph) return null;
    const counts = new Map();
    const edgeCounts = new Map();
    const addEdge = (a, b) => {
      const [x, y] = a < b ? [a, b] : [b, a];
      const key = `${x}|${y}`;
      edgeCounts.set(key, (edgeCounts.get(key) || 0) + 1);
    };
    graph.nodes.forEach((n) => {
      if (n.type !== "paper") return;
      const authors = Array.isArray(n.authors) ? n.authors.filter(Boolean) : [];
      authors.forEach((a) => counts.set(a, (counts.get(a) || 0) + 1));
      for (let i = 0; i < authors.length; i++) {
        for (let j = i + 1; j < authors.length; j++) addEdge(authors[i], authors[j]);
      }
    });
    const extra = window.suFullAuthorStats?.coAuthorStats || [];
    extra.forEach((c) => {
      const name = String(c?.name || "").trim();
      if (!name) return;
      counts.set(name, Math.max(counts.get(name) || 0, Number(c?.count) || 0));
    });
    const topAuthors = Array.from(counts.entries()).sort((a, b) => b[1] - a[1]).slice(0, 30);
    const keep = new Set(topAuthors.map(([name]) => name));
    const authorGraph = {
      nodes: new Map(),
      edges: [],
      edgeKeys: new Set(),
      layout: new Map()
    };
    topAuthors.forEach(([name, count]) => {
      authorGraph.nodes.set(name, { id: name, type: "author", name, count });
    });
    edgeCounts.forEach((count, key) => {
      const [a, b] = key.split("|");
      if (!keep.has(a) || !keep.has(b)) return;
      const edgeKey = `${a}|${b}|co`;
      if (authorGraph.edgeKeys.has(edgeKey)) return;
      authorGraph.edgeKeys.add(edgeKey);
      authorGraph.edges.push({ source: a, target: b, type: "co", weight: count });
    });
    return authorGraph;
  }
  function computeForceLayout(nodes, edges, width, height, opts = {}) {
    const list = Array.isArray(nodes) ? nodes : Array.from(nodes.values());
    const existingLayout = opts.existingLayout instanceof Map ? opts.existingLayout : null;
    const iterations = Number.isFinite(opts.iterations) ? Math.max(10, opts.iterations) : Math.min(90, 30 + Math.floor(list.length / 2));
    const pos = new Map();
    const w = Math.max(300, width || 600);
    const h = Math.max(200, height || 400);
    const centerX = w / 2;
    const centerY = h / 2;
    const ring = Math.min(w, h) * 0.18;
    list.forEach((n, idx) => {
      const existing = existingLayout?.get(n.id) || n._pos;
      if (existing) {
        pos.set(n.id, existing);
      } else {
        const angle = (idx / Math.max(1, list.length)) * Math.PI * 2;
        pos.set(n.id, {
          x: centerX + Math.cos(angle) * ring,
          y: centerY + Math.sin(angle) * ring,
          vx: 0,
          vy: 0
        });
      }
    });
    const repulsion = 650;
    const spring = 0.0022;
    const damp = 0.82;
    for (let iter = 0; iter < iterations; iter++) {
      for (let i = 0; i < list.length; i++) {
        const a = list[i];
        const pa = pos.get(a.id);
        for (let j = i + 1; j < list.length; j++) {
          const b = list[j];
          const pb = pos.get(b.id);
          const dx = pa.x - pb.x;
          const dy = pa.y - pb.y;
          const dist2 = dx * dx + dy * dy + 0.01;
          const force = repulsion / dist2;
          pa.vx += (dx / Math.sqrt(dist2)) * force;
          pa.vy += (dy / Math.sqrt(dist2)) * force;
          pb.vx -= (dx / Math.sqrt(dist2)) * force;
          pb.vy -= (dy / Math.sqrt(dist2)) * force;
        }
      }
      edges.forEach((e) => {
        const pa = pos.get(e.source);
        const pb = pos.get(e.target);
        if (!pa || !pb) return;
        const dx = pb.x - pa.x;
        const dy = pb.y - pa.y;
        pa.vx += dx * spring;
        pa.vy += dy * spring;
        pb.vx -= dx * spring;
        pb.vy -= dy * spring;
      });
      pos.forEach((p) => {
        p.vx *= damp;
        p.vy *= damp;
        p.x += p.vx;
        p.y += p.vy;
        p.x = Math.max(20, Math.min(w - 20, p.x));
        p.y = Math.max(20, Math.min(h - 20, p.y));
      });
    }
    return pos;
  }
  function updateGraphTransformLayer(graph, mode) {
    const svg = document.getElementById("su-graph-canvas");
    if (!svg || !graph) return;
    const layer = svg.querySelector("#su-graph-layer");
    if (!layer) return;
    const transform = getGraphTransform(graph, mode);
    layer.setAttribute("transform", `translate(${transform.x.toFixed(1)} ${transform.y.toFixed(1)}) scale(${transform.scale.toFixed(3)})`);
  }
  function buildSimilarityEdges(graph, nodesOverride) {
    if (!graph) return [];
    const nodes = Array.isArray(nodesOverride)
      ? nodesOverride
      : Array.from(graph.nodes.values()).filter((n) => n.type === "paper");
    const refMap = new Map();
    nodes.forEach((n) => {
      const refs = Array.isArray(n.referencedWorks) ? n.referencedWorks : [];
      const set = new Set(refs.map((r) => normalizeOpenAlexId(r)).filter(Boolean));
      refMap.set(n.id, set);
    });
    const citeMap = new Map();
    nodes.forEach((n) => {
      const citing = Array.isArray(n._citingIds) ? n._citingIds : [];
      citeMap.set(n.id, new Set(citing));
    });
    const edges = [];
    const edgeKeys = new Set();
    for (let i = 0; i < nodes.length; i++) {
      const a = nodes[i];
      const refsA = refMap.get(a.id);
      const citesA = citeMap.get(a.id);
      for (let j = i + 1; j < nodes.length; j++) {
        const b = nodes[j];
        const refsB = refMap.get(b.id);
        const citesB = citeMap.get(b.id);
        let coupling = 0;
        if (refsA && refsB) {
          for (const r of refsA) if (refsB.has(r)) coupling += 1;
        }
        let cocite = 0;
        if (citesA && citesB) {
          for (const r of citesA) if (citesB.has(r)) cocite += 1;
        }
        const score = coupling + cocite * 0.7;
        if (score < 2) continue;
        const key = `${a.id}|${b.id}|sim`;
        if (edgeKeys.has(key)) continue;
        edgeKeys.add(key);
        edges.push({ source: a.id, target: b.id, type: "sim", weight: score, coupling, cocite });
      }
    }
    edges.sort((a, b) => b.weight - a.weight);
    return edges.slice(0, GRAPH_MAX_EDGES);
  }
  async function ensureSimilarityData(graph) {
    if (!graph) return;
    const nodes = Array.from(graph.nodes.values()).filter((n) => n.type === "paper");
    const needRefs = nodes.filter((n) => !Array.isArray(n.referencedWorks) || n.referencedWorks.length === 0);
    await mapWithConcurrency(needRefs.slice(0, 12), 2, async (n) => {
      const work = await resolveNodeWork(n, graph.authorName);
      if (work && Array.isArray(work.referencedWorks)) n.referencedWorks = work.referencedWorks;
    });
    const withCites = nodes
      .filter((n) => !Array.isArray(n._citingIds))
      .sort((a, b) => (b.citedByCount || 0) - (a.citedByCount || 0))
      .slice(0, 12);
    await mapWithConcurrency(withCites, 2, async (n) => {
      const work = await resolveNodeWork(n, graph.authorName);
      const citing = await fetchOpenAlexCitingWorks(work, 15);
      n._citingIds = citing.map((cw) => cw.openalexId || normalizeOpenAlexId(cw.id || "")).filter(Boolean);
    });
  }
  function renderGraphCanvas(graph, mode) {
    const svg = document.getElementById("su-graph-canvas");
    if (!svg || !graph) return;
    const container = svg.parentElement;
    const width = container?.clientWidth || 640;
    const height = container?.clientHeight || 360;
    let nodes;
    let edges;
    let layout = null;
    if (mode === "authors") {
      const authorGraph = graph.authorGraph || buildAuthorGraph(graph);
      graph.authorGraph = authorGraph;
      nodes = Array.from(authorGraph.nodes.values());
      edges = authorGraph.edges || [];
      layout = authorGraph.layout;
      if (!layout || layout.size === 0) {
        const pos = computeForceLayout(nodes, edges, width, height, { iterations: 24 });
        authorGraph.layout = pos;
        graph.authorLayoutVersion = (graph.authorLayoutVersion || 0) + 1;
        layout = pos;
      }
    } else if (mode === "similarity") {
      nodes = Array.isArray(graph.similarityNodes)
        ? graph.similarityNodes
        : Array.from(graph.nodes.values()).filter((n) => n.type === "paper");
      edges = graph.similarityEdges || [];
      layout = graph.similarityLayout;
      if (!layout || layout.size === 0) {
        const pos = computeForceLayout(nodes, edges, width, height, { iterations: 24 });
        graph.similarityLayout = pos;
        graph.similarityLayoutVersion = (graph.similarityLayoutVersion || 0) + 1;
        layout = pos;
      }
    } else {
      nodes = Array.from(graph.nodes.values());
      edges = graph.edges || [];
      layout = graph.layout;
      if (!layout || layout.size === 0) {
        const pos = computeForceLayout(nodes, edges, width, height, { iterations: 28 });
        graph.layout = pos;
        graph.layoutVersion = (graph.layoutVersion || 0) + 1;
        layout = pos;
      }
    }
    svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
    svg.setAttribute("width", String(width));
    svg.setAttribute("height", String(height));
    const transform = getGraphTransform(graph, mode);
    const edgeHtml = edges.map((e) => {
      const a = layout.get(e.source);
      const b = layout.get(e.target);
      if (!a || !b) return "";
      const typeClass = e.type ? ` su-graph-edge-${e.type}` : "";
      const width = e.weight ? Math.min(3.2, 0.7 + e.weight * 0.25) : 1;
      return `<line class="su-graph-edge${typeClass}" x1="${a.x.toFixed(1)}" y1="${a.y.toFixed(1)}" x2="${b.x.toFixed(1)}" y2="${b.y.toFixed(1)}" style="stroke-width:${width.toFixed(2)}" />`;
    }).join("");
    const nodeHtml = nodes.map((n) => {
      const p = layout.get(n.id);
      if (!p) return "";
      const isSeed = n.isSeed;
      const selected = graph.selectedId === n.id;
      const radius = n.type === "author"
        ? Math.max(8, Math.min(20, 7 + Math.log1p(n.count || 1)))
        : Math.max(8, Math.min(20, 7 + Math.log1p(n.citedByCount || 1)));
      const concept = n.primaryConcept;
      const color = concept && graph.conceptColors ? graph.conceptColors.get(concept) : null;
      const classes = ["su-graph-node"];
      if (isSeed) classes.push("su-graph-node-seed");
      if (selected) classes.push("su-graph-node-selected");
      return `<circle class="${classes.join(" ")}" data-node-id="${escapeHtml(n.id)}" data-node-type="${escapeHtml(n.type || "paper")}" cx="${p.x.toFixed(1)}" cy="${p.y.toFixed(1)}" r="${radius}"${color ? ` style=\\"fill:${color}\\"` : ""}></circle>`;
    }).join("");
    const labelHtml = nodes.filter((n) => n.isSeed || graph.selectedId === n.id).map((n) => {
      const p = layout.get(n.id);
      if (!p) return "";
      const label = n.type === "author" ? n.name : n.title;
      const short = String(label || "").slice(0, 40);
      return `<text class="su-graph-label" x="${(p.x + 6).toFixed(1)}" y="${(p.y - 6).toFixed(1)}">${escapeHtml(short)}</text>`;
    }).join("");
    svg.innerHTML = `<g id="su-graph-layer" transform="translate(${transform.x.toFixed(1)} ${transform.y.toFixed(1)}) scale(${transform.scale.toFixed(3)})">${edgeHtml}${nodeHtml}${labelHtml}</g>`;
  }
  function renderGraphSidebar(graph) {
    const side = document.getElementById("su-graph-side");
    if (!side || !graph) return;
    if (graph.view === "similarity") {
      const edgeCount = Array.isArray(graph.similarityEdges) ? graph.similarityEdges.length : 0;
      side.innerHTML = `
        <div class="su-graph-side-title">Similarity graph</div>
        <div class="su-graph-side-meta">Edges are based on shared references (bibliographic coupling) and shared citations (co‑citation). Heavier lines = stronger similarity.</div>
        <div class="su-graph-side-meta">${edgeCount ? `${edgeCount} similarity links` : "Build similarity links by selecting this tab."}</div>
      `;
      return;
    }
    if (graph.view === "alerts") {
      const alerts = Array.isArray(graph.alerts) ? graph.alerts : [];
      side.innerHTML = `
        <div class="su-graph-side-title">New papers</div>
        <div class="su-graph-side-meta">Papers published since your last check.</div>
        <div class="su-graph-alert-actions">
          <button type="button" class="${CLS_BTN_SEC}" data-graph-alerts-read="1">Mark all read</button>
        </div>
        <div class="su-graph-alert-list">
          ${alerts.length ? alerts.map((a) => `
            <div class="su-graph-alert-item">
              <div class="su-graph-alert-title">${escapeHtml(a.title || "Untitled")}</div>
              <div class="su-graph-alert-meta">${a.year || "—"} · ${escapeHtml(a.reason || "Related")}</div>
            </div>
          `).join("") : '<div class="su-graph-empty">No new papers yet.</div>'}
        </div>
      `;
      return;
    }
    if (graph.view === "topics") {
      const topics = graph.concepts || [];
      const topicHtml = topics.map((t) => {
        const color = graph.conceptColors.get(t.name) || "#5f6368";
        return `<div class="su-graph-topic"><span class="su-graph-topic-dot" style="background:${color}"></span><span>${escapeHtml(t.name)}</span><span class="su-graph-topic-count">${t.count}</span></div>`;
      }).join("");
      side.innerHTML = `
        <div class="su-graph-side-title">Top concepts</div>
        <div class="su-graph-topic-list">
          ${topicHtml || '<div class="su-graph-empty">No concepts yet.</div>'}
        </div>
      `;
      return;
    }
    if (graph.view === "recs") {
      if (!graph.recsComputed && !graph.loading) {
        graph.loading = true;
        renderGraphOverlay(graph);
        computeGraphRecommendations(graph).then(() => {
          graph.recsComputed = true;
          graph.loading = false;
          renderGraphOverlay(graph);
        }).catch(() => {
          graph.loading = false;
          renderGraphOverlay(graph);
        });
      }
      const recs = graph.recommendations || [];
      side.innerHTML = `
        <div class="su-graph-side-title">Recommendations</div>
        <div class="su-graph-rec-list">
          ${recs.map((r) => `
            <div class="su-graph-rec">
              <div class="su-graph-rec-title">${escapeHtml(r.title || "Untitled")}</div>
              <div class="su-graph-rec-meta">Score ${r.score} · ${r.year || "—"} · ${escapeHtml(r.reason || "")}</div>
              <button type="button" class="su-graph-rec-add" data-graph-add="${escapeHtml(r.id)}">Add to graph</button>
            </div>
          `).join("") || '<div class="su-graph-empty">No recommendations yet.</div>'}
        </div>
      `;
      return;
    }
    if (graph.view === "collections") {
      const list = Array.isArray(graph.collections) ? graph.collections : [];
      side.innerHTML = `
        <div class="su-graph-side-title">Collections</div>
        <div class="su-graph-collection-row">
          <input id="su-graph-collection-name" class="su-graph-input" placeholder="Collection name" />
          <button type="button" class="su-graph-btn" data-graph-save="1">Save</button>
        </div>
        <div class="su-graph-collection-list">
          ${list.map((c) => `
            <div class="su-graph-collection-item">
              <div class="su-graph-collection-name">${escapeHtml(c.name || "Untitled")}</div>
              <div class="su-graph-collection-meta">${new Date(c.createdAt || Date.now()).toLocaleDateString()}</div>
              <div class="su-graph-collection-actions">
                <button type="button" class="su-graph-btn" data-graph-load="${escapeHtml(c.id)}">Load</button>
                <button type="button" class="${CLS_BTN_SEC}" data-graph-delete="${escapeHtml(c.id)}">Delete</button>
              </div>
            </div>
          `).join("") || '<div class="su-graph-empty">No saved collections yet.</div>'}
        </div>
      `;
      return;
    }
    const node = graph.selectedId
      ? (graph.view === "authors" ? graph.authorGraph?.nodes?.get(graph.selectedId) : graph.nodes.get(graph.selectedId))
      : null;
    if (!node) {
      side.innerHTML = `<div class="su-graph-empty">Select a node to see details.</div>`;
      return;
    }
    if (graph.view === "authors") {
      side.innerHTML = `
        <div class="su-graph-side-title">${escapeHtml(node.name || "Author")}</div>
        <div class="su-graph-side-meta">Co-authored papers: ${node.count || 0}</div>
      `;
      return;
    }
    const prior = Array.isArray(node._priorWorks) ? node._priorWorks : [];
    const deriv = Array.isArray(node._derivativeWorks) ? node._derivativeWorks : [];
    if (!node._contextLoading && (prior.length === 0 || deriv.length === 0)) {
      loadGraphNodeContext(node, graph);
    }
    side.innerHTML = `
      <div class="su-graph-side-title">${escapeHtml(node.title || "Paper")}</div>
      <div class="su-graph-side-meta">${node.year || "—"} · ${escapeHtml(node.hostVenue || "")}</div>
      <div class="su-graph-side-meta">Citations: ${node.citedByCount || 0}</div>
      <div class="su-graph-side-authors">${Array.isArray(node.authors) && node.authors.length ? escapeHtml(node.authors.slice(0, 6).join(", ")) : "Authors unavailable"}</div>
      ${node.doi ? `<div class="su-graph-side-link">DOI: ${escapeHtml(node.doi)}</div>` : ""}
      <div class="su-graph-side-section">
        <div class="su-graph-side-section-title">Prior works (references)</div>
        ${prior.length ? prior.map((w) => `
          <div class="su-graph-side-item">${escapeHtml(w.title || "Untitled")} <span class="su-graph-side-item-meta">${w.year || "—"}</span></div>
        `).join("") : `<div class="su-graph-empty">${node._contextLoading ? "Loading…" : "No references loaded."}</div>`}
      </div>
      <div class="su-graph-side-section">
        <div class="su-graph-side-section-title">Derivative works (citations)</div>
        ${deriv.length ? deriv.map((w) => `
          <div class="su-graph-side-item">${escapeHtml(w.title || "Untitled")} <span class="su-graph-side-item-meta">${w.year || "—"}</span></div>
        `).join("") : `<div class="su-graph-empty">${node._contextLoading ? "Loading…" : "No citations loaded."}</div>`}
      </div>
    `;
  }
  function renderGraphOverlay(graph) {
    const overlay = ensureGraphOverlay();
    const status = overlay.querySelector("#su-graph-status");
    if (status) {
      status.textContent = graph.loading ? "Loading…" : (graph.lastUpdated ? `Updated ${new Date(graph.lastUpdated).toLocaleTimeString()}` : "");
    }
    const alertBadge = overlay.querySelector("[data-graph-alert-count]");
    if (alertBadge) {
      const count = Number(graph.unreadCount) || 0;
      alertBadge.textContent = count > 0 ? `(${count})` : "";
    }
    const monitorToggle = overlay.querySelector("[data-graph-monitor]");
    if (monitorToggle) monitorToggle.checked = !!graph.monitorEnabled;
    overlay.querySelectorAll("[data-graph-tab]").forEach((btn) => {
      const key = String(btn.dataset.graphTab || "");
      btn.classList.toggle("su-graph-tab-active", key === graph.view);
    });
    const canvasWrap = overlay.querySelector(".su-graph-canvas-wrap");
    if (canvasWrap) canvasWrap.style.display = (graph.view === "papers" || graph.view === "authors" || graph.view === "similarity") ? "block" : "none";
    let renderKey = graph.view;
    if (graph.view === "authors") {
      renderKey += `|a${graph.authorGraph?.nodes?.size || 0}|e${graph.authorGraph?.edges?.length || 0}|v${graph.authorLayoutVersion || 0}`;
    } else if (graph.view === "similarity") {
      renderKey += `|s${graph.similarityNodes?.length || 0}|e${graph.similarityEdges?.length || 0}|v${graph.similarityLayoutVersion || 0}`;
    } else {
      renderKey += `|n${graph.nodes.size}|e${graph.edges.length}|v${graph.layoutVersion || 0}`;
    }
    if (graph.view === "papers" || graph.view === "authors" || graph.view === "similarity") {
      if (graph.__renderKey !== renderKey) {
        renderGraphCanvas(graph, graph.view);
        graph.__renderKey = renderKey;
      } else {
        updateGraphSelection(graph, graph.view);
      }
    }
    renderGraphSidebar(graph);
  }
  function updateGraphSelection(graph, mode) {
    const svg = document.getElementById("su-graph-canvas");
    if (!svg || !graph) return;
    const prev = graph.__lastSelectedId;
    if (prev && prev !== graph.selectedId) {
      const elPrev = svg.querySelector(`[data-node-id="${CSS.escape(prev)}"]`);
      if (elPrev) elPrev.classList.remove("su-graph-node-selected");
    }
    if (graph.selectedId) {
      const el = svg.querySelector(`[data-node-id="${CSS.escape(graph.selectedId)}"]`);
      if (el) el.classList.add("su-graph-node-selected");
    }
    graph.__lastSelectedId = graph.selectedId || null;
  }
  async function loadGraphNodeContext(node, graph) {
    if (!node || node._contextLoading) return;
    node._contextLoading = true;
    const work = await resolveNodeWork(node, graph.authorName);
    if (work && Array.isArray(work.referencedWorks)) {
      const refs = work.referencedWorks.slice(0, 8).map((r) => normalizeOpenAlexId(r)).filter(Boolean);
      const priorWorks = await mapWithConcurrency(refs, 2, async (id) => await fetchOpenAlexWorkById(id));
      node._priorWorks = priorWorks.filter(Boolean);
    }
    const citing = await fetchOpenAlexCitingWorks(work, 8);
    node._derivativeWorks = citing.filter(Boolean);
    node._contextLoading = false;
    renderGraphOverlay(graph);
  }
  function ensureGraphOverlay() {
    let overlay = document.getElementById("su-graph-overlay");
    if (overlay) return overlay;
    overlay = document.createElement("div");
    overlay.id = "su-graph-overlay";
    overlay.className = "su-graph-overlay";
    overlay.innerHTML = `
      <div class="su-graph-backdrop" data-graph-close="1"></div>
      <div class="su-graph-panel">
        <div class="su-graph-header">
          <div>
            <div class="su-graph-title">Citation Atlas</div>
            <div class="su-graph-subtitle">Local map from OpenAlex + OpenCitations</div>
          </div>
          <button type="button" class="${CLS_BTN_SEC}" data-graph-close="1">Close</button>
        </div>
        <div class="su-graph-controls">
          <label class="su-graph-label-text">Seed count</label>
          <input id="su-graph-seed-count" class="su-graph-input su-graph-input-small" type="number" min="3" max="50" value="10" />
          <button type="button" class="su-graph-btn" data-graph-build="1" title="Build a map from the top papers on this page">Build</button>
          <button type="button" class="${CLS_BTN_SEC}" data-graph-expand="refs" title="Add references cited by the selected paper">Expand refs</button>
          <button type="button" class="${CLS_BTN_SEC}" data-graph-expand="cites" title="Add papers that cite the selected paper">Expand cites</button>
          <button type="button" class="${CLS_BTN_SEC}" data-graph-expand="related" title="Add OpenAlex related works for the selected paper">Expand related</button>
          <label class="su-graph-monitor-toggle"><input type="checkbox" data-graph-monitor="1" /> Monitor new papers</label>
          <button type="button" class="${CLS_BTN_SEC}" data-graph-check="1" title="Check for new papers now">Check now</button>
          <span id="su-graph-status" class="su-graph-status"></span>
        </div>
        <div class="su-graph-help">
          Start with your most‑cited papers, then expand a node to explore references, citations, or related works. Use tabs to switch between paper, author, topic, and recommendation views.
        </div>
        <div class="su-graph-tabs">
          <button type="button" class="su-graph-tab" data-graph-tab="papers">Papers</button>
          <button type="button" class="su-graph-tab" data-graph-tab="similarity">Similarity</button>
          <button type="button" class="su-graph-tab" data-graph-tab="authors">Authors</button>
          <button type="button" class="su-graph-tab" data-graph-tab="topics">Topics</button>
          <button type="button" class="su-graph-tab" data-graph-tab="recs">Recommendations</button>
          <button type="button" class="su-graph-tab" data-graph-tab="alerts">Alerts <span class="su-graph-alert-count" data-graph-alert-count></span></button>
          <button type="button" class="su-graph-tab" data-graph-tab="collections">Collections</button>
        </div>
        <div class="su-graph-body">
          <div class="su-graph-canvas-wrap">
            <svg id="su-graph-canvas" class="su-graph-canvas"></svg>
          </div>
          <div id="su-graph-side" class="su-graph-side"></div>
        </div>
        <div class="su-graph-footer">
          <div class="su-graph-export">
            <button type="button" class="${CLS_BTN_SEC}" data-graph-export="csv">CSV</button>
            <button type="button" class="${CLS_BTN_SEC}" data-graph-export="bib">BibTeX</button>
            <button type="button" class="${CLS_BTN_SEC}" data-graph-export="ris">RIS</button>
            <button type="button" class="${CLS_BTN_SEC}" data-graph-export="png">PNG</button>
          </div>
        </div>
      </div>
    `;
    document.body.appendChild(overlay);
    overlay.addEventListener("click", async (e) => {
      const close = e.target.closest("[data-graph-close]");
      if (close) {
        closeGraphOverlay();
        return;
      }
      const tab = e.target.closest("[data-graph-tab]");
      if (tab) {
        const key = String(tab.dataset.graphTab || "");
        if (window.suGraphState) {
          window.suGraphState.view = key || "papers";
          if (key === "similarity") {
            window.suGraphState.loading = true;
            renderGraphOverlay(window.suGraphState);
            await ensureSimilarityData(window.suGraphState);
            const simNodes = Array.from(window.suGraphState.nodes.values())
              .filter((n) => n.type === "paper")
              .sort((a, b) => (b.citedByCount || 0) - (a.citedByCount || 0))
              .slice(0, 50);
            window.suGraphState.similarityNodes = simNodes;
            window.suGraphState.similarityEdges = buildSimilarityEdges(window.suGraphState, simNodes);
            window.suGraphState.similarityLayout = computeForceLayout(simNodes, window.suGraphState.similarityEdges, 640, 360, { iterations: 28 });
            window.suGraphState.similarityLayoutVersion = (window.suGraphState.similarityLayoutVersion || 0) + 1;
            window.suGraphState.loading = false;
          }
          if (key === "recs" && !window.suGraphState.recsComputed) {
            window.suGraphState.loading = true;
            renderGraphOverlay(window.suGraphState);
            await computeGraphRecommendations(window.suGraphState);
            window.suGraphState.recsComputed = true;
            window.suGraphState.loading = false;
          }
          renderGraphOverlay(window.suGraphState);
        }
        return;
      }
      const monitorToggle = e.target.closest("[data-graph-monitor]");
      if (monitorToggle && window.suGraphState) {
        const enabled = !!monitorToggle.checked;
        window.suGraphState.monitorEnabled = enabled;
        const alerts = (await getAuthorGraphAlerts(window.suGraphState.authorId)) || {};
        alerts.enabled = enabled;
        alerts.seedIds = Array.from(window.suGraphState.seedIds || []);
        if (enabled && !alerts.lastCheck) alerts.lastCheck = new Date().toISOString();
        if (!Array.isArray(alerts.alerts)) alerts.alerts = [];
        alerts.unreadCount = Number(alerts.unreadCount) || 0;
        await setAuthorGraphAlerts(window.suGraphState.authorId, alerts);
        window.suGraphState.alerts = alerts.alerts;
        window.suGraphState.unreadCount = Number(alerts.unreadCount) || 0;
        window.suGraphState.lastMonitorCheck = alerts.lastCheck || null;
        renderGraphOverlay(window.suGraphState);
        return;
      }
      const checkNow = e.target.closest("[data-graph-check]");
      if (checkNow && window.suGraphState) {
        window.suGraphState.loading = true;
        renderGraphOverlay(window.suGraphState);
        try {
          await chrome.runtime.sendMessage({ action: "graphMonitorCheck", authorId: window.suGraphState.authorId });
        } catch (_) {}
        const alerts = await getAuthorGraphAlerts(window.suGraphState.authorId);
        if (alerts) {
          window.suGraphState.alerts = Array.isArray(alerts.alerts) ? alerts.alerts : [];
          window.suGraphState.unreadCount = Number(alerts.unreadCount) || 0;
          window.suGraphState.lastMonitorCheck = alerts.lastCheck || null;
        }
        window.suGraphState.loading = false;
        renderGraphOverlay(window.suGraphState);
        return;
      }
      const markRead = e.target.closest("[data-graph-alerts-read]");
      if (markRead && window.suGraphState) {
        const alerts = (await getAuthorGraphAlerts(window.suGraphState.authorId)) || {};
        alerts.unreadCount = 0;
        await setAuthorGraphAlerts(window.suGraphState.authorId, alerts);
        window.suGraphState.unreadCount = 0;
        renderGraphOverlay(window.suGraphState);
        return;
      }
      const build = e.target.closest("[data-graph-build]");
      if (build) {
        const countInput = overlay.querySelector("#su-graph-seed-count");
        const count = Math.min(50, Math.max(3, Number(countInput?.value) || 10));
        await buildGraphFromSeeds(count);
        return;
      }
      const expand = e.target.closest("[data-graph-expand]");
      if (expand) {
        const kind = String(expand.dataset.graphExpand || "");
        await expandGraph(kind);
        return;
      }
      const add = e.target.closest("[data-graph-add]");
      if (add) {
        const id = String(add.dataset.graphAdd || "");
        await addRecommendationToGraph(id);
        return;
      }
      const save = e.target.closest("[data-graph-save]");
      if (save) {
        await saveGraphCollection();
        return;
      }
      const load = e.target.closest("[data-graph-load]");
      if (load) {
        const id = String(load.dataset.graphLoad || "");
        await loadGraphCollection(id);
        return;
      }
      const del = e.target.closest("[data-graph-delete]");
      if (del) {
        const id = String(del.dataset.graphDelete || "");
        await deleteGraphCollection(id);
        return;
      }
      const exp = e.target.closest("[data-graph-export]");
      if (exp) {
        const kind = String(exp.dataset.graphExport || "");
        exportGraph(kind);
      }
    });
    overlay.addEventListener("click", (e) => {
      const nodeEl = e.target.closest("[data-node-id]");
      if (!nodeEl || !window.suGraphState) return;
      const id = String(nodeEl.dataset.nodeId || "");
      window.suGraphState.selectedId = id;
      renderGraphOverlay(window.suGraphState);
    });
    const svg = overlay.querySelector("#su-graph-canvas");
    if (svg && !svg.dataset.suGraphZoom) {
      svg.dataset.suGraphZoom = "1";
      svg.addEventListener("wheel", (e) => {
        const graph = window.suGraphState;
        if (!graph) return;
        if (!["papers", "authors", "similarity"].includes(graph.view)) return;
        e.preventDefault();
        const rect = svg.getBoundingClientRect();
        const cx = e.clientX - rect.left;
        const cy = e.clientY - rect.top;
        const mode = graph.view || "papers";
        const t = getGraphTransform(graph, mode);
        const scale = t.scale || 1;
        const factor = e.deltaY > 0 ? 0.9 : 1.1;
        const nextScale = Math.min(2.8, Math.max(0.4, scale * factor));
        const worldX = (cx - t.x) / scale;
        const worldY = (cy - t.y) / scale;
        const next = {
          scale: nextScale,
          x: cx - worldX * nextScale,
          y: cy - worldY * nextScale
        };
        setGraphTransform(graph, mode, next);
        updateGraphTransformLayer(graph, mode);
      }, { passive: false });
      let panState = null;
      let panRaf = null;
      svg.addEventListener("pointerdown", (e) => {
        if (e.button !== 0) return;
        if (e.target.closest("[data-node-id]")) return;
        const graph = window.suGraphState;
        if (!graph) return;
        const mode = graph.view || "papers";
        const t = getGraphTransform(graph, mode);
        panState = {
          mode,
          startX: e.clientX,
          startY: e.clientY,
          x: t.x,
          y: t.y
        };
        svg.classList.add("su-graph-panning");
        svg.setPointerCapture(e.pointerId);
      });
      svg.addEventListener("pointermove", (e) => {
        if (!panState || !window.suGraphState) return;
        const graph = window.suGraphState;
        const dx = e.clientX - panState.startX;
        const dy = e.clientY - panState.startY;
        setGraphTransform(graph, panState.mode, {
          x: panState.x + dx,
          y: panState.y + dy,
          scale: getGraphTransform(graph, panState.mode).scale
        });
        if (panRaf) return;
        panRaf = requestAnimationFrame(() => {
          panRaf = null;
          updateGraphTransformLayer(graph, panState.mode);
        });
      });
      const endPan = () => {
        panState = null;
        svg.classList.remove("su-graph-panning");
      };
      svg.addEventListener("pointerup", endPan);
      svg.addEventListener("pointercancel", endPan);
      svg.addEventListener("pointerleave", endPan);
    }
    return overlay;
  }
  async function openGraphOverlay() {
    const scholarId = new URL(window.location.href).searchParams.get("user") || "author";
    const authorName = getScholarAuthorName();
    const graph = await ensureGraphStateForAuthor(scholarId, authorName);
    if (graph.nodes.size) {
      computeGraphConcepts(graph);
      if (!graph.authorGraph) graph.authorGraph = buildAuthorGraph(graph);
      if (!graph.layout || graph.layout.size === 0) {
        graph.layout = computeForceLayout(Array.from(graph.nodes.values()), graph.edges, 640, 360, { iterations: 30 });
        graph.layoutVersion = (graph.layoutVersion || 0) + 1;
      }
    }
    const overlay = ensureGraphOverlay();
    overlay.classList.add("su-visible");
    renderGraphOverlay(graph);
  }
  function closeGraphOverlay() {
    const overlay = document.getElementById("su-graph-overlay");
    if (overlay) overlay.classList.remove("su-visible");
  }
  async function buildGraphFromSeeds(count) {
    const scholarId = new URL(window.location.href).searchParams.get("user") || "author";
    const authorName = getScholarAuthorName();
    const graph = createGraphState(scholarId, authorName);
    graph.loading = true;
    window.suGraphState = graph;
    renderGraphOverlay(graph);
    const seeds = getSeedPapersFromAuthorPage(count);
    const works = await mapWithConcurrency(seeds, 2, async (paper) => {
      const work = await fetchOpenAlexWorkForPaper(paper, authorName);
      return { paper, work };
    });
    works.forEach(({ paper, work }) => {
      const node = work ? nodeFromOpenAlex(work, true) : nodeFromPaperFallback(paper, true);
      if (!node) return;
      graphAddNode(graph, node);
      graph.seedIds.add(node.id);
    });
    graph.nodes.forEach((n) => {
      if (!n.referencedWorks || !n.referencedWorks.length) return;
      n.referencedWorks.forEach((ref) => {
        const refId = normalizeOpenAlexId(ref);
        if (refId && graph.seedIds.has(refId)) graphAddEdge(graph, n.id, refId, "ref");
      });
      if (!n.relatedWorks || !n.relatedWorks.length) return;
      n.relatedWorks.forEach((rel) => {
        const relId = normalizeOpenAlexId(rel);
        if (relId && graph.seedIds.has(relId)) graphAddEdge(graph, n.id, relId, "rel");
      });
    });
    computeGraphConcepts(graph);
    graph.authorGraph = null;
    graph.layout = computeForceLayout(Array.from(graph.nodes.values()), graph.edges, 640, 360, { iterations: 40 });
    graph.layoutVersion = (graph.layoutVersion || 0) + 1;
    graph.recsComputed = false;
    graph.loading = false;
    graph.lastUpdated = Date.now();
    await setAuthorGraphState(scholarId, serializeGraphState(graph));
    await syncGraphMonitorSeeds(graph);
    renderGraphOverlay(graph);
  }
  async function expandGraph(kind) {
    const graph = window.suGraphState;
    if (!graph) return;
    const targetId = graph.selectedId || Array.from(graph.seedIds)[0];
    if (!targetId) return;
    if (kind === "refs") await expandGraphReferences(graph, targetId);
    if (kind === "cites") await expandGraphCitations(graph, targetId);
    if (kind === "related") await expandGraphRelated(graph, targetId);
  }
  async function expandGraphReferences(graph, nodeId) {
    const node = graph.nodes.get(nodeId);
    if (!node || node.refsLoaded) return;
    graph.loading = true;
    renderGraphOverlay(graph);
    const work = await resolveNodeWork(node, graph.authorName);
    const refs = Array.isArray(work?.referencedWorks) ? work.referencedWorks.slice(0, 25) : [];
    const newIds = [];
    refs.forEach((ref) => {
      const refId = normalizeOpenAlexId(ref);
      if (!refId) return;
      graphAddEdge(graph, node.id, refId, "ref");
      if (!graph.nodes.has(refId)) {
        graphAddNode(graph, { id: refId, openalexId: refId, type: "paper", title: "Loading…", year: null, citedByCount: 0, authors: [], concepts: [], referencedWorks: [], relatedWorks: [], citedByApi: "" });
        newIds.push(refId);
      }
    });
    node.refsLoaded = true;
    await hydrateGraphNodes(graph, newIds);
    computeGraphConcepts(graph);
    graph.authorGraph = null;
    graph.layout = computeForceLayout(Array.from(graph.nodes.values()), graph.edges, 640, 360, { existingLayout: graph.layout, iterations: 30 });
    graph.layoutVersion = (graph.layoutVersion || 0) + 1;
    graph.loading = false;
    graph.lastUpdated = Date.now();
    await setAuthorGraphState(graph.authorId, serializeGraphState(graph));
    renderGraphOverlay(graph);
  }
  async function expandGraphRelated(graph, nodeId) {
    const node = graph.nodes.get(nodeId);
    if (!node || node.relatedLoaded) return;
    graph.loading = true;
    renderGraphOverlay(graph);
    const work = await resolveNodeWork(node, graph.authorName);
    const rels = Array.isArray(work?.relatedWorks) ? work.relatedWorks.slice(0, 25) : [];
    const newIds = [];
    rels.forEach((rel) => {
      const relId = normalizeOpenAlexId(rel);
      if (!relId) return;
      graphAddEdge(graph, node.id, relId, "rel");
      if (!graph.nodes.has(relId)) {
        graphAddNode(graph, { id: relId, openalexId: relId, type: "paper", title: "Loading…", year: null, citedByCount: 0, authors: [], concepts: [], referencedWorks: [], relatedWorks: [], citedByApi: "" });
        newIds.push(relId);
      }
    });
    node.relatedLoaded = true;
    await hydrateGraphNodes(graph, newIds);
    computeGraphConcepts(graph);
    graph.authorGraph = null;
    graph.layout = computeForceLayout(Array.from(graph.nodes.values()), graph.edges, 640, 360, { existingLayout: graph.layout, iterations: 30 });
    graph.layoutVersion = (graph.layoutVersion || 0) + 1;
    graph.loading = false;
    graph.lastUpdated = Date.now();
    await setAuthorGraphState(graph.authorId, serializeGraphState(graph));
    renderGraphOverlay(graph);
  }
  async function fetchOpenAlexCitingWorks(work, limit = 20) {
    if (!work) return [];
    if (work.citedByApi) {
      const url = formatOpenAlexUrl(`${work.citedByApi}?per_page=${limit}`);
      const data = await fetchExternalJson(url, { timeoutMs: 15000 });
      const results = Array.isArray(data?.results) ? data.results : [];
      return results.map((w) => compactOpenAlexWork(w)).filter(Boolean);
    }
    if (work.doi) {
      const dois = await fetchOpenCitationsCociList(work.doi);
      const slice = Array.isArray(dois) ? dois.slice(0, limit) : [];
      const works = await mapWithConcurrency(slice, 2, async (d) => await fetchOpenAlexWorkByDoi(d));
      return works.filter(Boolean);
    }
    return [];
  }
  async function expandGraphCitations(graph, nodeId) {
    const node = graph.nodes.get(nodeId);
    if (!node || node.citesLoaded) return;
    graph.loading = true;
    renderGraphOverlay(graph);
    const work = await resolveNodeWork(node, graph.authorName);
    const citingWorks = await fetchOpenAlexCitingWorks(work, 20);
    const newIds = [];
    citingWorks.forEach((cw) => {
      const nodeId = cw.openalexId || normalizeOpenAlexId(cw.id || "");
      if (!nodeId) return;
      graphAddEdge(graph, nodeId, node.id, "cite");
      if (!graph.nodes.has(nodeId)) {
        const nodeObj = nodeFromOpenAlex(cw, false);
        if (nodeObj) {
          graphAddNode(graph, nodeObj);
        } else {
          graphAddNode(graph, { id: nodeId, openalexId: nodeId, type: "paper", title: "Loading…", year: null, citedByCount: 0, authors: [], concepts: [], referencedWorks: [], relatedWorks: [], citedByApi: "" });
        }
      }
      newIds.push(nodeId);
    });
    node.citesLoaded = true;
    await hydrateGraphNodes(graph, newIds);
    computeGraphConcepts(graph);
    graph.authorGraph = null;
    graph.layout = computeForceLayout(Array.from(graph.nodes.values()), graph.edges, 640, 360, { existingLayout: graph.layout, iterations: 30 });
    graph.layoutVersion = (graph.layoutVersion || 0) + 1;
    graph.loading = false;
    graph.lastUpdated = Date.now();
    await setAuthorGraphState(graph.authorId, serializeGraphState(graph));
    renderGraphOverlay(graph);
  }
  async function computeGraphRecommendations(graph) {
    if (!graph) return;
    const candidates = new Map();
    const seedNodes = Array.from(graph.seedIds).map((id) => graph.nodes.get(id)).filter(Boolean);
    for (const seed of seedNodes) {
      const work = await resolveNodeWork(seed, graph.authorName);
      if (!work) continue;
      const add = (id, weight, reason) => {
        if (!id) return;
        const key = normalizeOpenAlexId(id) || id;
        if (!key || graph.nodes.has(key)) return;
        const entry = candidates.get(key) || { id: key, score: 0, reasons: new Set() };
        entry.score += weight;
        if (reason) entry.reasons.add(reason);
        candidates.set(key, entry);
      };
      (work.relatedWorks || []).slice(0, 20).forEach((rid) => add(rid, 3, "related"));
      (work.referencedWorks || []).slice(0, 20).forEach((rid) => add(rid, 1, "refs"));
      const citing = await fetchOpenAlexCitingWorks(work, 10);
      citing.forEach((cw) => add(cw.openalexId || cw.id, 2, "co-cited"));
    }
    const sorted = Array.from(candidates.values()).sort((a, b) => b.score - a.score).slice(0, 12);
    const works = await mapWithConcurrency(sorted, 2, async (cand) => {
      const work = await fetchOpenAlexWorkById(cand.id);
      if (!work) return null;
      return { cand, work };
    });
    graph.recommendations = works.filter(Boolean).map(({ cand, work }) => ({
      id: work.openalexId || cand.id,
      title: work.title,
      year: work.year,
      score: cand.score,
      reason: Array.from(cand.reasons).join(", "),
      work
    }));
  }
  async function addRecommendationToGraph(id) {
    const graph = window.suGraphState;
    if (!graph || !id) return;
    const rec = (graph.recommendations || []).find((r) => r.id === id);
    if (!rec || !rec.work) return;
    const node = nodeFromOpenAlex(rec.work, false);
    if (!node) return;
    graphAddNode(graph, node);
    graph.layout = computeForceLayout(Array.from(graph.nodes.values()), graph.edges, 640, 360);
    await setAuthorGraphState(graph.authorId, serializeGraphState(graph));
    renderGraphOverlay(graph);
  }
  async function syncGraphMonitorSeeds(graph) {
    if (!graph || !graph.authorId) return;
    const alerts = (await getAuthorGraphAlerts(graph.authorId)) || {};
    alerts.seedIds = Array.from(graph.seedIds || []);
    if (alerts.enabled && !alerts.lastCheck) alerts.lastCheck = new Date().toISOString();
    if (!Array.isArray(alerts.alerts)) alerts.alerts = [];
    alerts.unreadCount = Number(alerts.unreadCount) || 0;
    await setAuthorGraphAlerts(graph.authorId, alerts);
    graph.monitorEnabled = !!alerts.enabled;
    graph.alerts = alerts.alerts;
    graph.unreadCount = alerts.unreadCount;
    graph.lastMonitorCheck = alerts.lastCheck || null;
  }
  async function saveGraphCollection() {
    const graph = window.suGraphState;
    if (!graph) return;
    const nameInput = document.getElementById("su-graph-collection-name");
    const name = String(nameInput?.value || "").trim() || `Collection ${new Date().toLocaleDateString()}`;
    const entry = {
      id: `col_${Date.now()}`,
      name,
      createdAt: Date.now(),
      graph: serializeGraphState(graph)
    };
    graph.collections = Array.isArray(graph.collections) ? graph.collections : [];
    graph.collections.unshift(entry);
    await setAuthorGraphCollections(graph.authorId, graph.collections);
    renderGraphSidebar(graph);
    if (nameInput) nameInput.value = "";
  }
  async function loadGraphCollection(id) {
    const graph = window.suGraphState;
    if (!graph) return;
    const entry = (graph.collections || []).find((c) => c.id === id);
    if (!entry) return;
    const loaded = deserializeGraphState(entry.graph, graph.authorId, graph.authorName);
    loaded.collections = graph.collections;
    window.suGraphState = loaded;
    await setAuthorGraphState(graph.authorId, serializeGraphState(loaded));
    await syncGraphMonitorSeeds(loaded);
    renderGraphOverlay(loaded);
  }
  async function deleteGraphCollection(id) {
    const graph = window.suGraphState;
    if (!graph) return;
    graph.collections = (graph.collections || []).filter((c) => c.id !== id);
    await setAuthorGraphCollections(graph.authorId, graph.collections);
    renderGraphSidebar(graph);
  }
  function downloadBlob(filename, mime, content) {
    const blob = new Blob([content], { type: mime });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    a.remove();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  }
  function exportGraph(kind) {
    const graph = window.suGraphState;
    if (!graph) return;
    const nodes = Array.from(graph.nodes.values()).filter((n) => n.type === "paper");
    const authorName = (graph.authorName || "author").replace(/[^a-z0-9]+/gi, "-").toLowerCase();
    if (kind === "csv") {
      const rows = [["Title", "Year", "Citations", "DOI", "URL"]];
      nodes.forEach((n) => rows.push([n.title || "", n.year || "", n.citedByCount || 0, n.doi || "", n.url || ""]));
      const csv = rows.map((r) => r.map(csvEscape).join(",")).join("\n");
      downloadBlob(`${authorName}-graph.csv`, "text/csv;charset=utf-8", csv);
      return;
    }
    if (kind === "bib") {
      const entries = nodes.map((n) => {
        const key = `${authorName}${n.year || ""}${hashString(n.title || "")}`.replace(/[^A-Za-z0-9:_-]/g, "").slice(0, 30);
        const authors = Array.isArray(n.authors) ? n.authors.map(escapeBibTeX).join(" and ") : "";
        return `@article{${key},\n  title={${escapeBibTeX(n.title)}},\n  author={${authors}},\n  year={${n.year || ""}},\n  doi={${n.doi || ""}},\n  url={${n.url || ""}}\n}`;
      }).join("\n\n");
      downloadBlob(`${authorName}-graph.bib`, "text/plain;charset=utf-8", entries);
      return;
    }
    if (kind === "ris") {
      const entries = nodes.map((n) => {
        const authors = Array.isArray(n.authors) ? n.authors : [];
        const lines = [
          "TY  - JOUR",
          `TI  - ${String(n.title || "").replace(/\s+/g, " ").trim()}`,
          ...authors.map((a) => `AU  - ${String(a).replace(/\s+/g, " ").trim()}`),
          `PY  - ${n.year || ""}`,
          n.doi ? `DO  - ${n.doi}` : "",
          n.url ? `UR  - ${n.url}` : "",
          "ER  -"
        ].filter(Boolean);
        return lines.join("\n");
      }).join("\n\n");
      downloadBlob(`${authorName}-graph.ris`, "application/x-research-info-systems;charset=utf-8", entries);
      return;
    }
    if (kind === "png") {
      const svg = document.getElementById("su-graph-canvas");
      if (!svg) return;
      const xml = new XMLSerializer().serializeToString(svg);
      const img = new Image();
      const svg64 = btoa(unescape(encodeURIComponent(xml)));
      img.onload = () => {
        const canvas = document.createElement("canvas");
        canvas.width = img.width;
        canvas.height = img.height;
        const ctx = canvas.getContext("2d");
        ctx.fillStyle = "#ffffff";
        ctx.fillRect(0, 0, canvas.width, canvas.height);
        ctx.drawImage(img, 0, 0);
        canvas.toBlob((blob) => {
          if (!blob) return;
          const url = URL.createObjectURL(blob);
          const a = document.createElement("a");
          a.href = url;
          a.download = `${authorName}-graph.png`;
          document.body.appendChild(a);
          a.click();
          a.remove();
          setTimeout(() => URL.revokeObjectURL(url), 1000);
        });
      };
      img.src = `data:image/svg+xml;base64,${svg64}`;
    }
  }
  // The entire systematic-review workspace is lazy-loaded — see
  // src/content/review-workspace.js. Cached after first load so repeated
  // opens on the same page don't re-import.
  let reviewWorkspaceInstance = null;
  async function getReviewWorkspace() {
    if (!reviewWorkspaceInstance) {
      const { createReviewWorkspace } = await importModuleWithRetry("dist/content/review-workspace.js");
      reviewWorkspaceInstance = createReviewWorkspace({
        escapeHtml,
        csvEscape,
        extractDOIFromResult,
        extractPaperFromResult,
        fetchOpenAlexWorkById,
        fetchOpenAlexWorkForPaper,
        getBestPdfUrl,
        getCachedAuthorCitationCount,
        getCachedAuthorPaper,
        getCitationCountFromResult,
        getScholarSearchQuery,
        getSnippetText,
        hashString,
        normalizeDoi,
        normalizeTitleForMatch,
        scanResults,
        downloadBlob,
        getStorageMap,
        setStorageMap,
        setStorageMapEntry,
        CLS_BTN_SEC,
        getEntitlementStatus,
        canUseFeature
      });
    }
    return reviewWorkspaceInstance;
  }
  async function openReviewOverlay() {
    const workspace = await getReviewWorkspace();
    await workspace.open();
  }
  function openAuthorCompareOverlay(state) {
    let overlay = document.getElementById("su-author-compare-overlay");
    if (!overlay) {
      overlay = document.createElement("div");
      overlay.id = "su-author-compare-overlay";
      overlay.className = "su-author-compare-overlay";
      overlay.innerHTML = `
        <div class="su-author-compare-backdrop"></div>
        <div class="su-author-compare-panel">
          <h3 class="su-author-compare-title">Compare two authors</h3>
          <p class="su-author-compare-desc">Author A is the current page. Paste a Google Scholar author profile URL for Author B.</p>
          <div class="su-author-compare-a">Author A (current): <strong id="su-compare-name-a"></strong></div>
          <label class="su-author-compare-field">Author B profile URL: <input type="url" id="su-compare-url-b" placeholder="https://scholar.google.[tld]/citations?user=..." class="su-author-compare-input" /></label>
          <div class="su-author-compare-actions">
            <button type="button" id="su-compare-do">Compare</button>
            <button type="button" id="su-compare-close">Close</button>
          </div>
          <div id="su-compare-result" class="su-author-compare-result"></div>
        </div>
      `;
      document.body.appendChild(overlay);
      overlay.querySelector(".su-author-compare-backdrop").addEventListener("click", () => { overlay.classList.remove("su-visible"); });
      overlay.querySelector("#su-compare-close").addEventListener("click", () => { overlay.classList.remove("su-visible"); });
      overlay.querySelector("#su-compare-do").addEventListener("click", async () => {
        const urlInput = overlay.querySelector("#su-compare-url-b");
        const url = (urlInput?.value || "").trim();
        let parsed;
        try {
          parsed = url ? new URL(url) : null;
        } catch {
          parsed = null;
        }
        if (!parsed || parsed.protocol !== "https:" || !isScholarHostname(parsed.hostname)) {
          const resultEl = overlay.querySelector("#su-compare-result");
          setCompareResultMessage(resultEl, "Please enter a Google Scholar author profile URL (https://scholar.google.[tld]/...).", "su-compare-error");
          return;
        }
        const resultEl = overlay.querySelector("#su-compare-result");
        const waitMs = await scholarCooldownLeftMs();
        if (waitMs > 0) {
          setCompareResultMessage(resultEl, `Google Scholar blocked a request a few minutes ago. Try again in ${Math.ceil(waitMs / 60000)} min.`, "su-compare-error");
          pauseForScholarCooldown(() => { overlay.querySelector("#su-compare-do")?.click(); });
          return;
        }
        setCompareResultMessage(resultEl, "Loading Author B...");
        try {
          // Scholar serves up to 100 profile rows per request, so 500 papers take 5 requests instead of 25, spaced
          // out, and the loop stops at the first CAPTCHA or rate-limit answer instead of retrying into it.
          const PAGE_SIZE = 100;
          const MAX_PAGES = 5;
          const PAGE_GAP_MS = 1200;
          const FETCH_TIMEOUT_MS = 12000;
          const fetchPage = async (cstart) => {
            const u = new URL(url);
            u.searchParams.set("cstart", String(cstart));
            u.searchParams.set("pagesize", String(PAGE_SIZE));
            const ctrl = new AbortController();
            const timer = setTimeout(() => ctrl.abort(), FETCH_TIMEOUT_MS);
            try {
              const res = await fetch(u.toString(), { credentials: "include", signal: ctrl.signal });
              const body = await res.text().catch(() => "");
              const blocked = classifyScholarResponse({ status: res.status, url: res.url, html: body });
              if (blocked) {
                const e = new Error(blocked === "captcha"
                  ? "Google Scholar is asking for a \"not a robot\" check. Open Scholar in a tab, complete it, then try again."
                  : "Google Scholar is limiting requests right now. Wait a few minutes, then try again.");
                e.scholarBlocked = blocked;
                scholarRetryAction = () => { overlay.querySelector("#su-compare-do")?.click(); };
                cooldownNoticeHidden = false;
                await noteScholarBlock(blocked);
                throw e;
              }
              if (!res.ok) throw new Error(`HTTP ${res.status}`);
              return body;
            } finally {
              clearTimeout(timer);
            }
          };
          const html0 = await fetchPage(0);
          const doc0 = new DOMParser().parseFromString(html0, "text/html");
          const nameB = (doc0.querySelector("#gsc_prf_in")?.textContent || "").trim() || "Author B";
          let allRows = Array.from(doc0.querySelectorAll(".gsc_a_tr"));
          const rowId = (tr) => tr.getAttribute("data-row") || tr.querySelector(".gsc_a_at")?.getAttribute("href") || tr.textContent?.slice(0, 80) || "";
          for (let page = 1; page < MAX_PAGES; page++) {
            const cstart = page * PAGE_SIZE;
            setCompareResultMessage(resultEl, `Loading Author B... (${allRows.length} papers so far)`);
            await new Promise((resolve) => setTimeout(resolve, PAGE_GAP_MS));
            const html = await fetchPage(cstart);
            const doc = new DOMParser().parseFromString(html, "text/html");
            const rows = Array.from(doc.querySelectorAll(".gsc_a_tr"));
            if (rows.length === 0) break;
            if (allRows.length > 0 && rows.length > 0 && rowId(rows[0]) === rowId(allRows[0])) {
              break;
            }
            allRows = allRows.concat(rows);
            if (rows.length < PAGE_SIZE) break;
          }
          const stateB = {
            authorVariations: nameB ? generateAuthorNameVariations(nameB) : [],
            qIndex: (state && state.qIndex) || null
          };
          const statsB = computeAuthorStats(allRows, stateB, "all");
          const { results, isAuthorProfile } = scanResults();
          const statsA = isAuthorProfile && results.length ? computeAuthorStats(results, state, "all") : null;
          const nameA = (state && state.authorVariations && state.authorVariations[0]) || extractAuthorName() || "Author A";
          const table = buildAuthorCompareTable(nameA, statsA, nameB, statsB);
          if (resultEl) resultEl.innerHTML = table;
        } catch (err) {
          const msg = err?.scholarBlocked ? String(err.message) : `Could not load profile: ${String(err?.message || err)}`;
          setCompareResultMessage(resultEl, msg, "su-compare-error");
        }
      });
    }
    const nameA = (state?.authorVariations && state.authorVariations[0]) || extractAuthorName() || "Current author";
    const nameAEl = overlay.querySelector("#su-compare-name-a");
    if (nameAEl) nameAEl.textContent = nameA;
    overlay.querySelector("#su-compare-url-b").value = "";
    overlay.querySelector("#su-compare-result").innerHTML = "";
    overlay.classList.add("su-visible");
    overlay.querySelector("#su-compare-url-b")?.focus();
  }
  function buildAuthorCompareTable(nameA, statsA, nameB, statsB) {
    const s = (st) => (st && typeof st === "object" ? st : null);
    const n = (v) => (v != null && !Number.isNaN(v) ? Number(v) : 0);
    const a = s(statsA);
    const b = s(statsB);
    const rows = [
      ["Total publications", n(a?.totalPublications), n(b?.totalPublications)],
      ["Total citations", n(a?.totalCitations), n(b?.totalCitations)],
      ["Most cited (single paper)", n(a?.mostCited), n(b?.mostCited)],
      ["First-author papers", n(a?.firstAuthor), n(b?.firstAuthor)],
      ["Last-author papers", n(a?.lastAuthor), n(b?.lastAuthor)],
      ["Solo-authored papers", n(a?.soloAuthored), n(b?.soloAuthored)],
      ["Q1 papers", n(a?.qualityCounts?.q1), n(b?.qualityCounts?.q1)],
      ["Last 5 years", n(a?.recentActivity?.last5Years), n(b?.recentActivity?.last5Years)]
    ];
    return `
      <table class="su-author-compare-table">
        <thead><tr><th>Metric</th><th>${escapeHtml(nameA)}</th><th>${escapeHtml(nameB)}</th></tr></thead>
        <tbody>
          ${rows.map(([label, valA, valB]) => `<tr><td>${escapeHtml(label)}</td><td>${valA}</td><td>${valB}</td></tr>`).join("")}
        </tbody>
      </table>
    `;
  }
  function setCompareResultMessage(resultEl, message, className = "") {
    if (!resultEl) return;
    resultEl.textContent = "";
    const p = document.createElement("p");
    if (className) p.className = className;
    p.textContent = String(message || "");
    resultEl.appendChild(p);
  }
  function sameFlatObject(a, b) {
    const left = a && typeof a === "object" ? a : {};
    const right = b && typeof b === "object" ? b : {};
    const leftKeys = Object.keys(left);
    const rightKeys = Object.keys(right);
    if (leftKeys.length !== rightKeys.length) return false;
    for (const key of leftKeys) {
      const lv = left[key];
      const rv = right[key];
      if (!rv) return false;
      if (lv.author !== rv.author || lv.year !== rv.year || lv.title !== rv.title) return false;
    }
    return true;
  }
  function closePoPOverlay() {
    const overlay = document.getElementById("su-pop-overlay");
    if (overlay) overlay.classList.remove("su-visible");
  }
  function bindPoPOverlayEvents(overlay) {
    if (!overlay || overlay.__suPopBound) return;
    overlay.__suPopBound = true;
    overlay.addEventListener("click", (e) => {
      if (e.target.closest("[data-pop-close]")) {
        closePoPOverlay();
        return;
      }
      const peersBtn = e.target.closest("[data-pop-peers]");
      if (peersBtn) {
        const kind = String(peersBtn.dataset.popPeers || "");
        loadPopPeers({ force: kind === "refresh" });
        return;
      }
      const exportBtn = e.target.closest("[data-pop-export]");
      if (exportBtn) {
        const kind = String(exportBtn.dataset.popExport || "");
        const payload = window.suPopOverlayData || null;
        if (!payload) return;
        if (kind === "metrics-csv") exportPoPMetricsCsv(payload);
        if (kind === "papers-csv") exportPoPPapersCsv(payload);
        if (kind === "json") exportPoPJson(payload);
        if (kind === "md") exportPoPMarkdown(payload);
      }
    });
    overlay.addEventListener("change", (e) => {
      const select = e.target.closest("[data-pop-peer-select]");
      if (!select) return;
      if (select.dataset.popPeerSelect === "concept") {
        const preset = select.value;
        setPopPeerConfig({ preset });
        window.suPopPeerState = {};
      } else if (select.dataset.popPeerSelect === "window") {
        const yearWindow = Math.max(0, Math.min(2, Number(select.value) || 0));
        setPopPeerConfig({ yearWindow });
        window.suPopPeerState = {};
      }
      renderPoPOverlay(window.suFullAuthorStats || {});
    });
    overlay.addEventListener("input", (e) => {
      const input = e.target.closest("[data-pop-peer-custom]");
      if (!input) return;
      setPopPeerConfig({ customConcepts: input.value || "" });
      window.suPopPeerState = {};
      if (overlay.__suPopInputTimer) clearTimeout(overlay.__suPopInputTimer);
      overlay.__suPopInputTimer = setTimeout(() => {
        renderPoPOverlay(window.suFullAuthorStats || {});
      }, 200);
    });
    overlay.addEventListener("mouseenter", (e) => {
      const item = e.target.closest(".su-stat-item-with-tooltip[data-stat-tooltip]");
      if (!item) return;
      const tip = item.querySelector(".su-author-stat-tooltip");
      if (tip) tip.classList.add("su-author-stat-tooltip-visible");
    }, true);
    overlay.addEventListener("mouseleave", (e) => {
      const item = e.target.closest(".su-stat-item-with-tooltip[data-stat-tooltip]");
      if (!item) return;
      const tip = item.querySelector(".su-author-stat-tooltip");
      if (tip) tip.classList.remove("su-author-stat-tooltip-visible");
    }, true);
  }
  function ensurePoPOverlay() {
    let overlay = document.getElementById("su-pop-overlay");
    if (overlay) {
      bindPoPOverlayEvents(overlay);
      return overlay;
    }
    overlay = document.createElement("div");
    overlay.id = "su-pop-overlay";
    overlay.className = "su-pop-overlay";
    overlay.innerHTML = `
      <div class="su-pop-backdrop" data-pop-close="1"></div>
      <div class="su-pop-panel">
        <div class="su-pop-header">
          <div>
            <h3 class="su-pop-title">Publish or Perish report</h3>
            <div class="su-pop-subtitle">Local-only metrics based on loaded papers.</div>
          </div>
          <button type="button" class="su-pop-close" data-pop-close="1">Close</button>
        </div>
        <div id="su-pop-content" class="su-pop-content"></div>
      </div>
    `;
    document.body.appendChild(overlay);
    bindPoPOverlayEvents(overlay);
    return overlay;
  }
  function formatPopValue(val, digits = 2) {
    if (val == null || val === "") return "—";
    const num = Number(val);
    if (!Number.isFinite(num)) return String(val);
    if (Number.isInteger(num)) return String(num);
    return num.toFixed(digits);
  }
  function buildPoPTooltips(metrics) {
    const years = metrics?.yearsSinceFirst || "n";
    return {
      citesPerYear: `<strong>Cites/year</strong><br>Total citations / years since first publication (${years}).`,
      citesPerPaperMean: `<strong>Cites/paper (mean)</strong><br>Mean citations per paper.`,
      citesPerPaperMedian: `<strong>Cites/paper (median)</strong><br>Median citations per paper.`,
      citesPerPaperMode: `<strong>Cites/paper (mode)</strong><br>Most frequent citation count.`,
      citesPerAuthor: `<strong>Cites/author</strong><br>Total citations / total authors across all papers.`,
      papersPerAuthor: `<strong>Papers/author</strong><br>Total papers / total authors across all papers.`,
      authorsPerPaperMean: `<strong>Authors/paper (mean)</strong><br>Mean authors per paper.`,
      authorsPerPaperMedian: `<strong>Authors/paper (median)</strong><br>Median authors per paper.`,
      authorsPerPaperMode: `<strong>Authors/paper (mode)</strong><br>Most frequent team size.`,
      hIndex: `<strong>h-index</strong><br>Largest h such that h papers have ≥ h citations.`,
      gIndex: `<strong>g-index</strong><br>Largest g such that the top g papers have ≥ g² citations.`,
      hINorm: `<strong>hI,norm</strong><br>Compute citations per author for each paper, then apply h-index.`,
      hIAnnual: `<strong>hI,annual</strong><br>hI,norm / years since first publication (${years}).`,
      hAIndex: `<strong>hA-index</strong><br>h / avg. authors in the h-core.`,
      eIndex: `<strong>e-index</strong><br>Excess citations in the h-core: √(Σ h-core cites − h²).`,
      awcr: `<strong>AWCR</strong><br>Sum of citations / (age in years) per paper.`,
      awcrpA: `<strong>AWCR/author</strong><br>AWCR divided by total authors.`,
      awIndex: `<strong>AW-index</strong><br>sqrt(AWCR).`,
      hContemporary: `<strong>Contemporary h</strong><br>Score = (4 / age) × cites; apply h-index.`,
      acc: `<strong>ACC</strong><br>Count of papers with ≥1/2/5/10/20 citations.`
    };
  }
  function buildPoPPeersSection(stats) {
    const cfg = getPopPeerConfig();
    const startYear = Number(stats?.firstYear) || null;
    const state = window.suPopPeerState || {};
    const isActiveYear = state.year && startYear && state.year === startYear;
    const loading = isActiveYear && state.loading;
    const error = isActiveYear ? state.error : "";
    const peers = isActiveYear && Array.isArray(state.data) ? state.data : [];
    const hasSearched = !!(isActiveYear && state.hasSearched);
    const yearWindow = isActiveYear && state.yearWindow != null ? Number(state.yearWindow) || 0 : cfg.yearWindow;
    const scanned = isActiveYear ? state.scanned : null;
    const pages = isActiveYear ? state.pages : null;
    const status = isActiveYear ? state.status : "";
    const scannedWorks = isActiveYear ? state.scannedWorks : null;
    const candidateCount = isActiveYear ? state.candidateCount : null;
    const conceptName = (isActiveYear && state.conceptName) ? state.conceptName : "Information Systems";
    const conceptList = isActiveYear && Array.isArray(state.concepts) ? state.concepts.filter(Boolean) : getPopPeerConceptQueries(cfg);
    const metaBits = [];
    if (scanned) metaBits.push(`${scanned} authors scanned`);
    if (scannedWorks) metaBits.push(`${scannedWorks} works scanned`);
    if (candidateCount) metaBits.push(`${candidateCount} candidates`);
    if (pages) metaBits.push(`${pages} page${pages === 1 ? "" : "s"}`);
    const meta = metaBits.length ? `(${metaBits.join(", ")})` : "";
    const btnLabel = loading ? "Loading peers…" : (startYear ? `Find peers for ${startYear}` : "Find peers");
    const refreshBtn = peers.length ? `<button type="button" class="${CLS_BTN_SEC}" data-pop-peers="refresh" ${loading ? "disabled" : ""}>Refresh</button>` : "";
    const disabledAttr = startYear && !loading ? "" : "disabled";
    const yearRange = startYear && yearWindow ? `${startYear - yearWindow}–${startYear + yearWindow}` : (startYear || "—");
    const conceptsLabel = conceptList.length ? conceptList.join(", ") : conceptName;
    const note = `Data via OpenAlex concepts "${escapeHtml(conceptsLabel)}". Start year range: ${yearRange}. Inferred from OpenAlex counts_by_year; list may be incomplete.`;
    const displayPeers = peers.slice(0, 40);
    const showingLine = peers.length > 40 ? `Showing top 40 of ${peers.length}.` : "";
    let bodyHtml;
    if (!startYear) {
      bodyHtml = `<div class="su-pop-peers-empty">Start year unavailable for this author.</div>`;
    } else if (loading) {
      const statusLine = status ? `<div class="su-pop-peers-status">${escapeHtml(status)}</div>` : "";
      bodyHtml = `<div class="su-pop-peers-loading">Searching OpenAlex…</div>${statusLine}`;
    } else if (error) {
      bodyHtml = `<div class="su-pop-peers-error">${escapeHtml(error)}</div>`;
    } else if (peers.length) {
      const rows = displayPeers.map((p) => {
        const oaLink = safeHref(p.id) ? `<a href="${escapeHtml(safeHref(p.id))}" target="_blank" rel="noopener">OpenAlex</a>` : "";
        const scholarQuery = p.name ? `https://scholar.google.com/citations?view_op=search_authors&mauthors=${encodeURIComponent(p.name)}` : "";
        const scholarLink = scholarQuery ? `<a href="${scholarQuery}" target="_blank" rel="noopener">Scholar</a>` : "";
        const links = [oaLink, scholarLink].filter(Boolean).join(" · ");
        return `<tr>
          <td>${escapeHtml(p.name || "")}</td>
          <td>${escapeHtml(p.institution || "")}</td>
          <td>${p.firstYear || "—"}</td>
          <td>${p.worksCount || 0}</td>
          <td>${p.citedByCount || 0}</td>
          <td>${p.hIndex ?? "—"}</td>
          <td>${links}</td>
        </tr>`;
      }).join("");
      bodyHtml = `
        <div class="su-pop-peers-meta">Found ${peers.length} peers ${meta} ${showingLine}</div>
        <div class="su-pop-table-wrap">
          <table class="su-pop-table su-pop-peers-table">
            <thead>
              <tr>
                <th>Name</th>
                <th>Institution</th>
                <th>Start</th>
                <th>Works</th>
                <th>Cites</th>
                <th>h-index</th>
                <th>Links</th>
              </tr>
            </thead>
            <tbody>${rows}</tbody>
          </table>
        </div>`;
    } else {
      bodyHtml = hasSearched
        ? `<div class="su-pop-peers-empty">No peers found for ${yearRange}. Try refresh or broaden the concept.</div>`
        : `<div class="su-pop-peers-empty">No peers loaded yet. Click “Find peers” to search.</div>`;
    }
    return `
      <div class="su-pop-section su-pop-peers">
        <div class="su-pop-section-title">Peer comparison (${escapeHtml(cfg.preset || "Field")})</div>
        <div class="su-pop-peers-controls">
          <label class="su-pop-peers-label">Field</label>
          <select class="su-pop-peers-select" data-pop-peer-select="concept">
            ${Object.keys(POP_CONCEPT_PRESETS).map((name) => {
              const selected = cfg.preset === name ? "selected" : "";
              return `<option value="${escapeHtml(name)}" ${selected}>${escapeHtml(name)}</option>`;
            }).join("")}
          </select>
          <input type="text" class="su-pop-peers-input" data-pop-peer-custom placeholder="Custom concepts (comma-separated)" value="${escapeHtml(cfg.customConcepts || "")}" ${cfg.preset === "Custom…" ? "" : "style=\"display:none\""} />
          <label class="su-pop-peers-label">± years</label>
          <select class="su-pop-peers-select" data-pop-peer-select="window">
            ${[0,1,2].map((w) => `<option value="${w}" ${w === cfg.yearWindow ? "selected" : ""}>${w}</option>`).join("")}
          </select>
          <button type="button" class="su-graph-btn" data-pop-peers="load" ${disabledAttr}>${btnLabel}</button>
          ${refreshBtn}
        </div>
        <div class="su-pop-peers-note">${note}</div>
        <div class="su-pop-peers-content">${bodyHtml}</div>
      </div>
    `;
  }
  function renderPoPOverlay(stats) {
    const overlay = ensurePoPOverlay();
    const content = overlay.querySelector("#su-pop-content");
    if (!content) return;
    let metrics;
    try {
      metrics = getPoPMetricsCached(stats);
    } catch (_) {
      metrics = null;
    }
    const authorName = (window.suState?.authorVariations?.[0] || extractAuthorName() || "Author").trim();
    if (!metrics) {
      content.innerHTML = `<div class="su-pop-empty">No publication data available.</div>`;
      window.suPopOverlayData = null;
      return;
    }
    const tips = buildPoPTooltips(metrics);
    const partial = window.suState?.authorStatsPartial;
    const papers = Array.isArray(stats.papers) ? stats.papers : [];
    const rows = papers.slice().sort((a, b) => (b.citations || 0) - (a.citations || 0));
    const summaryItems = [
      ["Total papers", metrics.totalPubs],
      ["Total cites", metrics.totalCites],
      ["h-index", metrics.hIndex],
      ["g-index", metrics.gIndex ?? "—"],
      ["hI,norm", metrics.hINorm],
      ["hI,annual", formatPopValue(metrics.hIAnnual, 3)],
      ["hA-index", formatPopValue(metrics.hAIndex, 3)],
      ["AWCR", formatPopValue(metrics.awcr, 2)],
      ["AW-index", formatPopValue(metrics.awIndex, 2)],
      ["Contemporary h", metrics.hContemporary]
    ];
    const acc = metrics.acc || {};
    const accLine = `≥1: ${acc.c1 ?? 0} · ≥2: ${acc.c2 ?? 0} · ≥5: ${acc.c5 ?? 0} · ≥10: ${acc.c10 ?? 0} · ≥20: ${acc.c20 ?? 0}`;
    let peersHtml;
    try {
      peersHtml = buildPoPPeersSection(stats);
    } catch (_) {
      peersHtml = `
        <div class="su-pop-section su-pop-peers">
          <div class="su-pop-section-title">Peer comparison (Information Systems)</div>
          <div class="su-pop-peers-error">Unable to render peer comparison.</div>
        </div>`;
    }
    content.innerHTML = `
      ${partial ? `<div class="su-pop-warning">Partial data: stats based on loaded papers only. Use “Load all for full stats” to complete.</div>` : ""}
      <div class="su-pop-actions">
        <button type="button" class="su-graph-btn" data-pop-export="metrics-csv">Export metrics CSV</button>
        <button type="button" class="${CLS_BTN_SEC}" data-pop-export="papers-csv">Export papers CSV</button>
        <button type="button" class="${CLS_BTN_SEC}" data-pop-export="json">Export JSON</button>
        <button type="button" class="${CLS_BTN_SEC}" data-pop-export="md">Export report (MD)</button>
      </div>
      <div class="su-pop-summary">
        ${summaryItems.map(([label, val]) => `<div class="su-pop-card"><span>${label}</span><strong>${formatPopValue(val, 2)}</strong></div>`).join("")}
      </div>
      <div class="su-pop-section">
        <div class="su-pop-section-title">Publish or Perish metrics</div>
        <table class="su-pop-table">
          <thead><tr><th>Metric</th><th>Value</th></tr></thead>
          <tbody>
            ${[
              ["Cites/year", formatPopValue(metrics.citesPerYear, 2), tips.citesPerYear],
              ["Cites/paper (mean)", formatPopValue(metrics.citesPerPaperMean, 2), tips.citesPerPaperMean],
              ["Cites/paper (median)", formatPopValue(metrics.citesPerPaperMedian, 2), tips.citesPerPaperMedian],
              ["Cites/paper (mode)", formatPopValue(metrics.citesPerPaperMode, 2), tips.citesPerPaperMode],
              ["Cites/author", formatPopValue(metrics.citesPerAuthor, 3), tips.citesPerAuthor],
              ["Papers/author", formatPopValue(metrics.papersPerAuthor, 4), tips.papersPerAuthor],
              ["Authors/paper (mean)", formatPopValue(metrics.authorsPerPaperMean, 2), tips.authorsPerPaperMean],
              ["Authors/paper (median)", formatPopValue(metrics.authorsPerPaperMedian, 2), tips.authorsPerPaperMedian],
              ["Authors/paper (mode)", formatPopValue(metrics.authorsPerPaperMode, 2), tips.authorsPerPaperMode],
              ["h-index", metrics.hIndex, tips.hIndex],
              ["g-index", metrics.gIndex ?? "—", tips.gIndex],
              ["hI,norm", metrics.hINorm, tips.hINorm],
              ["hI,annual", formatPopValue(metrics.hIAnnual, 3), tips.hIAnnual],
              ["hA-index", formatPopValue(metrics.hAIndex, 3), tips.hAIndex],
              ["e-index", metrics.eIndex ?? "—", tips.eIndex],
              ["AWCR", formatPopValue(metrics.awcr, 2), tips.awcr],
              ["AWCR/author", formatPopValue(metrics.awcrpA, 3), tips.awcrpA],
              ["AW-index", formatPopValue(metrics.awIndex, 2), tips.awIndex],
              ["Contemporary h", metrics.hContemporary, tips.hContemporary]
            ].map(([label, val, tip]) => `
              <tr>
                <td><span class="su-stat-item-with-tooltip" data-stat-tooltip="1">${label}${tip ? `<span class="su-author-stat-tooltip">${tip}</span>` : ""}</span></td>
                <td>${val}</td>
              </tr>
            `).join("")}
          </tbody>
        </table>
      </div>
      <div class="su-pop-section">
        <div class="su-pop-section-title">ACC thresholds</div>
        <div class="su-pop-acc">${accLine}</div>
      </div>
      ${peersHtml}
      <div class="su-pop-section">
        <div class="su-pop-section-title">Papers (sorted by citations)</div>
        <div class="su-pop-table-wrap">
          <table class="su-pop-table su-pop-table-papers">
            <thead>
              <tr>
                <th>Title</th>
                <th>Year</th>
                <th>Cites</th>
                <th>Cites/yr</th>
                <th>Authors</th>
                <th>DOI</th>
                <th>URL</th>
              </tr>
            </thead>
            <tbody>
              ${rows.map((p) => {
                const cpy = computeVelocityValue(p.citations, p.year);
                const url = safeHref(p.url) ? `<a href="${escapeHtml(safeHref(p.url))}" target="_blank" rel="noopener">link</a>` : "";
                return `<tr>
                  <td>${escapeHtml(p.title || "")}</td>
                  <td>${p.year || "—"}</td>
                  <td>${Number(p.citations) || 0}</td>
                  <td>${cpy?.velocity != null ? cpy.velocity.toFixed(2) : "—"}</td>
                  <td>${p.authorsCount || 1}</td>
                  <td>${escapeHtml(p.doi || "")}</td>
                  <td>${url}</td>
                </tr>`;
              }).join("")}
            </tbody>
          </table>
        </div>
      </div>
    `;
    window.suPopOverlayData = {
      authorName,
      metrics,
      papers: rows
    };
  }
  async function loadPopPeers({ force = false } = {}) {
    const stats = window.suFullAuthorStats;
    const startYear = Number(stats?.firstYear) || null;
    if (!stats || !startYear) {
      window.suPopPeerState = { year: startYear, loading: false, error: "Author start year not available." };
      try { renderPoPOverlay(stats || {}); } catch (_) {}
      return;
    }
    const cfg = getPopPeerConfig();
    const yearWindow = Number.isFinite(cfg.yearWindow) ? Math.max(0, Math.min(2, cfg.yearWindow)) : 2;
    const perPage = 200;
    const conceptQueries = getPopPeerConceptQueries(cfg);
    if (!conceptQueries.length) {
      window.suPopPeerState = { year: startYear, loading: false, error: "Please select a field or enter custom concepts.", hasSearched: true };
      try { renderPoPOverlay(stats || {}); } catch (_) {}
      return;
    }
    const conceptKey = conceptQueries.map((c) => String(c).toLowerCase().replace(/\s+/g, "_")).join("+");
    const years = [startYear - yearWindow, startYear, startYear + yearWindow].filter((y) => Number.isFinite(y));
    const pagesPerYear = 2;
    const maxCandidates = 200;
    const concurrency = 3;
    const requestId = `${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
    const updateState = (next) => {
      if (window.suPopPeerState?.requestId && window.suPopPeerState.requestId !== requestId) return;
      window.suPopPeerState = { year: startYear, requestId, yearWindow, ...next };
      try { renderPoPOverlay(stats); } catch (_) {}
    };
    window.suPopPeerState = { year: startYear, loading: true, requestId, yearWindow };
    try { renderPoPOverlay(stats); } catch (_) {}
    const timeoutId = setTimeout(() => {
      updateState({ loading: false, error: "Peer search timed out. Please try again." });
    }, 45000);
    try {
      const cache = await getPopPeerCache();
      const cacheKey = `is|${startYear}|w${yearWindow}|c${conceptKey}|y${years.join("-")}|py${pagesPerYear}|n${maxCandidates}`;
      const cached = cache.peers?.[cacheKey];
      if (!force && cached?.data && cached.ts && (Date.now() - cached.ts < POP_PEER_TTL_MS)) {
        clearTimeout(timeoutId);
        updateState({
          loading: false,
          data: cached.data,
          scanned: cached.scanned,
          pages: cached.pages,
          conceptName: cached.conceptName || "Information Systems",
          concepts: Array.isArray(cached.concepts) ? cached.concepts : [],
          scannedWorks: cached.scannedWorks,
          candidateCount: cached.candidateCount,
          source: "cache",
          hasSearched: true
        });
        return;
      }
      const conceptInfos = await Promise.all(conceptQueries.map((q) => getOpenAlexConceptInfo(q)));
      const concepts = conceptInfos.filter((c) => c && c.id);
      if (!concepts.length) {
        clearTimeout(timeoutId);
        updateState({ loading: false, error: "OpenAlex concept lookup failed.", hasSearched: true });
        return;
      }
      updateState({ loading: true, status: "Scanning papers..." });
      const candidateRes = await fetchCandidateAuthorsFromWorks(concepts, years, { perPage, pagesPerYear });
      if (candidateRes.error) {
        clearTimeout(timeoutId);
        updateState({ loading: false, error: candidateRes.error, hasSearched: true });
        return;
      }
      if (!candidateRes.authors || candidateRes.authors.length === 0) {
        clearTimeout(timeoutId);
        updateState({ loading: false, error: "No authors returned from OpenAlex works. Try again later.", hasSearched: true });
        return;
      }
      const allCandidates = candidateRes.authors || [];
      const scannedAuthors = allCandidates.length;
      const candidateList = allCandidates.slice(0, maxCandidates);
      updateState({ loading: true, status: `Checking ${candidateList.length} authors...`, scanned: scannedAuthors, scannedWorks: candidateRes.scannedWorks, candidateCount: candidateList.length });
      const mapWithConcurrency = async (items, limit, worker) => {
        const results = [];
        let idx = 0;
        const runners = Array.from({ length: Math.max(1, limit) }, async () => {
          while (idx < items.length) {
            const current = items[idx++];
            try {
              const out = await worker(current);
              if (out) results.push(out);
            } catch (_) {}
          }
        });
        await Promise.all(runners);
        return results;
      };
      const withFirstYear = await mapWithConcurrency(candidateList, concurrency, async (cand) => {
        const firstYear = await fetchOpenAlexAuthorFirstYear(cand.id);
        return { ...cand, firstYear };
      });
      const missingCount = withFirstYear.filter((c) => !c.firstYear).length;
      if (candidateList.length && missingCount / candidateList.length > 0.8) {
        clearTimeout(timeoutId);
        updateState({ loading: false, error: "OpenAlex author-year lookups failed. Try again later.", hasSearched: true });
        return;
      }
      const minYear = startYear - yearWindow;
      const maxYear = startYear + yearWindow;
      const inWindow = withFirstYear.filter((c) => c.firstYear && c.firstYear >= minYear && c.firstYear <= maxYear);
      updateState({ loading: true, status: `Loading metrics for ${inWindow.length} peers...`, scanned: scannedAuthors, scannedWorks: candidateRes.scannedWorks, candidateCount: candidateList.length });
      const enriched = await mapWithConcurrency(inWindow, concurrency, async (cand) => {
        const raw = await fetchOpenAlexAuthorById(cand.id);
        const compact = compactOpenAlexAuthor(raw || {});
        return {
          ...compact,
          id: cand.id,
          name: cand.name || compact?.name || "",
          firstYear: cand.firstYear,
          sampleCount: cand.count
        };
      });
      const peers = enriched.filter((p) => p && p.firstYear != null);
      cache.peers[cacheKey] = {
        ts: Date.now(),
        data: peers,
        scanned: scannedAuthors,
        pages: pagesPerYear * years.length * concepts.length,
        conceptName: concepts[0]?.displayName || "Information Systems",
        conceptId: concepts[0]?.id || "",
        concepts: concepts.map((c) => c.displayName || c.name || "").filter(Boolean),
        scannedWorks: candidateRes.scannedWorks,
        candidateCount: candidateList.length
      };
      schedulePopPeerCacheSave();
      clearTimeout(timeoutId);
      updateState({
        loading: false,
        data: peers,
        scanned: scannedAuthors,
        pages: pagesPerYear * years.length * concepts.length,
        conceptName: concepts[0]?.displayName || "Information Systems",
        concepts: concepts.map((c) => c.displayName || c.name || "").filter(Boolean),
        scannedWorks: candidateRes.scannedWorks,
        candidateCount: candidateList.length,
        source: "openalex",
        hasSearched: true
      });
    } catch (err) {
      clearTimeout(timeoutId);
      updateState({ loading: false, error: "Failed to load peers from OpenAlex.", hasSearched: true });
    }
  }
  function openPoPOverlay() {
    const stats = window.suFullAuthorStats;
    if (!stats) return;
    const toggles = window.suState?.authorFeatureToggles || DEFAULT_AUTHOR_FEATURE_TOGGLES;
    const settings = window.suState?.settings || {};
    if (settings.showResearchIntel === false || toggles.researchIntel === false) return;
    const overlay = ensurePoPOverlay();
    overlay.classList.add("su-visible");
    renderPoPOverlay(stats);
  }
  function exportPoPMetricsCsv(payload) {
    const { authorName, metrics } = payload;
    if (!metrics) return;
    const rows = [
      ["Metric", "Value"],
      ["Total papers", metrics.totalPubs],
      ["Total citations", metrics.totalCites],
      ["Cites/year", metrics.citesPerYear],
      ["Cites/paper (mean)", metrics.citesPerPaperMean],
      ["Cites/paper (median)", metrics.citesPerPaperMedian],
      ["Cites/paper (mode)", metrics.citesPerPaperMode ?? ""],
      ["Cites/author", metrics.citesPerAuthor],
      ["Papers/author", metrics.papersPerAuthor],
      ["Authors/paper (mean)", metrics.authorsPerPaperMean],
      ["Authors/paper (median)", metrics.authorsPerPaperMedian],
      ["Authors/paper (mode)", metrics.authorsPerPaperMode ?? ""],
      ["h-index", metrics.hIndex],
      ["g-index", metrics.gIndex ?? ""],
      ["hI,norm", metrics.hINorm],
      ["hI,annual", metrics.hIAnnual],
      ["hA-index", metrics.hAIndex ?? ""],
      ["e-index", metrics.eIndex ?? ""],
      ["AWCR", metrics.awcr],
      ["AWCR/author", metrics.awcrpA],
      ["AW-index", metrics.awIndex],
      ["Contemporary h", metrics.hContemporary],
      ["ACC >=1", metrics.acc?.c1 ?? 0],
      ["ACC >=2", metrics.acc?.c2 ?? 0],
      ["ACC >=5", metrics.acc?.c5 ?? 0],
      ["ACC >=10", metrics.acc?.c10 ?? 0],
      ["ACC >=20", metrics.acc?.c20 ?? 0]
    ];
    const csv = rows.map((r) => r.map(csvEscape).join(",")).join("\n");
    downloadBlob(`${authorName.replace(/[^a-z0-9]+/gi, "-").toLowerCase()}-pop-metrics.csv`, "text/csv;charset=utf-8", csv);
  }
  function exportPoPPapersCsv(payload) {
    const { authorName, papers } = payload;
    const rows = [["Title", "Year", "Citations", "Cites/Year", "Authors", "DOI", "URL", "Cluster ID"]];
    for (const p of papers || []) {
      const cpy = computeVelocityValue(p.citations, p.year);
      rows.push([
        p.title || "",
        p.year || "",
        Number(p.citations) || 0,
        cpy?.velocity != null ? cpy.velocity.toFixed(2) : "",
        p.authorsCount || 1,
        p.doi || "",
        p.url || "",
        p.clusterId || ""
      ]);
    }
    const csv = rows.map((r) => r.map(csvEscape).join(",")).join("\n");
    downloadBlob(`${authorName.replace(/[^a-z0-9]+/gi, "-").toLowerCase()}-pop-papers.csv`, "text/csv;charset=utf-8", csv);
  }
  function exportPoPJson(payload) {
    const { authorName, metrics, papers } = payload;
    const json = JSON.stringify({
      author: authorName,
      exportedAt: new Date().toISOString(),
      metrics,
      papers
    }, null, 2);
    downloadBlob(`${authorName.replace(/[^a-z0-9]+/gi, "-").toLowerCase()}-pop-report.json`, "application/json", json);
  }
  // Only the eager "match found" summary-card logic lives here — it runs on
  // every author-page visit (see ensureGenealogyMatchAsync's call site in
  // renderRightPanel). The tree traversal, edges dataset, and overlay
  // rendering only matter to the minority of users who open the Lineage
  // view, so that code is lazy-loaded from src/content/genealogy-lineage.js
  // — see getLineageOverlay() below and its call sites.
  const GENEALOGY_SOURCES = {
    merged: {
      label: "Unified genealogy (AFT + SE + Econ + OAI)",
      namesUrl: "src/data/genealogy_merged.names.json.gz",
      edgesUrl: "src/data/genealogy_merged.edges.bin.gz"
    }
  };
  function getGenealogyDataState() {
    if (!window.suGenealogyData) {
      window.suGenealogyData = { datasets: {} };
    }
    return window.suGenealogyData;
  }
  function getGenealogyDatasetState(key) {
    const root = getGenealogyDataState();
    if (!root.datasets[key]) {
      root.datasets[key] = {
        status: "idle",
        names: [],
        nameSearch: null,
        edgesLoaded: false,
        forward: null,
        reverse: null,
        orientation: null
      };
    }
    return root.datasets[key];
  }
  function getGenealogyMatchState() {
    if (!window.suGenealogyMatch) {
      window.suGenealogyMatch = { status: "idle", authorKey: "", matchIndex: null, matchName: "", datasetKey: "" };
    }
    return window.suGenealogyMatch;
  }
  async function fetchGzipText(url) {
    const res = await fetch(url);
    if (!res.ok) throw new Error(`Failed to load ${url}`);
    // The Edge package stores these files uncompressed (Edge refuses compressed files in a package).
    if (!url.endsWith(".gz") || !res.body || typeof DecompressionStream === "undefined") {
      return await res.text();
    }
    const stream = res.body.pipeThrough(new DecompressionStream("gzip"));
    return await new Response(stream).text();
  }
  function ensureGenealogyNamesLoaded(key) {
    const source = GENEALOGY_SOURCES[key];
    if (!source) return Promise.reject(new Error("Unknown genealogy source."));
    const data = getGenealogyDatasetState(key);
    if (data.status === "ready") return Promise.resolve(data);
    // Callers that arrive while the load is running wait for it. Before, they got the empty
    // dataset straight away, and a failed load left the status stuck on "loading" until reload.
    if (data.loading) return data.loading;
    data.status = "loading";
    data.loading = (async () => {
      try {
        const raw = await fetchGzipText(chrome.runtime.getURL(source.namesUrl));
        const parsed = JSON.parse(raw || "{}");
        const names = Array.isArray(parsed?.n) ? parsed.n : (parsed?.names || []);
        // Normalizing all 900,000 names into an index took about 3.5 s; the search normalizes only the names
        // that contain the author's surname (src/common/genealogy-search.js).
        data.names = names;
        data.nameSearch = buildNameSearch(names, normalizeAuthorName);
        data.status = "ready";
        return data;
      } catch (e) {
        data.status = "idle";
        throw e;
      } finally {
        data.loading = null;
      }
    })();
    return data.loading;
  }
  /** The author profile's "Look up lineage" button: start the match and show the loading state at once. */
  function startGenealogyLookup() {
    const authorName = (window.suState?.authorVariations?.[0] || extractAuthorName() || "").trim();
    const authorVariations = window.suState?.authorVariations || (authorName ? generateAuthorNameVariations(authorName) : []);
    if (!authorName) return;
    ensureGenealogyMatchAsync(authorName, authorVariations);
    if (window.suFullAuthorStats) renderRightPanel(window.suFullAuthorStats, window.suLastCoauthorsHtml || "");
  }
  function normalizeFullNameForMatch(name) {
    return stripTrailingSuffixTokens(stripNameCredentials(String(name || "")))
      .replace(/[^\p{L}\p{N}]+/gu, " ")
      .replace(/\s+/g, " ")
      .trim()
      .toLowerCase();
  }
  function resolveGenealogyMatch(authorName, authorVariations, data) {
    const variations = Array.isArray(authorVariations) && authorVariations.length
      ? authorVariations
      : (authorName ? generateAuthorNameVariations(authorName) : []);
    const normalized = variations.map((v) => normalizeAuthorName(v)).filter(Boolean);
    const search = data?.nameSearch;
    if (!search || !normalized.length) return null;
    for (const key of normalized) {
      const found = findNameIndices(search, key, normalizeAuthorName);
      if (!found.length) continue;
      if (found.length > 1) {
        const variationSet = new Set(variations.map((v) => normalizeFullNameForMatch(v)).filter(Boolean));
        const exactMatches = found.filter((idx) => variationSet.has(normalizeFullNameForMatch(data.names?.[idx] || "")));
        if (exactMatches.length === 1) return exactMatches[0];
        return null;
      }
      return found[0];
    }
    return null;
  }
  function ensureGenealogyMatchAsync(authorName, authorVariations) {
    if (!authorName) return;
    const match = getGenealogyMatchState();
    const authorKey = normalizeAuthorName(authorName);
    if (match.authorKey && match.authorKey !== authorKey) {
      match.status = "idle";
      match.matchIndex = null;
      match.matchName = "";
      match.datasetKey = "";
    }
    match.authorKey = authorKey;
    if (match.status === "loading" || match.status === "ready" || match.status === "unmatched") return;
    match.status = "loading";
    Promise.resolve()
      .then(async () => {
        const keys = Object.keys(GENEALOGY_SOURCES);
        for (const key of keys) {
          const data = await ensureGenealogyNamesLoaded(key);
          const idx = resolveGenealogyMatch(authorName, authorVariations, data);
          if (idx == null) continue;
          match.matchIndex = idx;
          match.matchName = data.names?.[idx] || authorName;
          match.datasetKey = key;
          match.status = "ready";
          return;
        }
        match.status = "unmatched";
        match.matchIndex = null;
        match.matchName = "";
        match.datasetKey = "";
      })
      .catch(() => {
        // The dataset could not be loaded: offer the lookup again instead of saying the name has no record.
        match.status = "idle";
        match.matchIndex = null;
        match.matchName = "";
        match.datasetKey = "";
      })
      .finally(() => {
        if (window.suFullAuthorStats) {
          renderRightPanel(window.suFullAuthorStats, window.suLastCoauthorsHtml || "");
        }
      });
  }
  // Tree traversal, edges dataset, and overlay rendering are lazy-loaded —
  // see src/content/genealogy-lineage.js. Cached after first load so
  // repeated opens on the same page don't re-import.
  let lineageOverlayInstance = null;
  async function getLineageOverlay() {
    if (!lineageOverlayInstance) {
      const { createLineageOverlay } = await importModuleWithRetry("dist/content/genealogy-lineage.js");
      lineageOverlayInstance = createLineageOverlay({
        escapeHtml,
        extractAuthorName,
        generateAuthorNameVariations,
        getGenealogyMatchState,
        ensureGenealogyNamesLoaded,
        resolveGenealogyMatch,
        getGenealogyDatasetState,
        GENEALOGY_SOURCES,
        CLS_BTN_SEC
      });
    }
    return lineageOverlayInstance;
  }
  async function openLineageOverlay() {
    const overlay = await getLineageOverlay();
    await overlay.open();
  }
  async function closeLineageOverlay() {
    const overlay = await getLineageOverlay();
    overlay.close();
  }
  const IDEA_LINEAGE_CACHE_MS = 6 * 60 * 60 * 1000;
  const IDEA_LINEAGE_CACHE_MAX_ENTRIES = 50;
  const IDEA_LINEAGE_MAX_NODES = 200;
  const IDEA_LINEAGE_MAX_EDGES = 400;
  const IDEA_LINEAGE_REF_LIMIT = 30;
  const IDEA_LINEAGE_CITE_LIMIT = 30;
  const IDEA_LINEAGE_CITE_DEPTH_LIMIT = 8;
  const IDEA_LINEAGE_BRANCH_THRESHOLD = 0.8;
  const S2_RATE_LIMIT_TTL_MS = 2 * 60 * 1000;
  const S2_RESOLVE_CACHE_MS = 24 * 60 * 60 * 1000;
  const S2_RESOLVE_NEGATIVE_CACHE_MS = 60 * 60 * 1000;
  let s2RateLimitUntil = 0;
  let s2RateLimitReason = "";
  const IDEA_LINEAGE_STOPWORDS = new Set([
    "the", "and", "for", "with", "from", "that", "this", "these", "those", "into", "onto", "over", "under",
    "of", "in", "on", "to", "a", "an", "by", "is", "are", "was", "were", "be", "as", "at", "it", "its",
    "we", "our", "their", "they", "you", "your", "can", "may", "might", "will", "would", "should", "could",
    "using", "use", "used", "via", "based", "approach", "method", "methods", "study", "studies", "results"
  ]);
  function getIdeaLineageCache() {
    if (!window.suIdeaLineageCache) window.suIdeaLineageCache = new Map();
    return window.suIdeaLineageCache;
  }
  // The 6h TTL above only hides stale entries at read time — nothing ever
  // removed them, so a session spent opening lineage on many distinct papers
  // grew this Map without bound. Evict oldest-inserted entries past the cap.
  function setIdeaLineageCacheEntry(cache, key, value) {
    if (!key) return;
    cache.delete(key);
    cache.set(key, value);
    while (cache.size > IDEA_LINEAGE_CACHE_MAX_ENTRIES) {
      const oldestKey = cache.keys().next().value;
      if (oldestKey === undefined) break;
      cache.delete(oldestKey);
    }
  }
  function getS2ResolveCache() {
    if (!window.suS2ResolveCache) window.suS2ResolveCache = new Map();
    return window.suS2ResolveCache;
  }
  function isS2RateLimited() {
    return Date.now() < s2RateLimitUntil;
  }
  function markS2RateLimited(reason) {
    s2RateLimitReason = String(reason || "").trim();
    s2RateLimitUntil = Date.now() + S2_RATE_LIMIT_TTL_MS;
  }
  function getS2RateLimitMessage() {
    if (!isS2RateLimited()) return "";
    const remaining = Math.max(0, s2RateLimitUntil - Date.now());
    const seconds = Math.max(1, Math.round(remaining / 1000));
    return `Semantic Scholar rate limited (retry in ~${seconds}s).`;
  }
  async function fetchSemanticScholarJson(url, { timeoutMs = 15000 } = {}) {
    if (!url) return null;
    if (isS2RateLimited()) return { __s2_error: "rate_limit" };
    try {
      const ctrl = new AbortController();
      const t = setTimeout(() => ctrl.abort(), timeoutMs);
      const res = await fetch(url, { credentials: "omit", signal: ctrl.signal });
      clearTimeout(t);
      if (res.status === 429) {
        const body = await res.text().catch(() => "");
        markS2RateLimited(body || "429");
        return { __s2_error: "rate_limit" };
      }
      if (res.ok) return await res.json();
      const text = await res.text().catch(() => "");
      if (/too many requests/i.test(text)) {
        markS2RateLimited(text);
        return { __s2_error: "rate_limit" };
      }
    } catch (_) {}
    try {
      const raw = await fetchExternalText(url, { timeoutMs, preferBackground: true });
      if (!raw) return null;
      if (/too many requests/i.test(raw)) {
        markS2RateLimited(raw);
        return { __s2_error: "rate_limit" };
      }
      return JSON.parse(raw);
    } catch (_) {}
    return null;
  }
  function normalizeS2AuthorList(authors) {
    if (!Array.isArray(authors)) return [];
    return authors.map((a) => String(a?.name || a || "").trim()).filter(Boolean);
  }
  function normalizeS2Paper(raw) {
    if (!raw || !raw.paperId) return null;
    return {
      paperId: String(raw.paperId),
      title: String(raw.title || "").trim(),
      year: Number(raw.year) || null,
      authors: normalizeS2AuthorList(raw.authors),
      abstract: String(raw.abstract || "").trim()
    };
  }
  function pickBestS2SearchResult(results, paper) {
    const targetTitle = normalizeText(paper?.title || "");
    const targetYear = Number(paper?.year) || null;
    const authorPart = String(paper?.authorsVenue || "").split(/\s*[-–—]\s*/)[0] || "";
    const authorTokens = authorPart
      .split(/\s*,\s*|\s+and\s+/i)
      .map((a) => a.trim().split(/\s+/).slice(-1)[0])
      .filter(Boolean)
      .map((a) => a.toLowerCase());
    let best = null;
    let bestScore = -1;
    for (const r of results) {
      const title = normalizeText(r?.title || "");
      const titleScore = targetTitle && title ? jaroWinkler(targetTitle, title) : 0;
      const yearScore = targetYear && r?.year
        ? (Number(r.year) === targetYear ? 1 : (Math.abs(Number(r.year) - targetYear) <= 1 ? 0.6 : 0))
        : 0.2;
      const authors = normalizeS2AuthorList(r?.authors);
      const authorScore = authorTokens.length && authors.length
        ? (authors.some((a) => authorTokens.includes(a.split(/\s+/).slice(-1)[0]?.toLowerCase())) ? 1 : 0)
        : 0;
      const score = titleScore * 0.7 + yearScore * 0.2 + authorScore * 0.1;
      if (score > bestScore) {
        bestScore = score;
        best = r;
      }
      if (titleScore >= 0.88 && !best) {
        best = r;
        bestScore = Math.max(bestScore, 0.55);
      }
    }
    return bestScore >= 0.52 ? best : null;
  }
  function simplifyTitleForS2(title) {
    const raw = String(title || "").replace(/^\[[^\]]+\]\s*/g, "").trim();
    if (!raw) return "";
    const parts = raw.split(/\s*[:–—-]\s+/);
    return parts[0] || raw;
  }
  function buildS2SearchQueries(paper) {
    const title = String(paper?.title || "").trim();
    const shortTitle = simplifyTitleForS2(title);
    const year = Number(paper?.year) || null;
    const authorPart = String(paper?.authorsVenue || "").split(/\s*[-–—]\s*/)[0] || "";
    const authorLast = authorPart
      .split(/\s*,\s*|\s+and\s+/i)
      .map((a) => a.trim().split(/\s+/).slice(-1)[0])
      .filter(Boolean)[0] || "";
    const queries = [];
    const push = (q) => {
      const v = String(q || "").trim();
      if (!v) return;
      if (!queries.includes(v)) queries.push(v);
    };
    if (title) {
      push(`"${title}"`);
      push(title);
    }
    if (shortTitle && shortTitle !== title) {
      push(`"${shortTitle}"`);
      push(shortTitle);
    }
    if (shortTitle && authorLast) {
      push(`"${shortTitle}" ${authorLast}`);
    }
    if (shortTitle && year) {
      push(`"${shortTitle}" ${year}`);
    }
    return queries;
  }
  async function resolveS2Paper(paper, doi) {
    const cacheKey = paper?.key || computeKey({
      clusterId: paper?.clusterId,
      url: paper?.url,
      title: paper?.title,
      authors: paper?.authorsVenue,
      year: paper?.year
    });
    const now = Date.now();
    if (cacheKey) {
      const cached = getS2ResolveCache().get(cacheKey);
      if (cached && (now - cached.ts) < cached.ttl) return cached.result;
    }
    const normalizedDoi = normalizeDoi(doi);
    if (normalizedDoi) {
      const url = `https://api.semanticscholar.org/graph/v1/paper/DOI:${encodeURIComponent(normalizedDoi)}?fields=paperId,title,year,authors,abstract`;
      const data = await fetchSemanticScholarJson(url, { timeoutMs: 15000 });
      if (data?.__s2_error === "rate_limit") {
        const result = { paper: null, rateLimited: true };
        if (cacheKey) getS2ResolveCache().set(cacheKey, { ts: now, ttl: S2_RESOLVE_NEGATIVE_CACHE_MS, result });
        return result;
      }
      const s2 = normalizeS2Paper(data);
      if (s2) {
        const result = { paper: s2, rateLimited: false };
        if (cacheKey) getS2ResolveCache().set(cacheKey, { ts: now, ttl: S2_RESOLVE_CACHE_MS, result });
        return result;
      }
    }
    const queries = buildS2SearchQueries(paper);
    for (const q of queries) {
      const url = `https://api.semanticscholar.org/graph/v1/paper/search?query=${encodeURIComponent(q)}&limit=15&fields=paperId,title,year,authors,abstract`;
      const data = await fetchSemanticScholarJson(url, { timeoutMs: 15000 });
      if (data?.__s2_error === "rate_limit") {
        const result = { paper: null, rateLimited: true };
        if (cacheKey) getS2ResolveCache().set(cacheKey, { ts: now, ttl: S2_RESOLVE_NEGATIVE_CACHE_MS, result });
        return result;
      }
      const results = Array.isArray(data?.data) ? data.data : [];
      const best = pickBestS2SearchResult(results, paper);
      const normalized = normalizeS2Paper(best);
      if (normalized) {
        const result = { paper: normalized, rateLimited: false };
        if (cacheKey) getS2ResolveCache().set(cacheKey, { ts: now, ttl: S2_RESOLVE_CACHE_MS, result });
        return result;
      }
    }
    // Fallback: ask OpenAlex for a DOI, then retry Semantic Scholar via DOI.
    try {
      const authorName = pickFirstAuthorName(paper);
      const oa = await fetchOpenAlexWorkForPaper(paper, authorName);
      const oaDoi = normalizeDoi(oa?.doi || oa?.ids?.doi || "");
      if (oaDoi) {
        const url = `https://api.semanticscholar.org/graph/v1/paper/DOI:${encodeURIComponent(oaDoi)}?fields=paperId,title,year,authors,abstract`;
        const data = await fetchSemanticScholarJson(url, { timeoutMs: 15000 });
        if (data?.__s2_error === "rate_limit") {
          const result = { paper: null, rateLimited: true };
          if (cacheKey) getS2ResolveCache().set(cacheKey, { ts: now, ttl: S2_RESOLVE_NEGATIVE_CACHE_MS, result });
          return result;
        }
        const s2 = normalizeS2Paper(data);
        if (s2) {
          const result = { paper: s2, rateLimited: false };
          if (cacheKey) getS2ResolveCache().set(cacheKey, { ts: now, ttl: S2_RESOLVE_CACHE_MS, result });
          return result;
        }
      }
    } catch (_) {}
    // Final fallback: Crossref title search -> DOI -> Semantic Scholar.
    try {
      const crossrefDoi = await findCrossrefDoiForPaper(paper);
      const norm = normalizeDoi(crossrefDoi);
      if (norm) {
        const url = `https://api.semanticscholar.org/graph/v1/paper/DOI:${encodeURIComponent(norm)}?fields=paperId,title,year,authors,abstract`;
        const data = await fetchSemanticScholarJson(url, { timeoutMs: 15000 });
        if (data?.__s2_error === "rate_limit") {
          const result = { paper: null, rateLimited: true };
          if (cacheKey) getS2ResolveCache().set(cacheKey, { ts: now, ttl: S2_RESOLVE_NEGATIVE_CACHE_MS, result });
          return result;
        }
        const s2 = normalizeS2Paper(data);
        if (s2) {
          const result = { paper: s2, rateLimited: false };
          if (cacheKey) getS2ResolveCache().set(cacheKey, { ts: now, ttl: S2_RESOLVE_CACHE_MS, result });
          return result;
        }
      }
    } catch (_) {}
    const result = { paper: null, rateLimited: false };
    if (cacheKey) getS2ResolveCache().set(cacheKey, { ts: now, ttl: S2_RESOLVE_NEGATIVE_CACHE_MS, result });
    return result;
  }
  async function findCrossrefDoiForPaper(paper) {
    const title = String(paper?.title || "").trim();
    if (!title) return null;
    const params = new URLSearchParams();
    params.set("query.title", title);
    params.set("rows", "6");
    const url = `https://api.crossref.org/works?${params.toString()}&mailto=scholar-extension@local`;
    const data = await fetchExternalJson(url, { timeoutMs: 15000 });
    const items = Array.isArray(data?.message?.items) ? data.message.items : [];
    if (!items.length) return null;
    const targetTitle = normalizeText(title);
    const targetYear = Number(paper?.year) || null;
    let best = null;
    let bestScore = -1;
    for (const item of items) {
      const candTitle = Array.isArray(item?.title) ? item.title[0] : item?.title;
      const candNorm = normalizeText(candTitle || "");
      const titleScore = targetTitle && candNorm ? jaroWinkler(targetTitle, candNorm) : 0;
      const yearVal = Number(item?.issued?.["date-parts"]?.[0]?.[0]) || null;
      const yearScore = targetYear && yearVal
        ? (yearVal === targetYear ? 1 : (Math.abs(yearVal - targetYear) <= 1 ? 0.6 : 0))
        : 0.2;
      const score = titleScore * 0.8 + yearScore * 0.2;
      if (score > bestScore) {
        bestScore = score;
        best = item;
      }
    }
    if (bestScore < 0.5) return null;
    return best?.DOI || best?.doi || null;
  }
  async function fetchS2References(paperId, limit) {
    if (!paperId) return [];
    const url = `https://api.semanticscholar.org/graph/v1/paper/${encodeURIComponent(paperId)}/references?limit=${Math.max(1, limit || IDEA_LINEAGE_REF_LIMIT)}&fields=citedPaper.paperId,citedPaper.title,citedPaper.year,citedPaper.authors,citedPaper.abstract`;
    const data = await fetchSemanticScholarJson(url, { timeoutMs: 15000 });
    if (data?.__s2_error === "rate_limit") return [];
    const rows = Array.isArray(data?.data) ? data.data : [];
    return rows.map((r) => normalizeS2Paper(r?.citedPaper)).filter(Boolean);
  }
  async function fetchS2Citations(paperId, limit) {
    if (!paperId) return [];
    const url = `https://api.semanticscholar.org/graph/v1/paper/${encodeURIComponent(paperId)}/citations?limit=${Math.max(1, limit || IDEA_LINEAGE_CITE_LIMIT)}&fields=citingPaper.paperId,citingPaper.title,citingPaper.year,citingPaper.authors,citingPaper.abstract`;
    const data = await fetchSemanticScholarJson(url, { timeoutMs: 15000 });
    if (data?.__s2_error === "rate_limit") return [];
    const rows = Array.isArray(data?.data) ? data.data : [];
    return rows.map((r) => normalizeS2Paper(r?.citingPaper)).filter(Boolean);
  }
  function openalexLineageId(work) {
    if (!work) return null;
    return work.openalexId || normalizeOpenAlexId(work.id || "") || (work.doi ? `doi:${work.doi}` : null);
  }
  function openalexPaperToLineageNode(work, abstract) {
    const id = openalexLineageId(work);
    if (!id) return null;
    return {
      paperId: id,
      title: work.title || "Untitled",
      year: work.year || null,
      authors: Array.isArray(work.authors) ? work.authors.map((a) => a.name).filter(Boolean) : [],
      abstract: abstract || ""
    };
  }
  async function buildIdeaLineageFromOpenAlex(paper) {
    const authorName = pickFirstAuthorName(paper);
    const work = await fetchOpenAlexWorkForPaper(paper, authorName);
    if (!work) {
      return {
        error: isOpenAlexRateLimited()
          ? "OpenAlex rate limited. Try again in a minute."
          : "Unable to resolve this paper in OpenAlex."
      };
    }
    const nodes = new Map();
    const edges = [];
    const edgeKeys = new Set();
    const targetAbstract = await fetchOpenAlexAbstractForTitle(work.title, work.year, authorName);
    const targetNode = openalexPaperToLineageNode(work, targetAbstract);
    if (!targetNode) return { error: "OpenAlex record missing identifier." };
    addIdeaLineageNode(nodes, targetNode);
    const refs = Array.isArray(work.referencedWorks) ? work.referencedWorks.slice(0, IDEA_LINEAGE_REF_LIMIT) : [];
    const refWorks = await mapWithConcurrency(refs, 2, async (id) => await fetchOpenAlexWorkById(id));
    refWorks.filter(Boolean).forEach((ref) => {
      if (nodes.size >= IDEA_LINEAGE_MAX_NODES) return;
      const refNode = openalexPaperToLineageNode(ref);
      if (!refNode) return;
      addIdeaLineageNode(nodes, refNode);
      addIdeaLineageEdge(edges, edgeKeys, refNode.paperId, targetNode.paperId, "ref");
    });
    const citing = await fetchOpenAlexCitingWorks(work, IDEA_LINEAGE_CITE_LIMIT);
    citing.forEach((cw) => {
      if (nodes.size >= IDEA_LINEAGE_MAX_NODES) return;
      const citeNode = openalexPaperToLineageNode(cw);
      if (!citeNode) return;
      addIdeaLineageNode(nodes, citeNode);
      addIdeaLineageEdge(edges, edgeKeys, targetNode.paperId, citeNode.paperId, "cite");
    });
    if (citing.length && nodes.size < IDEA_LINEAGE_MAX_NODES) {
      const depthSeeds = citing.slice(0, IDEA_LINEAGE_CITE_DEPTH_LIMIT);
      const depthResults = await mapWithConcurrency(depthSeeds, 2, async (seed) => {
        const more = await fetchOpenAlexCitingWorks(seed, Math.max(4, Math.floor(IDEA_LINEAGE_CITE_LIMIT / 3)));
        return { seed, more };
      });
      depthResults.forEach(({ seed, more }) => {
        if (!seed || !Array.isArray(more)) return;
        more.forEach((child) => {
          if (nodes.size >= IDEA_LINEAGE_MAX_NODES) return;
          const childNode = openalexPaperToLineageNode(child);
          if (!childNode) return;
          addIdeaLineageNode(nodes, childNode);
          addIdeaLineageEdge(edges, edgeKeys, openalexLineageId(seed), childNode.paperId, "cite2");
        });
      });
    }
    const vectors = buildTfIdfVectors(nodes);
    edges.forEach((e) => {
      const sim = cosineSimilarity(vectors.get(e.source), vectors.get(e.target));
      e.similarity = sim;
      e.weight = 0.6 + 0.4 * sim;
    });
    const lineageIds = extractIdeaLineagePath(targetNode.paperId, edges);
    const branches = extractIdeaLineageBranches(lineageIds, edges);
    const originId = lineageIds.length ? lineageIds[0] : targetNode.paperId;
    return {
      targetId: targetNode.paperId,
      originId,
      lineageIds,
      branches,
      nodes,
      edges,
      stats: {
        nodeCount: nodes.size,
        edgeCount: edges.length
      },
      source: "openalex"
    };
  }
  function tokenizeIdeaLineageText(text) {
    const cleaned = String(text || "")
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, " ")
      .trim();
    if (!cleaned) return [];
    const parts = cleaned.split(/\s+/);
    return parts.filter((p) => p.length > 2 && !IDEA_LINEAGE_STOPWORDS.has(p));
  }
  function buildTfIdfVectors(nodes) {
    const docs = [];
    const ids = [];
    const df = new Map();
    nodes.forEach((node, id) => {
      const text = `${node.title || ""} ${node.abstract || ""}`;
      const tokens = tokenizeIdeaLineageText(text);
      const counts = new Map();
      tokens.forEach((t) => counts.set(t, (counts.get(t) || 0) + 1));
      const unique = new Set(tokens);
      unique.forEach((t) => df.set(t, (df.get(t) || 0) + 1));
      docs.push(counts);
      ids.push(id);
    });
    const N = docs.length || 1;
    const vectors = new Map();
    docs.forEach((counts, idx) => {
      let norm = 0;
      const weights = new Map();
      counts.forEach((tf, token) => {
        const idf = Math.log(1 + N / (1 + (df.get(token) || 0)));
        const w = tf * idf;
        weights.set(token, w);
        norm += w * w;
      });
      vectors.set(ids[idx], { weights, norm: Math.sqrt(norm) });
    });
    return vectors;
  }
  function cosineSimilarity(vecA, vecB) {
    if (!vecA || !vecB || !vecA.weights || !vecB.weights) return 0;
    if (!vecA.norm || !vecB.norm) return 0;
    const aWeights = vecA.weights;
    const bWeights = vecB.weights;
    let dot = 0;
    const [small, large] = aWeights.size <= bWeights.size ? [aWeights, bWeights] : [bWeights, aWeights];
    small.forEach((w, token) => {
      const w2 = large.get(token);
      if (w2) dot += w * w2;
    });
    return dot / (vecA.norm * vecB.norm);
  }
  function addIdeaLineageNode(nodes, paper) {
    if (!paper || !paper.paperId) return;
    const id = String(paper.paperId);
    const existing = nodes.get(id) || {};
    nodes.set(id, {
      id,
      title: paper.title || existing.title || "Untitled",
      year: paper.year || existing.year || null,
      authors: Array.isArray(paper.authors) ? paper.authors : (existing.authors || []),
      abstract: paper.abstract || existing.abstract || ""
    });
  }
  function addIdeaLineageEdge(edges, edgeKeys, source, target, type) {
    if (!source || !target || source === target) return;
    if (edges.length >= IDEA_LINEAGE_MAX_EDGES) return;
    const key = `${source}->${target}`;
    if (edgeKeys.has(key)) return;
    edgeKeys.add(key);
    edges.push({ source, target, type, similarity: 0, weight: 0 });
  }
  function buildScholarTitleSearchUrl(title) {
    const q = String(title || "").trim();
    if (!q) return null;
    let origin = "https://scholar.google.com";
    try {
      const url = new URL(window.location.href);
      if (isScholarHostname(url.hostname)) origin = url.origin;
    } catch {}
    return `${origin}/scholar?q=${encodeURIComponent(q)}`;
  }
  function renderIdeaLineagePaperButton(node, extraClass = "") {
    const title = escapeHtml(node?.title || "Untitled");
    const id = node?.id ? escapeHtml(String(node.id)) : "";
    const cls = `su-idea-lineage-paper${extraClass ? ` ${extraClass}` : ""}`;
    if (!id) return `<span class="${cls}">${title}</span>`;
    return `<button type="button" class="${cls}" data-lineage-paper-id="${id}">${title}</button>`;
  }
  function openIdeaLineagePaperOverlay(node) {
    if (!node) return;
    const overlay = document.getElementById("su-idea-lineage-overlay");
    if (!overlay) return;
    const detail = overlay.querySelector("#su-idea-lineage-detail");
    if (!detail) return;
    const authors = Array.isArray(node.authors) ? node.authors.filter(Boolean) : [];
    const authorText = authors.length > 3 ? `${authors.slice(0, 3).join(", ")} +${authors.length - 3}` : authors.join(", ");
    const abstract = String(node.abstract || "").trim();
    const scholarUrl = buildScholarTitleSearchUrl(node.title);
    const s2Url = node.id ? `https://www.semanticscholar.org/paper/${encodeURIComponent(node.id)}` : null;
    detail.innerHTML = `
      <div class="su-idea-lineage-detail-header">
        <div class="su-idea-lineage-detail-title">${escapeHtml(node.title || "Untitled")}</div>
        <button type="button" class="${CLS_BTN_SEC}" data-idea-lineage-detail-close="1">Close</button>
      </div>
      <div class="su-idea-lineage-detail-meta">${escapeHtml(String(node.year || "—"))}${authorText ? ` · ${escapeHtml(authorText)}` : ""}</div>
      <div class="su-idea-lineage-detail-abstract">${escapeHtml(abstract || "Abstract unavailable.")}</div>
      <div class="su-idea-lineage-detail-actions">
        ${[
          scholarUrl ? `<a class="su-graph-btn" href="${scholarUrl}" target="_blank" rel="noopener">Search Scholar</a>` : "",
          s2Url ? `<a class="${CLS_BTN_SEC}" href="${s2Url}" target="_blank" rel="noopener">Semantic Scholar</a>` : ""
        ].filter(Boolean).join("")}
      </div>
    `;
    detail.classList.add("su-visible");
    detail.scrollIntoView({ block: "nearest", inline: "nearest" });
  }
  function ensureIdeaLineagePopover() {
    let pop = document.getElementById("su-idea-lineage-popover");
    if (pop) return pop;
    pop = document.createElement("div");
    pop.id = "su-idea-lineage-popover";
    pop.className = "su-idea-lineage-popover";
    document.body.appendChild(pop);
    return pop;
  }
  function positionIdeaLineagePopover(pop, anchorRect) {
    const pad = 8;
    const vw = window.innerWidth;
    const vh = window.innerHeight;
    let left = anchorRect.right + 10;
    let top = anchorRect.top - 6;
    pop.style.left = "0px";
    pop.style.top = "0px";
    pop.style.maxWidth = "360px";
    pop.style.display = "block";
    const popRect = pop.getBoundingClientRect();
    if (left + popRect.width > vw - pad) left = Math.max(pad, anchorRect.left - popRect.width - 10);
    if (top + popRect.height > vh - pad) top = Math.max(pad, vh - pad - popRect.height);
    if (top < pad) top = pad;
    pop.style.left = `${left}px`;
    pop.style.top = `${top}px`;
  }
  function showIdeaLineagePopover(anchorEl, node) {
    if (!anchorEl || !node) return;
    const pop = ensureIdeaLineagePopover();
    const authors = Array.isArray(node.authors) ? node.authors.filter(Boolean) : [];
    const authorText = authors.length > 2 ? `${authors.slice(0, 2).join(", ")} +${authors.length - 2}` : authors.join(", ");
    const abstract = String(node.abstract || "").trim();
    const snippet = abstract.length > 260 ? `${abstract.slice(0, 257)}…` : abstract;
    pop.innerHTML = `
      <div class="su-idea-lineage-popover-title">${escapeHtml(node.title || "Untitled")}</div>
      <div class="su-idea-lineage-popover-meta">${escapeHtml(String(node.year || "—"))}${authorText ? ` · ${escapeHtml(authorText)}` : ""}</div>
      <div class="su-idea-lineage-popover-abstract">${escapeHtml(snippet || "Abstract unavailable.")}</div>
    `;
    pop.classList.add("su-visible");
    positionIdeaLineagePopover(pop, anchorEl.getBoundingClientRect());
  }
  function hideIdeaLineagePopover() {
    const pop = document.getElementById("su-idea-lineage-popover");
    if (!pop) return;
    pop.classList.remove("su-visible");
    pop.style.display = "none";
  }
  function extractIdeaLineagePath(targetId, edges) {
    const incoming = new Map();
    edges.forEach((e) => {
      if (!incoming.has(e.target)) incoming.set(e.target, []);
      incoming.get(e.target).push(e);
    });
    const path = [];
    const seen = new Set();
    let current = targetId;
    let guard = 0;
    while (current && guard < 60) {
      if (seen.has(current)) break;
      seen.add(current);
      path.push(current);
      const inc = incoming.get(current) || [];
      if (!inc.length) break;
      inc.sort((a, b) => (b.weight || 0) - (a.weight || 0));
      const best = inc[0];
      if (!best || !best.source) break;
      current = best.source;
      guard += 1;
    }
    return path.reverse();
  }
  function extractIdeaLineageBranches(pathIds, edges) {
    const pathSet = new Set(pathIds);
    const outgoing = new Map();
    edges.forEach((e) => {
      if (!outgoing.has(e.source)) outgoing.set(e.source, []);
      outgoing.get(e.source).push(e);
    });
    const branches = [];
    for (const id of pathIds) {
      const out = (outgoing.get(id) || [])
        .filter((e) => !pathSet.has(e.target) && e.weight >= IDEA_LINEAGE_BRANCH_THRESHOLD)
        .sort((a, b) => (b.weight || 0) - (a.weight || 0))
        .slice(0, 4);
      if (!out.length) continue;
      out.forEach((e) => branches.push({ from: id, to: e.target, weight: e.weight }));
    }
    return branches;
  }
  async function buildIdeaLineageForPaper(paper, doi) {
    try {
      const resolved = await resolveS2Paper(paper, doi);
      const target = resolved?.paper || null;
      if (!target) {
        const fallback = await buildIdeaLineageFromOpenAlex(paper);
        if (fallback?.error) {
          if (resolved?.rateLimited) {
            return { error: getS2RateLimitMessage() || "Semantic Scholar rate limited. OpenAlex fallback unavailable." };
          }
          return fallback;
        }
        return {
          ...fallback,
          note: resolved?.rateLimited
            ? "Semantic Scholar rate limited; using OpenAlex fallback."
            : "Semantic Scholar match failed; using OpenAlex fallback."
        };
      }
      const nodes = new Map();
      const edges = [];
      const edgeKeys = new Set();
      addIdeaLineageNode(nodes, target);
      const references = await fetchS2References(target.paperId, IDEA_LINEAGE_REF_LIMIT);
      references.forEach((ref) => {
        if (nodes.size >= IDEA_LINEAGE_MAX_NODES) return;
        addIdeaLineageNode(nodes, ref);
        addIdeaLineageEdge(edges, edgeKeys, ref.paperId, target.paperId, "ref");
      });
      const citations = await fetchS2Citations(target.paperId, IDEA_LINEAGE_CITE_LIMIT);
      citations.forEach((cite) => {
        if (nodes.size >= IDEA_LINEAGE_MAX_NODES) return;
        addIdeaLineageNode(nodes, cite);
        addIdeaLineageEdge(edges, edgeKeys, target.paperId, cite.paperId, "cite");
      });
      if (citations.length && nodes.size < IDEA_LINEAGE_MAX_NODES) {
        const depthSeeds = citations.slice(0, IDEA_LINEAGE_CITE_DEPTH_LIMIT);
        const depthResults = await mapWithConcurrency(depthSeeds, 2, async (seed) => {
          const more = await fetchS2Citations(seed.paperId, Math.max(4, Math.floor(IDEA_LINEAGE_CITE_LIMIT / 3)));
          return { seed, more };
        });
        depthResults.forEach(({ seed, more }) => {
          if (!seed || !Array.isArray(more)) return;
          more.forEach((child) => {
            if (nodes.size >= IDEA_LINEAGE_MAX_NODES) return;
            addIdeaLineageNode(nodes, child);
            addIdeaLineageEdge(edges, edgeKeys, seed.paperId, child.paperId, "cite2");
          });
        });
      }
      const vectors = buildTfIdfVectors(nodes);
      edges.forEach((e) => {
        const sim = cosineSimilarity(vectors.get(e.source), vectors.get(e.target));
        e.similarity = sim;
        e.weight = 0.6 + 0.4 * sim;
      });
      const lineageIds = extractIdeaLineagePath(target.paperId, edges);
      const branches = extractIdeaLineageBranches(lineageIds, edges);
      const originId = lineageIds.length ? lineageIds[0] : target.paperId;
      return {
        targetId: target.paperId,
        originId,
        lineageIds,
        branches,
        nodes,
        edges,
        stats: {
          nodeCount: nodes.size,
          edgeCount: edges.length
        },
        source: "semanticscholar"
      };
    } catch (err) {
      if (isS2RateLimited()) {
        const fallback = await buildIdeaLineageFromOpenAlex(paper);
        if (fallback?.error) return { error: getS2RateLimitMessage() || "Semantic Scholar rate limited." };
        return { ...fallback, note: "Semantic Scholar rate limited; using OpenAlex fallback." };
      }
      return { error: "Unable to build idea lineage right now." };
    }
  }
  function ensureIdeaLineageOverlay() {
    let overlay = document.getElementById("su-idea-lineage-overlay");
    if (overlay) return overlay;
    overlay = document.createElement("div");
    overlay.id = "su-idea-lineage-overlay";
    overlay.className = "su-idea-lineage-overlay";
    overlay.innerHTML = `
      <div class="su-idea-lineage-backdrop" data-idea-lineage-close="1"></div>
      <div class="su-idea-lineage-panel">
        <div class="su-idea-lineage-header">
          <div>
            <div class="su-idea-lineage-title">Idea Lineage</div>
            <div class="su-idea-lineage-subtitle">Hybrid citation + semantic similarity path.</div>
          </div>
          <div class="su-idea-lineage-actions">
            <button type="button" class="${CLS_BTN_SEC}" data-idea-lineage-refresh="1">Refresh</button>
            <button type="button" class="${CLS_BTN_SEC}" data-idea-lineage-close="1">Close</button>
          </div>
        </div>
        <div class="su-idea-lineage-meta">
          <div id="su-idea-lineage-status" class="su-idea-lineage-status"></div>
        </div>
        <div id="su-idea-lineage-summary" class="su-idea-lineage-summary"></div>
        <div id="su-idea-lineage-tree" class="su-idea-lineage-tree"></div>
        <div id="su-idea-lineage-detail" class="su-idea-lineage-detail"></div>
      </div>
    `;
    document.body.appendChild(overlay);
    overlay.addEventListener("click", async (e) => {
      const paperBtn = e.target.closest("[data-lineage-paper-id]");
      if (paperBtn) {
        e.preventDefault();
        const id = paperBtn.getAttribute("data-lineage-paper-id");
        const nodes = window.suIdeaLineageState?.data?.nodes;
        const node = nodes?.get ? nodes.get(id) : null;
        if (node) openIdeaLineagePaperOverlay(node);
        return;
      }
      const closeBtn = e.target.closest("[data-idea-lineage-close]");
      if (closeBtn) {
        e.preventDefault();
        closeIdeaLineageOverlay();
        return;
      }
      const refreshBtn = e.target.closest("[data-idea-lineage-refresh]");
      if (refreshBtn) {
        e.preventDefault();
        if (window.suIdeaLineageState?.paper) {
          await openIdeaLineageOverlay(
            window.suIdeaLineageState.paperContainer,
            window.suIdeaLineageState.paper,
            true,
            window.suIdeaLineageState.doi
          );
        }
      }
      const detailClose = e.target.closest("[data-idea-lineage-detail-close]");
      if (detailClose) {
        e.preventDefault();
        const detail = overlay.querySelector("#su-idea-lineage-detail");
        if (detail) {
          detail.classList.remove("su-visible");
          detail.innerHTML = "";
        }
      }
    });
    if (!overlay.dataset.suIdeaLineageHoverBound) {
      overlay.dataset.suIdeaLineageHoverBound = "1";
      let hideTimer = null;
      overlay.addEventListener("mouseover", (e) => {
        const paperBtn = e.target.closest("[data-lineage-paper-id]");
        if (!paperBtn) return;
        const id = paperBtn.getAttribute("data-lineage-paper-id");
        const nodes = window.suIdeaLineageState?.data?.nodes;
        const node = nodes?.get ? nodes.get(id) : null;
        if (!node) return;
        if (hideTimer) {
          clearTimeout(hideTimer);
          hideTimer = null;
        }
        showIdeaLineagePopover(paperBtn, node);
      });
      overlay.addEventListener("mouseout", (e) => {
        const paperBtn = e.target.closest("[data-lineage-paper-id]");
        if (!paperBtn) return;
        if (paperBtn.contains(e.relatedTarget)) return;
        if (hideTimer) clearTimeout(hideTimer);
        hideTimer = setTimeout(() => hideIdeaLineagePopover(), 150);
      });
      const pop = ensureIdeaLineagePopover();
      pop.addEventListener("mouseenter", () => {
        if (hideTimer) {
          clearTimeout(hideTimer);
          hideTimer = null;
        }
      });
      pop.addEventListener("mouseleave", () => {
        if (hideTimer) clearTimeout(hideTimer);
        hideTimer = setTimeout(() => hideIdeaLineagePopover(), 150);
      });
    }
    return overlay;
  }
  function renderIdeaLineageOverlay(state) {
    const overlay = ensureIdeaLineageOverlay();
    const statusEl = overlay.querySelector("#su-idea-lineage-status");
    const summaryEl = overlay.querySelector("#su-idea-lineage-summary");
    const treeEl = overlay.querySelector("#su-idea-lineage-tree");
    if (!statusEl || !summaryEl || !treeEl) return;
    if (state?.loading) {
      statusEl.textContent = "Building idea lineage…";
      summaryEl.innerHTML = "";
      treeEl.innerHTML = "";
      return;
    }
    if (state?.error) {
      statusEl.textContent = "";
      summaryEl.innerHTML = `<div class="su-idea-lineage-empty">${escapeHtml(state.error)}</div>`;
      treeEl.innerHTML = "";
      return;
    }
    const data = state?.data;
    if (!data) {
      statusEl.textContent = "";
      summaryEl.innerHTML = `<div class="su-idea-lineage-empty">No lineage data available.</div>`;
      treeEl.innerHTML = "";
      return;
    }
    const nodes = data.nodes || new Map();
    const lineage = Array.isArray(data.lineageIds) ? data.lineageIds.map((id) => nodes.get(id)).filter(Boolean) : [];
    const origin = nodes.get(data.originId);
    const sourceLabel = data.source === "openalex" ? "OpenAlex" : "Semantic Scholar";
    const statusParts = [];
    statusParts.push(`${data.stats?.nodeCount || nodes.size} papers · ${data.stats?.edgeCount || 0} edges`);
    statusParts.push(`Source: ${sourceLabel}`);
    statusEl.textContent = statusParts.join(" · ");
    const noteHtml = data.note ? `<div class="su-idea-lineage-note">${escapeHtml(data.note)}</div>` : "";
    summaryEl.innerHTML = `
      ${noteHtml}
      <div class="su-idea-lineage-summary-card">
        <div class="su-idea-lineage-summary-label">Origin</div>
        <div class="su-idea-lineage-summary-title">${renderIdeaLineagePaperButton(origin, "su-idea-lineage-summary-link")}</div>
        <div class="su-idea-lineage-summary-meta">${origin?.year || "—"}${origin?.authors?.length ? ` · ${escapeHtml(origin.authors[0])}` : ""}</div>
      </div>
      <div class="su-idea-lineage-summary-card">
        <div class="su-idea-lineage-summary-label">Main path</div>
        <div class="su-idea-lineage-summary-title">${lineage.length} papers</div>
        <div class="su-idea-lineage-summary-meta">${lineage.length ? escapeHtml(lineage[lineage.length - 1]?.title || "") : ""}</div>
      </div>
    `;
    const mainHtml = lineage.map((node, idx) => `
      <div class="su-idea-lineage-step ${idx === lineage.length - 1 ? "is-current" : ""}">
        <div class="su-idea-lineage-dot"></div>
        <div class="su-idea-lineage-content">
          <div class="su-idea-lineage-step-title">${renderIdeaLineagePaperButton(node)}</div>
          <div class="su-idea-lineage-step-meta">${node.year || "—"}${node.authors?.length ? ` · ${escapeHtml(node.authors[0])}` : ""}</div>
        </div>
      </div>
    `).join("");
    const branchGroups = new Map();
    (data.branches || []).forEach((b) => {
      if (!branchGroups.has(b.from)) branchGroups.set(b.from, []);
      branchGroups.get(b.from).push(b);
    });
    const branchHtml = Array.from(branchGroups.entries()).map(([from, items]) => {
      const fromNode = nodes.get(from);
      const rows = items.map((b) => {
        const n = nodes.get(b.to);
        if (!n) return "";
        return `<div class="su-idea-lineage-branch-item">
          <span class="su-idea-lineage-branch-title">${renderIdeaLineagePaperButton(n, "su-idea-lineage-branch-link")}</span>
          <span class="su-idea-lineage-branch-meta">${n.year || "—"}</span>
          <span class="su-idea-lineage-branch-weight">${(b.weight || 0).toFixed(2)}</span>
        </div>`;
      }).join("");
      if (!rows) return "";
      return `
        <div class="su-idea-lineage-branch">
          <div class="su-idea-lineage-branch-from">Branching from: ${escapeHtml(fromNode?.title || "Unknown")}</div>
          ${rows}
        </div>
      `;
    }).join("");
    let fallbackHtml = "";
    if (!branchHtml) {
      const lineageSet = new Set(data.lineageIds || []);
      const edges = Array.isArray(data.edges) ? data.edges : [];
      let candidates = edges.filter((e) => lineageSet.has(e.source) && !lineageSet.has(e.target));
      if (candidates.length < 3) candidates = edges.slice();
      const top = candidates
        .slice()
        .sort((a, b) => (b.weight || 0) - (a.weight || 0))
        .slice(0, 3);
      if (top.length) {
        const rows = top.map((e) => {
          const fromNode = nodes.get(e.source);
          const toNode = nodes.get(e.target);
          return `<div class="su-idea-lineage-branch-item">
            <span class="su-idea-lineage-branch-title">${renderIdeaLineagePaperButton(toNode, "su-idea-lineage-branch-link")}</span>
            <span class="su-idea-lineage-branch-meta">${toNode?.year || "—"}</span>
            <span class="su-idea-lineage-branch-weight">${(e.weight || 0).toFixed(2)}</span>
          </div>`;
        }).join("");
        fallbackHtml = `
          <div class="su-idea-lineage-branch">
            <div class="su-idea-lineage-branch-from">Top weighted edges (no branches above threshold)</div>
            ${rows}
          </div>
        `;
      }
    }
    treeEl.innerHTML = `
      <div class="su-idea-lineage-section">
        <div class="su-idea-lineage-section-title">Main lineage</div>
        <div class="su-idea-lineage-main">${mainHtml || `<div class="su-idea-lineage-empty">No lineage path found.</div>`}</div>
      </div>
      <div class="su-idea-lineage-section">
        <div class="su-idea-lineage-section-title">Branches</div>
        <div class="su-idea-lineage-branches">
          ${branchHtml || fallbackHtml || `<div class="su-idea-lineage-empty">No high-weight branches detected.</div>`}
        </div>
      </div>
    `;
  }
  async function openIdeaLineageOverlay(container, paper, forceRefresh = false, doiOverride = null) {
    const overlay = ensureIdeaLineageOverlay();
    overlay.classList.add("su-visible");
    if (!paper || !paper.title) {
      window.suIdeaLineageState = { data: null, loading: false, error: "Missing paper metadata.", paper, paperContainer: container, doi: null };
      renderIdeaLineageOverlay(window.suIdeaLineageState);
      return;
    }
    const key = paper?.key || computeKey({
      clusterId: paper?.clusterId,
      url: paper?.url,
      title: paper?.title,
      authors: paper?.authorsVenue,
      year: paper?.year
    });
    const cache = getIdeaLineageCache();
    const cached = key ? cache.get(key) : null;
    const now = Date.now();
    if (!forceRefresh && cached && cached.timestamp && (now - cached.timestamp < IDEA_LINEAGE_CACHE_MS)) {
      window.suIdeaLineageState = { data: cached.data, loading: false, error: null, paper, paperContainer: container };
      renderIdeaLineageOverlay(window.suIdeaLineageState);
      return;
    }
    const doi = normalizeDoi(doiOverride || paper?.doi || (container ? extractDOIFromResult(container) : null));
    window.suIdeaLineageState = { data: null, loading: true, error: null, paper, paperContainer: container, doi };
    renderIdeaLineageOverlay(window.suIdeaLineageState);
    const result = await buildIdeaLineageForPaper(paper, doi);
    if (result?.error) {
      window.suIdeaLineageState = { data: null, loading: false, error: result.error, paper, paperContainer: container, doi };
      renderIdeaLineageOverlay(window.suIdeaLineageState);
      return;
    }
    if (key) setIdeaLineageCacheEntry(cache, key, { data: result, timestamp: now });
    window.suIdeaLineageState = { data: result, loading: false, error: null, paper, paperContainer: container, doi };
    renderIdeaLineageOverlay(window.suIdeaLineageState);
  }
  function closeIdeaLineageOverlay() {
    const overlay = document.getElementById("su-idea-lineage-overlay");
    if (overlay) overlay.classList.remove("su-visible");
  }
  /**
   * Read what the profile page already shows plus the stats the extension has
   * already computed. Makes no requests: nothing here loads more publications.
   */
  /** Report key for a venue badge, matching the counts in computeAuthorStats; null for badges the report does not list. */
  function reportListKey(badge) {
    if (!badge) return null;
    if (badge.kind === "quartile") {
      const q = String(badge.text || "").toUpperCase();
      return ["Q1", "Q2", "Q3", "Q4"].includes(q) ? q.toLowerCase() : null;
    }
    if (badge.kind === "abdc") {
      const rank = String(badge.text || "").replace(/^ABDC\s+/i, "").trim().toUpperCase();
      return rank === "A*" || rank === "A" ? "a" : null;
    }
    if (badge.kind === "vhb") return "vhb";
    if (badge.kind === "utd24") return "utd24";
    if (badge.kind === "ft50") return "ft50";
    if (badge.kind === "abs" && badge.text === "ABS 4*") return "abs4star";
    if (badge.kind === "core" && badge.metadata?.rank) {
      const r = String(badge.metadata.rank).toUpperCase().replace(/\s/g, "");
      return ["A*", "A", "B", "C"].includes(r) ? `core:${r}` : null;
    }
    if (badge.kind === "era") return "era";
    return null;
  }
  function collectTenureSnapshot(statsArg) {
    const stats = statsArg || window.suFullAuthorStats || {};
    const text = (n) => (n && n.textContent ? n.textContent.trim() : "");
    const sidebarRows = Array.from(document.querySelectorAll("#gsc_rsb_st tbody tr")).map((tr) => [
      text(tr.querySelector(".gsc_rsb_sc1")),
      ...Array.from(tr.querySelectorAll(".gsc_rsb_std")).map(text)
    ]);
    const sidebarHeaders = Array.from(document.querySelectorAll("#gsc_rsb_st thead th")).map(text);
    const histRoot = document.querySelector("#gsc_rsb_cit .gsc_md_hist_b") || document.querySelector(".gsc_md_hist_b");
    const years = histRoot ? Array.from(histRoot.querySelectorAll(".gsc_g_t")).map(text) : [];
    const counts = histRoot ? Array.from(histRoot.querySelectorAll(".gsc_g_a .gsc_g_al")).map(text) : [];
    const more = document.getElementById("gsc_bpf_more");
    const partial = more ? !more.disabled : !!window.suState?.authorStatsPartial;
    let profileUrl = "";
    try {
      const u = new URL(window.location.href);
      const user = u.searchParams.get("user");
      if (user) profileUrl = `${u.origin}${u.pathname}?user=${encodeURIComponent(user)}`;
    } catch (_) {}
    return {
      authorName: (extractAuthorName() || window.suState?.authorVariations?.[0] || "").trim(),
      profileUrl,
      sidebar: { headers: sidebarHeaders, rows: sidebarRows },
      histogram: { years, counts },
      papers: (Array.isArray(stats.papers) ? stats.papers : []).map((p) => ({
        title: p.title, year: p.year, citations: p.citations, authorsText: p.authorsText, venue: p.venue || "",
        lists: Array.isArray(p.lists) ? p.lists : undefined, role: p.role || undefined
      })),
      partial,
      qualityBadgesEnabled: window.suState?.settings?.showQualityBadges !== false,
      stats: {
        hIndex: stats.hIndex, gIndex: stats.gIndex, mIndex: stats.mIndex, h5Index: stats.h5Index,
        firstYear: stats.firstYear, totalCitations: stats.totalCitations,
        soloAuthored: stats.soloAuthored, firstAuthor: stats.firstAuthor, lastAuthor: stats.lastAuthor, middleAuthor: stats.middleAuthor,
        qualityCounts: stats.qualityCounts
      }
    };
  }
  async function openTenurePacket() {
    if (!window.suFullAuthorStats) {
      window.alert("The publication list is still loading. Try again in a moment.");
      return;
    }
    await chrome.storage.local.set({ suTenurePacketDraft: { snapshot: collectTenureSnapshot(), createdAt: Date.now() } });
    chrome.runtime.sendMessage({ action: "openTenurePacket" });
  }
  function exportPoPMarkdown(payload) {
    const { authorName, metrics } = payload;
    if (!metrics) return;
    const lines = [];
    lines.push(`# Publish or Perish Report`);
    lines.push(`Author: ${authorName}`);
    lines.push(`Generated: ${new Date().toISOString()}`);
    lines.push("");
    lines.push("## Summary");
    lines.push(`- Total papers: ${metrics.totalPubs}`);
    lines.push(`- Total citations: ${metrics.totalCites}`);
    lines.push(`- h-index: ${metrics.hIndex}`);
    lines.push(`- g-index: ${metrics.gIndex ?? "—"}`);
    lines.push(`- hI,norm: ${metrics.hINorm}`);
    lines.push(`- hI,annual: ${formatPopValue(metrics.hIAnnual, 3)}`);
    lines.push(`- hA-index: ${formatPopValue(metrics.hAIndex, 3)}`);
    lines.push(`- AWCR: ${formatPopValue(metrics.awcr, 2)}`);
    lines.push(`- AW-index: ${formatPopValue(metrics.awIndex, 2)}`);
    lines.push(`- Contemporary h: ${metrics.hContemporary}`);
    lines.push("");
    lines.push("## ACC thresholds");
    lines.push(`- ≥1: ${metrics.acc?.c1 ?? 0}`);
    lines.push(`- ≥2: ${metrics.acc?.c2 ?? 0}`);
    lines.push(`- ≥5: ${metrics.acc?.c5 ?? 0}`);
    lines.push(`- ≥10: ${metrics.acc?.c10 ?? 0}`);
    lines.push(`- ≥20: ${metrics.acc?.c20 ?? 0}`);
    lines.push("");
    lines.push("## Metrics table");
    lines.push("| Metric | Value |");
    lines.push("| --- | --- |");
    const metricRows = [
      ["Cites/year", metrics.citesPerYear],
      ["Cites/paper (mean)", metrics.citesPerPaperMean],
      ["Cites/paper (median)", metrics.citesPerPaperMedian],
      ["Cites/paper (mode)", metrics.citesPerPaperMode ?? ""],
      ["Cites/author", metrics.citesPerAuthor],
      ["Papers/author", metrics.papersPerAuthor],
      ["Authors/paper (mean)", metrics.authorsPerPaperMean],
      ["Authors/paper (median)", metrics.authorsPerPaperMedian],
      ["Authors/paper (mode)", metrics.authorsPerPaperMode ?? ""],
      ["h-index", metrics.hIndex],
      ["g-index", metrics.gIndex ?? ""],
      ["hI,norm", metrics.hINorm],
      ["hI,annual", metrics.hIAnnual],
      ["hA-index", metrics.hAIndex ?? ""],
      ["e-index", metrics.eIndex ?? ""],
      ["AWCR", metrics.awcr],
      ["AWCR/author", metrics.awcrpA],
      ["AW-index", metrics.awIndex],
      ["Contemporary h", metrics.hContemporary]
    ];
    for (const [label, val] of metricRows) {
      lines.push(`| ${label} | ${val == null ? "" : val} |`);
    }
    downloadBlob(`${authorName.replace(/[^a-z0-9]+/gi, "-").toLowerCase()}-pop-report.md`, "text/markdown;charset=utf-8", lines.join("\n"));
  }
  /** Get profile author's role for a paper: 'solo' | 'first' | 'last' | 'middle'. */
  function getAuthorRole(paper, authorVariations) {
    if (!paper || !authorVariations?.length) return "middle";
    const authors = parseAuthors(paper.authorsVenue.split(" - ")[0] || paper.authorsVenue);
    if (authors.length === 0) return "middle";
    const coAuthors = authors.filter(a => !isAuthorVariation(a, authorVariations));
    if (coAuthors.length === 0) return "solo";
    // Check if author is first (position 0) OR has "*" marker (corresponding author)
    const isFirst = authors.length > 0 && (
      isAuthorVariation(authors[0], authorVariations) ||
      authors.some(a => a.includes("*") && isAuthorVariation(a, authorVariations))
    );
    const isLast = authors.length > 1 && isAuthorVariation(authors[authors.length - 1], authorVariations);
    if (isFirst && isLast) return "solo";
    if (isFirst) return "first";
    if (isLast) return "last";
    return "middle";
  }
  /** True if paper's author role matches the position filter (e.g. 'first', 'first+last'). */
  function paperMatchesPositionFilter(paper, positionFilter, authorVariations) {
    if (!positionFilter || positionFilter === "all") return true;
    const role = getAuthorRole(paper, authorVariations);
    const want = String(positionFilter).toLowerCase().split("+").map(s => s.trim());
    return want.includes(role);
  }
  function escapeRegExp(s) {
    return String(s || "").replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  }
  function paperMatchesTitleToken(paper, token) {
    const t = String(token || "").toLowerCase().trim();
    if (!t) return true;
    const title = String(paper?.title || "");
    if (!title) return false;
    const re = new RegExp(`\\b${escapeRegExp(t)}\\b`, "i");
    return re.test(title);
  }
  function normalizeTopicFilters(filters) {
    const raw = Array.isArray(filters)
      ? filters
      : (filters ? [filters] : []);
    const out = [];
    const seen = new Set();
    for (const item of raw) {
      const t = String(item || "").toLowerCase().trim();
      if (!t || seen.has(t)) continue;
      seen.add(t);
      out.push(t);
    }
    return out;
  }
  function paperMatchesTitleTokens(paper, tokens) {
    const list = normalizeTopicFilters(tokens);
    if (!list.length) return true;
    for (const t of list) {
      if (!paperMatchesTitleToken(paper, t)) return false;
    }
    return true;
  }
  function computeHIndexFromCitations(list) {
    if (!Array.isArray(list) || list.length === 0) return 0;
    const sorted = list
      .map((v) => (Number.isFinite(v) ? v : parseInt(v, 10) || 0))
      .sort((a, b) => b - a);
    let h = 0;
    for (let i = 0; i < sorted.length; i++) {
      if (sorted[i] >= i + 1) h = i + 1;
      else break;
    }
    return h;
  }
  function normalizeProceedingsVenue(venue) {
    const v = String(venue || "").trim();
    if (!v) return v;
    let out = v;
    // Trim to first segment before commas (drop page numbers / extra descriptors)
    if (out.includes(",")) {
      out = out.split(",")[0].trim();
    }
    // Drop trailing standalone numbers (volume/issue) like "Decision Support Systems 114"
    out = out.replace(/\s+\d{1,4}\s*$/g, "");
    // Strip truncation ellipses
    out = out.replace(/\u2026/g, "...");
    out = out.replace(/\s*\.{3}\s*$/, "");
    out = out.replace(/\s*\.{2,}\s*$/, "");
    // Normalize common proceedings prefixes
    out = out.replace(/^\s*proceedings\s+of\s+the\s+/i, "");
    out = out.replace(/^\s*proceedings\s+of\s+/i, "");
    out = out.replace(/^\s*proceedings\s+/i, "");
    out = out.replace(/^\s*proc\.\s+of\s+the\s+/i, "");
    out = out.replace(/^\s*proc\.\s+of\s+/i, "");
    out = out.replace(/^\s*proc\.\s+/i, "");
    out = out.replace(/^\s*in:\s*/i, "");
    // Remove any standalone years (19xx or 20xx) in venue strings
    out = out.replace(/\b(19|20)\d{2}\b/g, "");
    // Remove years in parentheses
    out = out.replace(/\(\s*(19|20)\d{2}\s*\)/g, "");
    // Remove ordinals like 1st, 2nd, 3rd, 4th, 21st, 32nd, 43rd, 5th, 10th, etc.
    out = out.replace(/\b\d+(st|nd|rd|th)\b/gi, "");
    // Remove word ordinals like "Twenty-Third", "Thirtieth", etc.
    out = out.replace(/\b(first|second|third|fourth|fifth|sixth|seventh|eighth|ninth|tenth|eleventh|twelfth|thirteenth|fourteenth|fifteenth|sixteenth|seventeenth|eighteenth|nineteenth|twentieth|twenty[-\s]?first|twenty[-\s]?second|twenty[-\s]?third|twenty[-\s]?fourth|twenty[-\s]?fifth|twenty[-\s]?sixth|twenty[-\s]?seventh|twenty[-\s]?eighth|twenty[-\s]?ninth|thirtieth|thirty[-\s]?first|thirty[-\s]?second|thirty[-\s]?third|thirty[-\s]?fourth|thirty[-\s]?fifth|thirty[-\s]?sixth|thirty[-\s]?seventh|thirty[-\s]?eighth|thirty[-\s]?ninth|fortieth|forty[-\s]?first|forty[-\s]?second|forty[-\s]?third|forty[-\s]?fourth|forty[-\s]?fifth|forty[-\s]?sixth|forty[-\s]?seventh|forty[-\s]?eighth|forty[-\s]?ninth|fiftieth|fifty[-\s]?first|fifty[-\s]?second|fifty[-\s]?third|fifty[-\s]?fourth|fifty[-\s]?fifth|fifty[-\s]?sixth|fifty[-\s]?seventh|fifty[-\s]?eighth|fifty[-\s]?ninth|sixtieth|sixty[-\s]?first|sixty[-\s]?second|sixty[-\s]?third|sixty[-\s]?fourth|sixty[-\s]?fifth|sixty[-\s]?sixth|sixty[-\s]?seventh|sixty[-\s]?eighth|sixty[-\s]?ninth|seventieth|seventy[-\s]?first|seventy[-\s]?second|seventy[-\s]?third|seventy[-\s]?fourth|seventy[-\s]?fifth|seventy[-\s]?sixth|seventy[-\s]?seventh|seventy[-\s]?eighth|seventy[-\s]?ninth|eightieth|eighty[-\s]?first|eighty[-\s]?second|eighty[-\s]?third|eighty[-\s]?fourth|eighty[-\s]?fifth|eighty[-\s]?sixth|eighty[-\s]?seventh|eighty[-\s]?eighth|eighty[-\s]?ninth|ninetieth|ninety[-\s]?first|ninety[-\s]?second|ninety[-\s]?third|ninety[-\s]?fourth|ninety[-\s]?fifth|ninety[-\s]?sixth|ninety[-\s]?seventh|ninety[-\s]?eighth|ninety[-\s]?ninth)\b/gi, "");
    // Remove bracketed years
    out = out.replace(/\[\s*(19|20)\d{2}\s*\]/g, "");
    // Normalize whitespace and trim punctuation
    out = out.replace(/\s{2,}/g, " ").trim();
    out = out.replace(/[\s,;-]+$/g, "").trim();
    return out || v;
  }
  const SU_VENUE_STOPWORDS = new Set([
    "proceedings", "proceeding", "proc", "conference", "conf", "symposium", "workshop", "meeting",
    "annual", "international", "intl", "on", "of", "the", "and", "for", "in",
    "journal", "transactions", "letters", "communications", "review", "reviews",
    "studies", "research", "science", "sciences", "technology", "technologies",
    "ieee", "acm", "ais", "association", "institute", "society"
  ]);
  const SU_VENUE_ACRONYMS = {
    hicss: "hawaii international conference on system sciences",
    jmis: "journal of management information systems",
    misq: "management information systems quarterly",
    icis: "international conference on information systems",
    amcis: "americas conference on information systems",
    pacis: "pacific asia conference on information systems",
    ecis: "european conference on information systems"
  };
  function normalizeVenueKey(venue) {
    const cleaned = normalizeProceedingsVenue(venue);
    if (!cleaned) return "";
    let out = String(cleaned).toLowerCase();
    if (/hawaii/.test(out) && /(conference|hicss|system|international|annual)/.test(out)) {
      return SU_VENUE_ACRONYMS.hicss;
    }
    out = out.replace(/&/g, " and ");
    out = out.replace(/[^a-z0-9\s]/g, " ");
    const rawTokens = out.split(/\s+/).filter(Boolean);
    for (const t of rawTokens) {
      if (SU_VENUE_ACRONYMS[t]) {
        return SU_VENUE_ACRONYMS[t];
      }
    }
    const tokens = out
      .split(/\s+/)
      .filter(Boolean)
      .map((t) => {
        if (t.endsWith("ies") && t.length > 4) return t.slice(0, -3) + "y";
        if (t.endsWith("s") && t.length > 4) return t.slice(0, -1);
        return t;
      })
      .filter(t => !SU_VENUE_STOPWORDS.has(t))
      .filter(t => !/^\d+$/.test(t));
    if (!tokens.length) {
      if (/^proceedings?$/.test(out.trim())) return "";
      return out.trim();
    }
    return tokens.join(" ");
  }
  function pickVenueDisplay(current, candidate) {
    if (!current) return candidate;
    if (!candidate) return current;
    if (current === candidate) return current;
    const score = (s) => {
      const letters = (s.match(/[A-Za-z]/g) || []).length;
      const uppers = (s.match(/[A-Z]/g) || []).length;
      return (uppers * 2) + letters + s.length;
    };
    const curScore = score(current);
    const candScore = score(candidate);
    if (candScore > curScore) return candidate;
    return current;
  }
  const SU_TITLECASE_LOWER = new Set([
    "a", "an", "and", "as", "at", "but", "by", "for", "if", "in", "nor", "of", "on", "or", "per", "the", "to", "vs", "via"
  ]);
  function normalizeVenueDisplay(venue) {
    const v = String(venue || "").trim();
    if (!v) return v;
    const acronymMap = {
      mis: "MIS",
      jmis: "JMIS",
      hicss: "HICSS",
      icis: "ICIS",
      amcis: "AMCIS",
      pacis: "PACIS",
      ecis: "ECIS"
    };
    const tokens = v.split(/(\s+|[-/])/);
    let wordIndex = 0;
    const out = tokens.map((tok) => {
      if (/^\s+$/.test(tok) || tok === "-" || tok === "/") return tok;
      const raw = tok;
      const word = raw.replace(/^[^A-Za-z0-9]+|[^A-Za-z0-9]+$/g, "");
      if (!word) return raw;
      const lowerWord = word.toLowerCase();
      if (acronymMap[lowerWord]) {
        return raw.replace(word, acronymMap[lowerWord]);
      }
      if (/[A-Z]{2,}/.test(word)) return raw; // preserve acronyms
      const lower = word.toLowerCase();
      const shouldLower = wordIndex > 0 && SU_TITLECASE_LOWER.has(lower);
      wordIndex += 1;
      const cased = shouldLower ? lower : lower.charAt(0).toUpperCase() + lower.slice(1);
      return raw.replace(word, cased);
    });
    return out.join("");
  }
  function paperMatchesFilter(paper, filter, state) {
    if (!filter || !state || !state.qIndex) return true;
    if (!paper || !paper.venue) return false;
    const badges = qualityBadgesForVenue(paper.venue, state.qIndex);
    const has = (kind, re) => badges.some((b) => b.kind === kind && (!re || re.test(String(b.text || ""))));
    switch (filter) {
      case "q1":
        // Check for Q1 quartile badge
        return has("quartile", /Q1/i);
      case "q2":
        return has("quartile", /Q2/i);
      case "q3":
        return has("quartile", /Q3/i);
      case "q4":
        return has("quartile", /Q4/i);
      case "jcr-q1":
        return has("jcr", /Q1/i);
      case "jcr-q2":
        return has("jcr", /Q2/i);
      case "jcr-q3":
        return has("jcr", /Q3/i);
      case "jcr-q4":
        return has("jcr", /Q4/i);
      case "a":
        // Check for ABDC A* or A rank
        return has("abdc", /^ABDC\s+(A\*|A)$/i);
      case "core":
        // Check for CORE A* or A rank
        return has("core", /^CORE\s+(A\*|A)$/i);
      case "abdc-a*":
        return has("abdc", /^ABDC\s+A\*/i);
      case "abdc-a":
        return has("abdc", /^ABDC\s+A$/i);
      case "abdc-b":
        return has("abdc", /^ABDC\s+B$/i);
      case "abdc-c":
        return has("abdc", /^ABDC\s+C$/i);
      case "abdc-d":
        return has("abdc", /^ABDC\s+D$/i);
      case "vhb":
        return has("vhb");
      case "vhb-a+":
        return has("vhb", /^VHB\s+A\+$/i);
      case "vhb-a":
        return has("vhb", /^VHB\s+A$/i);
      case "vhb-b":
        return has("vhb", /^VHB\s+B$/i);
      case "vhb-c":
        return has("vhb", /^VHB\s+C$/i);
      case "vhb-d":
        return has("vhb", /^VHB\s+D$/i);
      case "vhb-e":
        return has("vhb", /^VHB\s+E$/i);
      case "utd24":
        return has("utd24");
      case "ft50":
        return has("ft50");
      case "abs4star":
        return has("abs", /^ABS\s+4\*$/i);
      case "abs-4":
        return has("abs", /^ABS\s+4$/i);
      case "abs-3":
        return has("abs", /^ABS\s+3$/i);
      case "abs-2":
        return has("abs", /^ABS\s+2$/i);
      case "abs-1":
        return has("abs", /^ABS\s+1$/i);
      case "core-a*":
        return has("core", /^CORE\s+A\*$/i);
      case "core-a":
        return has("core", /^CORE\s+A$/i);
      case "core-b":
        return has("core", /^CORE\s+B$/i);
      case "core-c":
        return has("core", /^CORE\s+C$/i);
      case "ccf-a":
        return has("ccf", /^CCF\s+A$/i);
      case "ccf-b":
        return has("ccf", /^CCF\s+B$/i);
      case "ccf-c":
        return has("ccf", /^CCF\s+C$/i);
      case "era":
        return has("era");
      case "norwegian-1":
        return has("norwegian", /Level\s+1/i);
      case "norwegian-2":
        return has("norwegian", /Level\s+2/i);
      case "preprint":
        return has("preprint");
      case "if":
        return has("if");
      case "h5":
        return has("h5");
      case "findings":
        return has("findings");
      default:
        return true;
    }
  }
  function getSnippetText(container) {
    const snippetEl = container.querySelector(".gs_rs");
    if (!snippetEl) return "";
    return text(snippetEl).trim();
  }
  /** Search terms from current query (normalized, min length 2). */
  /** Chrome Prompt API (Gemini Nano): availability and one-sentence contribution from snippet. */
  async function getLocalContributionStatement(snippetText, session) {
    if (!snippetText || snippetText.length < 20) return null;
    const truncated = snippetText.length > 2000 ? snippetText.slice(0, 1997) + "…" : snippetText;
    const prompt = `Based only on this academic abstract/snippet, state the paper's main contribution in one short sentence (Contribution Statement). No preamble.\n\n${truncated}`;
    try {
      const result = await session.prompt(prompt);
      return typeof result === "string" ? result.trim() : null;
    } catch {
      return null;
    }
  }
  // ── Structured triage card (Pro: triageCard) ─────────────────────────────────
  // Opt-in second line under a result: study design, sample and setting, read from the Scholar snippet
  // by the on-device Chrome Prompt API. Chrome's built-in AI availability varies by Chrome version, device
  // and flags, and the API surface has changed between releases, so every step is feature-detected and any
  // failure leaves the page exactly as it was. Each value is shown only if it appears word for word in the
  // snippet (see src/common/triage-verify.js); otherwise the line says "not stated in snippet".
  // Rows are processed lazily as they scroll into view, one model call at a time, and never block rendering.
  let triageState = null; // { observer, queue, running, cards: Set, opts, LM }
  const TRIAGE_LABELS = { design: "Design", sample: "Sample", setting: "Setting" };
  function renderTriageCard(card, result) {
    card.textContent = "";
    card.classList.remove("su-triage-pending");
    for (const f of triageMod.TRIAGE_FIELDS) {
      const line = document.createElement("div");
      line.className = "su-triage-line" + (result[f].verified ? "" : " su-triage-missing");
      const label = document.createElement("span");
      label.className = "su-triage-label";
      label.textContent = TRIAGE_LABELS[f] + ": ";
      const value = document.createElement("span");
      value.textContent = result[f].text;
      line.append(label, value);
      card.appendChild(line);
    }
    card.title = "Read from the snippet by an on-device model. A value is shown only if it appears in the snippet text; it can still be the wrong part of the snippet, so check the paper.";
  }
  async function triageOneResult(r) {
    const st = triageState;
    const snippetText = getSnippetText(r);
    if (!st || !snippetText || snippetText.length < 40) return;
    let paperKey = "";
    try { paperKey = extractPaperFromResultFast(r).key || ""; } catch (_) {}
    if (!paperKey) return;
    let card = r.querySelector(".su-triage-card");
    if (!card) {
      card = document.createElement("div");
      card.className = "su-triage-card su-triage-pending";
      card.textContent = "Reading snippet...";
      const snippetEl = r.querySelector(".gs_rs");
      const anchor = r.querySelector(".su-ai-contribution") || snippetEl;
      if (anchor) anchor.after(card);
      else (r.querySelector(".gs_ri") || r).appendChild(card);
      st.cards.add(card);
    }
    const cacheKey = triageMod.triageCacheKey(paperKey);
    try {
      const cachedRaw = safeSessionGet(cacheKey);
      if (cachedRaw) {
        const cached = triageMod.readTriageCache(JSON.parse(cachedRaw), snippetText);
        if (cached) { renderTriageCard(card, cached); return; }
      }
    } catch (_) {}
    let session = null;
    try {
      session = await st.LM.create(st.opts);
      const out = await session.prompt(triageMod.buildTriagePrompt(snippetText));
      const result = triageMod.verifyTriage(triageMod.parseTriageResponse(out), snippetText);
      safeSessionSet(cacheKey, JSON.stringify(triageMod.makeTriageCacheEntry(snippetText, result)));
      renderTriageCard(card, result);
    } catch (_) {
      card.remove();
      st.cards.delete(card);
    } finally {
      try { session?.destroy?.(); } catch (_) {}
    }
  }
  async function drainTriageQueue() {
    const st = triageState;
    if (!st || st.running) return; // concurrency limit of 1
    st.running = true;
    try {
      while (triageState === st && st.queue.length) {
        const r = st.queue.shift();
        if (!r.isConnected) continue;
        await triageOneResult(r);
        // Let the page paint and handle input between model calls.
        await new Promise((resolve) => setTimeout(resolve, 50));
      }
    } finally {
      st.running = false;
    }
  }
  function stopTriageCards() {
    const st = triageState;
    triageState = null;
    if (!st) return;
    st.observer?.disconnect();
    st.cards.forEach((c) => c.remove());
    document.querySelectorAll(".su-triage-card").forEach((c) => c.remove());
  }
  async function toggleTriageCards(btn) {
    if (triageState) {
      stopTriageCards();
      btn.textContent = "Triage cards (local AI)";
      return;
    }
    const entitlement = await getEntitlementStatus({ needPurchased: true });
    if (!canUseFeature("triageCard", entitlement)) {
      promptPro({ featureId: "triageCard" });
      return;
    }
    const LM = globalThis.LanguageModel || window.LanguageModel;
    if (!LM?.availability || typeof IntersectionObserver !== "function") {
      showLocalSummaryMessage("Triage cards need Chrome's built-in Prompt API (Gemini Nano), which this browser does not offer.");
      return;
    }
    const opts = { expectedInputs: [{ type: "text", languages: ["en"] }], expectedOutputs: [{ type: "text", languages: ["en"] }] };
    let availability;
    try {
      availability = await LM.availability(opts);
    } catch (_) {
      showLocalSummaryMessage("Triage cards: the on-device model could not be checked on this device.");
      return;
    }
    if (availability !== "available") {
      showLocalSummaryMessage("Triage cards: the on-device model is not ready on this device (" + availability + "). Nothing was changed.");
      return;
    }
    if (!triageMod) {
      try {
        triageMod = await importModuleWithRetry("dist/common/triage-verify.js");
      } catch (_) {
        return;
      }
    }
    const { results, isAuthorProfile } = scanResults();
    if (isAuthorProfile || !results.length) return;
    const st = { observer: null, queue: [], running: false, cards: new Set(), opts, LM };
    st.observer = new IntersectionObserver((entries) => {
      for (const e of entries) {
        if (!e.isIntersecting) continue;
        st.observer.unobserve(e.target);
        st.queue.push(e.target);
      }
      drainTriageQueue();
    }, { rootMargin: "200px" });
    triageState = st;
    btn.textContent = "Hide triage cards";
    for (const r of results) {
      if (r.style.display === "none" || r.classList.contains("su-filtered-out")) continue;
      if (!r.querySelector(".gs_rs")) continue;
      st.observer.observe(r);
    }
  }
  async function runLocalSummaries() {
    const LM = globalThis.LanguageModel || window.LanguageModel;
    if (!LM?.availability) {
      showLocalSummaryMessage("Chrome 127+ with Gemini Nano is required. Enable chrome://flags/#prompt-api-for-gemini-nano and ensure the model is available.");
      return;
    }
    const opts = { expectedInputs: [{ type: "text", languages: ["en"] }], expectedOutputs: [{ type: "text", languages: ["en"] }] };
    let availability;
    try {
      availability = await LM.availability(opts);
    } catch {
      showLocalSummaryMessage("Prompt API is not available. Enable chrome://flags/#prompt-api-for-gemini-nano and check chrome://on-device-internals.");
      return;
    }
    if (availability === "unavailable" || availability === "downloadable") {
      showLocalSummaryMessage(availability === "downloadable" ? "Gemini Nano is not installed. Use the API once to trigger download (see chrome://on-device-internals)." : "Gemini Nano is unavailable on this device.");
      return;
    }
    if (availability === "downloading") {
      showLocalSummaryMessage("Gemini Nano is still downloading. Try again in a few minutes.");
      return;
    }
    let session;
    try {
      session = await LM.create(opts);
    } catch (e) {
      showLocalSummaryMessage("Could not create session: " + (e?.message || String(e)));
      return;
    }
    const { results, isAuthorProfile } = scanResults();
    if (isAuthorProfile || !results.length) return;
    const visible = results.filter((r) => r.style.display !== "none" && !r.classList.contains("su-filtered-out"));
    for (const r of visible) {
      const existing = r.querySelector(".su-ai-contribution");
      if (existing) existing.remove();
      const snippetText = getSnippetText(r);
      if (!snippetText) continue;
      const wrap = document.createElement("div");
      wrap.className = "su-ai-contribution";
      wrap.textContent = "…";
      const snippetEl = r.querySelector(".gs_rs");
      if (snippetEl) snippetEl.after(wrap);
      else r.querySelector(".gs_ri")?.appendChild(wrap) || r.appendChild(wrap);
      try {
        const statement = await getLocalContributionStatement(snippetText, session);
        wrap.textContent = statement || "(no summary)";
        wrap.classList.add("su-ai-contribution-done");
      } catch {
        wrap.textContent = "(error)";
      }
    }
    try {
      session.destroy?.();
    } catch {}
  }
  function showLocalSummaryMessage(msg) {
    const id = "su-ai-summary-message";
    let el = document.getElementById(id);
    if (!el) {
      el = document.createElement("div");
      el.id = id;
      el.className = "su-ai-summary-message";
      const container = document.querySelector("#gs_res_ccl_mid, #gs_res_ccl, #gs_bdy");
      if (container) container.insertBefore(el, container.firstChild);
      else document.body.insertBefore(el, document.body.firstChild);
    }
    el.textContent = msg;
    el.style.display = "block";
    setTimeout(() => { el.style.display = "none"; }, 8000);
  }
  // Session-lived cache: re-toggling the panel closed then open again (or
  // moving focus and coming back) is instant instead of re-hitting OpenAlex
  // every click. Naturally resets on page navigation/reload since this is a
  // plain module-scope variable. Failures are never cached, so a transient
  // network error doesn't get "stuck" on retry.
  let relatedWorksCache = null; // { query, html }
  /**
   * Related-works panel: OpenAlex relevance search for the current query.
   * Uses the documented search= endpoint (relevance_score ranked). OpenAlex's
   * embedding-based semantic search is beta/undocumented; when its parameter
   * ships, only RELATED_WORKS_URL needs updating.
   */
  async function toggleRelatedWorksPanel(btn) {
    const existing = document.getElementById("su-related-works");
    if (existing) {
      existing.remove();
      btn.textContent = "Related (OpenAlex)";
      return;
    }
    const query = getScholarSearchQuery();
    if (!query) return;
    const panel = document.createElement("div");
    panel.id = "su-related-works";
    panel.className = "su-related-works";
    if (relatedWorksCache && relatedWorksCache.query === query) {
      panel.innerHTML = relatedWorksCache.html;
      btn.textContent = "Hide related";
    } else {
      btn.disabled = true;
      btn.textContent = "Loading\u2026";
      try {
        const params = new URLSearchParams();
        params.set("search", query);
        params.set("per_page", "6");
        params.set("select", "display_name,publication_year,cited_by_count,doi,id,primary_location");
        const url = formatOpenAlexUrl(`https://api.openalex.org/works?${params.toString()}`);
        const data = await fetchExternalJson(url, { timeoutMs: 15000 });
        const results = Array.isArray(data?.results) ? data.results : [];
        if (!results.length) throw new Error("empty");
        const items = results.map((w) => {
          const href = w.doi ? `https://doi.org/${encodeURIComponent(String(w.doi).replace(/^https?:\/\/doi\.org\//, ""))}` : (w.id || "#");
          const venue = w?.primary_location?.source?.display_name || "";
          return `<div class="su-related-item"><a href="${escapeHtml(safeHref(href) || "#")}" target="_blank" rel="noopener">${escapeHtml(w.display_name || "Untitled")}</a><span class="su-related-meta">${Number.isFinite(Number(w.publication_year)) && w.publication_year ? Number(w.publication_year) : ""}${venue ? ` \u00b7 ${escapeHtml(venue)}` : ""} \u00b7 ${Number(w.cited_by_count) || 0} cites</span></div>`;
        }).join("");
        panel.innerHTML = `<div class="su-related-title">Related works (OpenAlex relevance)</div>${items}`;
        relatedWorksCache = { query, html: panel.innerHTML };
        btn.textContent = "Hide related";
      } catch {
        panel.innerHTML = `<div class="su-related-title">Related works unavailable${window.suState?.settings?.openalexApiKey ? "" : " \u2014 add an OpenAlex API key in Options (required since Feb 2026)"}.</div>`;
        btn.textContent = "Related (OpenAlex)";
      }
      btn.disabled = false;
    }
    // The filter bar normally sits in the page above the result list: put the panel right under it. Only the
    // floating fallback bar (no result column) is out of document flow, so anchor the panel with a fixed position there.
    const inPageBar = document.querySelector(".su-within-results-filter:not(.su-within-results-filter-floating)");
    const fixedBar = document.querySelector(".su-within-results-filter-floating");
    const flowBar = document.getElementById("gs_res_ccl");
    if (inPageBar) {
      inPageBar.insertAdjacentElement("afterend", panel);
    } else if (fixedBar) {
      const rect = fixedBar.getBoundingClientRect();
      panel.style.position = "fixed";
      panel.style.top = `${Math.round(rect.bottom + 8)}px`;
      panel.style.left = "50%";
      panel.style.transform = "translateX(-50%)";
      panel.style.zIndex = "10001";
      panel.style.maxWidth = "min(640px, 90vw)";
      document.body.appendChild(panel);
    } else if (flowBar) {
      flowBar.insertAdjacentElement("afterend", panel);
    } else {
      // Scholar's "best result" single-answer layout (few/no matches) lacks
      // both containers above — fall back to the same top-of-page insertion
      // point already proven to work there (see ensureApiKeyBanner) rather
      // than document.body, which lands the panel below the page footer.
      const container = document.querySelector("#gs_res_ccl_mid, #gs_res_ccl, #gs_bdy");
      if (container) container.insertBefore(panel, container.firstChild);
      else document.body.insertBefore(panel, document.body.firstChild);
    }
  }

  function getScholarSearchQuery() {
    try {
      const url = new URL(window.location.href);
      if (!url.pathname.includes("/scholar")) return null;
      const q = url.searchParams.get("q");
      return q ? String(q).trim() : null;
    } catch {
      return null;
    }
  }
  /** Current Scholar search URL with optional year range (applies across all pages). */
  function getScholarSearchUrl(opts) {
    try {
      const url = new URL(window.location.href);
      if (!url.pathname.includes("/scholar")) return null;
      if (opts && (opts.yearMin != null || opts.yearMax != null)) {
        if (opts.yearMin != null && opts.yearMin !== "") url.searchParams.set("as_ylo", String(opts.yearMin));
        else url.searchParams.delete("as_ylo");
        if (opts.yearMax != null && opts.yearMax !== "") url.searchParams.set("as_yhi", String(opts.yearMax));
        else url.searchParams.delete("as_yhi");
        url.searchParams.delete("start"); // go to first page when changing year
      }
      return url.toString();
    } catch {
      return null;
    }
  }
  /** Read year filter from URL (as_ylo, as_yhi). */
  function readYearFilterFromUrl() {
    try {
      const url = new URL(window.location.href);
      if (!url.pathname.includes("/scholar")) return { yearMin: "", yearMax: "" };
      const ylo = url.searchParams.get("as_ylo");
      const yhi = url.searchParams.get("as_yhi");
      return { yearMin: ylo != null ? String(ylo).trim() : "", yearMax: yhi != null ? String(yhi).trim() : "" };
    } catch {
      return { yearMin: "", yearMax: "" };
    }
  }
  /** URL for the next page of results (start=current+10), or null. */
  function getNextPageUrl() {
    try {
      const url = new URL(window.location.href);
      if (!url.pathname.includes("/scholar")) return null;
      const start = parseInt(url.searchParams.get("start") || "0", 10);
      if (isNaN(start) || start < 0) return null;
      url.searchParams.set("start", String(start + 10));
      return url.toString();
    } catch {
      return null;
    }
  }
  /** Fetch next page HTML, append .gs_r rows to current page, re-apply filters. Returns { added, visible, hasMore }. */
  // After Scholar answers one of our requests with a CAPTCHA or 429, every extension feature that asks Scholar for
  // more pages waits SCHOLAR_COOLDOWN_MS before asking again, in every tab, so one block is not made worse by the next
  // button press. Only that one timestamp is stored, in chrome.storage.local.
  // What started it ("captcha" or "rate_limit") is kept next to it, for the notice's wording.
  const SCHOLAR_COOLDOWN_KEY = "scholarCooldownUntil";
  const SCHOLAR_COOLDOWN_KIND_KEY = "scholarCooldownKind";
  const SCHOLAR_COOLDOWN_MS = 15 * 60 * 1000;
  async function noteScholarBlock(kind) {
    try {
      await chrome.storage.local.set({ [SCHOLAR_COOLDOWN_KEY]: Date.now() + SCHOLAR_COOLDOWN_MS, [SCHOLAR_COOLDOWN_KIND_KEY]: kind === "rate_limit" ? "rate_limit" : "captcha" });
    } catch (_) { /* no cooldown is better than a broken button */ }
    refreshScholarCooldownNotice();
  }
  // The work a cooldown stopped on this page (a button press), re-run once by the notice's Retry button.
  let scholarRetryAction = null;
  function pauseForScholarCooldown(retry) {
    scholarRetryAction = retry;
    cooldownNoticeHidden = false;
    refreshScholarCooldownNotice();
  }
  let cooldownNoticeTimer = null;
  let cooldownNoticeHidden = false;
  // Shows, updates or removes the cooldown notice to match storage. Rechecked every 30 s while it shows, and
  // when another tab changes the cooldown.
  async function refreshScholarCooldownNotice() {
    if (!cooldownNoticeUi || !scholarCooldownNotice) return;
    try {
      const leftMs = await scholarCooldownLeftMs();
      let kind = null;
      if (leftMs > 0) {
        try { kind = (await chrome.storage.local.get(SCHOLAR_COOLDOWN_KIND_KEY))?.[SCHOLAR_COOLDOWN_KIND_KEY] || null; } catch (_) { kind = null; }
      }
      const notice = scholarCooldownNotice({ leftMs, kind, pageUrl: location.href });
      if (!notice) {
        cooldownNoticeUi.hideScholarCooldownNotice(document);
        if (cooldownNoticeTimer) { clearInterval(cooldownNoticeTimer); cooldownNoticeTimer = null; }
        cooldownNoticeHidden = false;
        return;
      }
      if (cooldownNoticeHidden) return;
      cooldownNoticeUi.showScholarCooldownNotice(document, notice, {
        onRetry: retryAfterScholarCooldown,
        onHide: () => { cooldownNoticeHidden = true; },
      });
      // A hidden tab skips the 30 s recheck; the notice is refreshed when the tab is shown again (see below).
      if (!cooldownNoticeTimer) cooldownNoticeTimer = setInterval(() => { if (!document.hidden) refreshScholarCooldownNotice(); }, 30000);
    } catch (_) { /* the notice is a convenience; the buttons still say why they wait */ }
  }
  async function retryAfterScholarCooldown() {
    try { await clearScholarCooldown(chrome.storage.local); } catch (_) { /* storage gone (extension reloaded) */ }
    if (cooldownNoticeTimer) { clearInterval(cooldownNoticeTimer); cooldownNoticeTimer = null; }
    const again = scholarRetryAction;
    scholarRetryAction = null;
    if (typeof again === "function") setTimeout(() => { try { again(); } catch (_) { /* the button is gone */ } }, 0);
  }
  try {
    chrome.storage.onChanged.addListener((changes, area) => {
      if (area === "local" && changes && Object.prototype.hasOwnProperty.call(changes, SCHOLAR_COOLDOWN_KEY)) refreshScholarCooldownNotice();
    });
  } catch (_) { /* no live updates across tabs */ }
  document.addEventListener("visibilitychange", () => { if (!document.hidden && cooldownNoticeTimer) refreshScholarCooldownNotice(); });
  async function scholarCooldownLeftMs() {
    try {
      const got = await chrome.storage.local.get(SCHOLAR_COOLDOWN_KEY);
      const until = Number(got?.[SCHOLAR_COOLDOWN_KEY] || 0);
      // This page is a normal Scholar page (results or a profile, not a check) loaded after the block: Scholar is
      // answering again, so the "complete the check, then try again" advice works without a 15 min wait.
      const pageIsNormal = !!document.querySelector("#gs_res_ccl_mid, #gsc_rsb_cit, #gsc_a_b")
        && !classifyScholarResponse({ url: location.href, html: document.body?.innerHTML?.slice(0, 200000) || "" });
      const left = scholarCooldownLeft({ until, now: Date.now(), cooldownMs: SCHOLAR_COOLDOWN_MS, pageLoadedAt: performance.timeOrigin, pageIsNormal });
      if (!left && until > Date.now()) await chrome.storage.local.remove([SCHOLAR_COOLDOWN_KEY, SCHOLAR_COOLDOWN_KIND_KEY]);
      return left;
    } catch (_) { return 0; }
  }
  async function fetchNextPageAndStitch(state) {
    const nextUrl = getNextPageUrl();
    if (!nextUrl) return { added: 0, visible: 0, hasMore: false };
    const container = document.querySelector("#gs_res_ccl_mid");
    if (!container) return { added: 0, visible: 0, hasMore: false };
    let added = 0;
    try {
      const ctrl = new AbortController();
      const timer = setTimeout(() => ctrl.abort(), 12000);
      let res;
      try {
        res = await fetch(nextUrl, { credentials: "include", signal: ctrl.signal });
      } finally {
        clearTimeout(timer);
      }
      const html = await res.text().catch(() => "");
      // Scholar answers rapid page loads with 429 or a CAPTCHA. Say so instead of looking like nothing happened.
      const blocked = classifyScholarResponse({ status: res.status, url: res.url, html });
      if (blocked) return { added: 0, visible: 0, hasMore: true, blocked };
      if (!res.ok) return { added: 0, visible: 0, hasMore: true };
      const parser = new DOMParser();
      const doc = parser.parseFromString(html, "text/html");
      const mid = doc.querySelector("#gs_res_ccl_mid");
      if (!mid) return { added: 0, visible: 0, hasMore: true };
      const rows = Array.from(mid.children).filter((el) => el.classList.contains("gs_r"));
      for (const row of rows) {
        const clone = row.cloneNode(true);
        clone.removeAttribute("id");
        clone.querySelectorAll("[id]").forEach((el) => el.removeAttribute("id"));
        container.appendChild(clone);
        added += 1;
      }
      history.replaceState(null, "", nextUrl);
      const { results, isAuthorProfile } = scanResults();
      if (!isAuthorProfile) applyResultFilters(results, state);
      const visible = results.filter((r) => !r.classList.contains("su-filtered-out")).length;
      if (typeof window.suProcessAll === "function") window.suProcessAll();
      return { added, visible, hasMore: getNextPageUrl() !== null };
    } catch (e) {
      return { added, visible: 0, hasMore: true };
    }
  }
  function ensureSearchSyntaxHighlighting() {
    return;
  }
  async function loadSemanticExpansionData() {
    try {
      const url = chrome.runtime.getURL("src/data/semantic_expansion.json");
      const r = await fetch(url);
      if (!r.ok) return null;
      const data = await r.json();
      return data?.terms ? data : null;
    } catch {
      return null;
    }
  }
  function getExpansionForQuery(query, termsMap) {
    if (!query || !termsMap || typeof termsMap !== "object") return null;
    const key = query.toLowerCase().trim();
    return termsMap[key] || null;
  }
  function buildSemanticExpansionPanel(expansion, currentQuery) {
    const baseUrl = "https://scholar.google.com/scholar";
    const link = (label) => {
      const a = document.createElement("a");
      a.href = `${baseUrl}?q=${encodeURIComponent(label)}`;
      a.textContent = label;
      a.className = "su-expansion-link";
      a.rel = "noopener";
      return a;
    };
    const section = (title, terms) => {
      if (!terms || terms.length === 0) return null;
      const div = document.createElement("div");
      div.className = "su-expansion-section";
      const heading = document.createElement("span");
      heading.className = "su-expansion-heading";
      heading.textContent = title + ": ";
      div.appendChild(heading);
      terms.forEach((term, i) => {
        div.appendChild(link(term));
        if (i < terms.length - 1) {
          div.appendChild(document.createTextNode(", "));
        }
      });
      return div;
    };
    const root = document.createElement("div");
    root.id = "su-semantic-expansion";
    root.className = "su-semantic-expansion";
    const header = document.createElement("div");
    header.className = "su-expansion-header";
    const title = document.createElement("div");
    title.className = "su-expansion-title";
    title.textContent = "Semantic expansion — try related terms to broaden or narrow your search:";
    header.appendChild(title);
    const dismissBtn = document.createElement("button");
    dismissBtn.type = "button";
    dismissBtn.className = "su-expansion-dismiss";
    dismissBtn.innerHTML = "×";
    dismissBtn.title = "Dismiss";
    dismissBtn.setAttribute("aria-label", "Dismiss");
    dismissBtn.addEventListener("click", () => {
      safeSessionSet("su-semantic-dismissed", currentQuery || "");
      root.remove();
    });
    header.appendChild(dismissBtn);
    root.appendChild(header);
    const sym = section("Synonyms", expansion.synonyms);
    if (sym) root.appendChild(sym);
    const bro = section("Broader", expansion.broader);
    if (bro) root.appendChild(bro);
    const nar = section("Narrower", expansion.narrower);
    if (nar) root.appendChild(nar);
    return root;
  }
  async function ensureSemanticExpansionPanel(state) {
    if (!state.settings?.showSemanticExpansion) {
      document.getElementById("su-semantic-expansion")?.remove();
      return;
    }
    const query = getScholarSearchQuery();
    if (!query) {
      document.getElementById("su-semantic-expansion")?.remove();
      return;
    }
    const data = await loadSemanticExpansionData();
    const expansion = getExpansionForQuery(query, data?.terms);
    const existing = document.getElementById("su-semantic-expansion");
    existing?.remove();
    if (!expansion || (!expansion.synonyms?.length && !expansion.broader?.length && !expansion.narrower?.length)) return;
    if (safeSessionGet("su-semantic-dismissed") === (query || "")) return;
    const panel = buildSemanticExpansionPanel(expansion, query);
    const container = document.querySelector("#gs_res_ccl_mid, #gs_res_ccl, #gs_bdy");
    if (container) {
      container.insertBefore(panel, container.firstChild);
    } else {
      document.body.insertBefore(panel, document.body.firstChild);
    }
  }
  /**
   * OpenAlex has asked unauthenticated callers to attach a free API key
   * since Feb 2026; without one, citation metrics/p-index/FWCI/trends/
   * related-works can be rate-limited or fail silently. Nudge once,
   * dismissible forever via chrome.storage.local (not sessionStorage —
   * this shouldn't reappear every tab).
   */
  async function ensureApiKeyBanner(state) {
    document.getElementById("su-apikey-banner")?.remove();
    if (state.settings?.openalexApiKey) return;
    if (await getStorageValue("suApiKeyBannerDismissed", false)) return;
    const banner = document.createElement("div");
    banner.id = "su-apikey-banner";
    banner.className = "su-apikey-banner";
    banner.innerHTML = [
      '<span class="su-apikey-banner-text">Add a free <a href="https://openalex.org/settings/api" target="_blank" rel="noopener">OpenAlex API key</a> for reliable citation metrics.</span>',
      '<button type="button" class="su-apikey-banner-open" data-apikey-open-options="1">Add key</button>',
      '<button type="button" class="su-apikey-banner-dismiss" aria-label="Dismiss">&times;</button>'
    ].join("");
    banner.querySelector(".su-apikey-banner-dismiss").addEventListener("click", async () => {
      await setStorageValue("suApiKeyBannerDismissed", true);
      banner.remove();
    });
    banner.querySelector("[data-apikey-open-options]").addEventListener("click", async () => {
      await setStorageValue("suApiKeyBannerDismissed", true);
      chrome.runtime.sendMessage({ action: "openOptionsPage" });
      banner.remove();
    });
    banner.setAttribute("role", "region");
    banner.setAttribute("aria-label", "Scholar Utility Belt tip");
    // One quiet line above the results, where it covers nothing. A page without Scholar's result column gets the
    // small floating card instead.
    // Results page: above the result list. Author profile: above the paper table.
    const list = document.getElementById("gs_res_ccl_mid") || document.getElementById("gsc_a_tw") || document.getElementById("gsc_a_t");
    if (list?.parentElement) {
      banner.classList.add("su-apikey-inline");
      list.parentElement.insertBefore(banner, list);
    } else {
      document.body.appendChild(banner);
    }
  }
  function applyCitationSort() {
    const mode = window.suSearchSortByCitations;
    if (!mode || mode === "default") return;
    const container = document.querySelector("#gs_res_ccl_mid");
    if (!container) return;
    const rows = Array.from(container.children).filter((el) => el.classList && el.classList.contains("gs_r"));
    if (rows.length === 0) return;
    // Read each row's count once (the comparator used to re-parse the row on every comparison).
    const keyed = rows.map((r, i) => ({ r, i, c: getCitationCountFromResult(r) ?? 0 }));
    keyed.sort((a, b) => {
      const d = mode === "high" ? b.c - a.c : mode === "low" ? a.c - b.c : 0;
      return d || a.i - b.i; // equal counts keep Scholar's order, so a second pass changes nothing
    });
    reorderIfChanged(container, keyed.map((k) => k.r), rows);
  }
  function ensureFilterBar(state) {
    const q = getScholarSearchQuery();
    if (!q) return;
    let bar = document.getElementById("su-within-results-filter");
    if (bar) {
      bar.style.display = "";
      return;
    }
    state.filters = state.filters || {
      yearMin: "",
      yearMax: "",
      venueKeyword: "",
      hasPdf: false,
      hasQuickRead: false,
      hasCode: false,
      qualityFilter: "",
      hasFullText: false,
      hasFunding: false,
      hasOpenCitations: false,
      hasDatasetDoi: false,
      hasSoftwareDoi: false,
      hasUpdates: false,
      minCitations: "",
      authorMatch: "",
      maxCitations: "",
      minCitesPerYear: "",
      minInfluential: "",
      maxInfluential: "",
      affiliationContains: "",
      funderContains: ""
    };
    const f = state.filters;
    const showAdvancedFilters = state.settings?.showAdvancedFilters !== false;
    bar = document.createElement("div");
    bar.id = "su-within-results-filter";
    bar.className = "su-within-results-filter";
    const apply = () => {
      if (window.suSearchSortByCitations && window.suSearchSortByCitations !== "default") applyCitationSort();
      const { results, isAuthorProfile } = scanResults();
      if (!isAuthorProfile) applyResultFilters(results, state);
    };
    const yearMinEl = document.createElement("input");
    yearMinEl.type = "number";
    yearMinEl.placeholder = "From";
    yearMinEl.title = "Min year (applies to all pages; blur to apply)";
    yearMinEl.value = f.yearMin || "";
    yearMinEl.className = "su-filter-input su-filter-year";
    const yearMaxEl = document.createElement("input");
    yearMaxEl.type = "number";
    yearMaxEl.placeholder = "To";
    yearMaxEl.title = "Max year (applies to all pages; blur to apply)";
    yearMaxEl.value = f.yearMax || "";
    yearMaxEl.className = "su-filter-input su-filter-year";
    const venueEl = document.createElement("input");
    venueEl.type = "text";
    venueEl.placeholder = "Venue keyword";
    venueEl.value = f.venueKeyword || "";
    venueEl.className = "su-filter-input su-filter-venue";
    const pdfCheck = document.createElement("input");
    pdfCheck.type = "checkbox";
    pdfCheck.checked = !!f.hasPdf;
    pdfCheck.title = "Has PDF";
    pdfCheck.className = "su-filter-check";
    const pdfLabel = document.createElement("label");
    pdfLabel.className = "su-filter-label";
    pdfLabel.appendChild(pdfCheck);
    pdfLabel.appendChild(document.createTextNode(" PDF"));
    const qrCheck = document.createElement("input");
    qrCheck.type = "checkbox";
    qrCheck.checked = !!f.hasQuickRead;
    qrCheck.title = "Only results that have Scholar's Quick read link (you must be signed in to Google Scholar)";
    qrCheck.className = "su-filter-check";
    const qrLabel = document.createElement("label");
    qrLabel.className = "su-filter-label";
    qrLabel.appendChild(qrCheck);
    qrLabel.appendChild(document.createTextNode(" Quick read"));
    const codeCheck = document.createElement("input");
    codeCheck.type = "checkbox";
    codeCheck.checked = !!f.hasCode;
    codeCheck.title = "Has code link/repository";
    codeCheck.className = "su-filter-check";
    const codeLabel = document.createElement("label");
    codeLabel.className = "su-filter-label";
    codeLabel.appendChild(codeCheck);
    codeLabel.appendChild(document.createTextNode(" Code"));
    const citeEl = document.createElement("input");
    citeEl.type = "number";
    citeEl.placeholder = "≥ cites";
    citeEl.min = "0";
    citeEl.title = "Min citations";
    citeEl.value = f.minCitations || "";
    citeEl.className = "su-filter-input su-filter-cite";
    const authorEl = document.createElement("input");
    authorEl.type = "text";
    authorEl.placeholder = "Author match";
    authorEl.value = f.authorMatch || "";
    authorEl.className = "su-filter-input su-filter-author";
    const maxCiteEl = document.createElement("input");
    maxCiteEl.type = "number";
    maxCiteEl.placeholder = "≤ cites";
    maxCiteEl.min = "0";
    maxCiteEl.title = "Max citations";
    maxCiteEl.value = f.maxCitations || "";
    maxCiteEl.className = "su-filter-input su-filter-cite";
    const citesPerYearEl = document.createElement("input");
    citesPerYearEl.type = "number";
    citesPerYearEl.placeholder = "≥ cites/yr";
    citesPerYearEl.min = "0";
    citesPerYearEl.title = "Min citations per year";
    citesPerYearEl.value = f.minCitesPerYear || "";
    citesPerYearEl.className = "su-filter-input su-filter-cite";
    const inflMinEl = document.createElement("input");
    inflMinEl.type = "number";
    inflMinEl.placeholder = "≥ infl cites (proxy)";
    inflMinEl.min = "0";
    inflMinEl.title = "Influential citations (Semantic Scholar; attention proxy) min";
    inflMinEl.value = f.minInfluential || "";
    inflMinEl.className = "su-filter-input su-filter-cite";
    const inflMaxEl = document.createElement("input");
    inflMaxEl.type = "number";
    inflMaxEl.placeholder = "≤ infl cites (proxy)";
    inflMaxEl.min = "0";
    inflMaxEl.title = "Influential citations (Semantic Scholar; attention proxy) max";
    inflMaxEl.value = f.maxInfluential || "";
    inflMaxEl.className = "su-filter-input su-filter-cite";
    const affiliationEl = document.createElement("input");
    affiliationEl.type = "text";
    affiliationEl.placeholder = "Affiliation contains";
    affiliationEl.title = "Filter by author affiliation (OpenAlex)";
    affiliationEl.value = f.affiliationContains || "";
    affiliationEl.className = "su-filter-input su-filter-venue";
    const funderEl = document.createElement("input");
    funderEl.type = "text";
    funderEl.placeholder = "Funder contains";
    funderEl.title = "Filter by funder/award metadata (Crossref)";
    funderEl.value = f.funderContains || "";
    funderEl.className = "su-filter-input su-filter-venue";
    const fullTextCheck = document.createElement("input");
    fullTextCheck.type = "checkbox";
    fullTextCheck.checked = !!f.hasFullText;
    fullTextCheck.title = "Has full-text link (Crossref)";
    fullTextCheck.className = "su-filter-check";
    const fullTextLabel = document.createElement("label");
    fullTextLabel.className = "su-filter-label";
    fullTextLabel.appendChild(fullTextCheck);
    fullTextLabel.appendChild(document.createTextNode(" Full text"));
    const fundingCheck = document.createElement("input");
    fundingCheck.type = "checkbox";
    fundingCheck.checked = !!f.hasFunding;
    fundingCheck.title = "Has funder information (Crossref)";
    fundingCheck.className = "su-filter-check";
    const fundingLabel = document.createElement("label");
    fundingLabel.className = "su-filter-label";
    fundingLabel.appendChild(fundingCheck);
    fundingLabel.appendChild(document.createTextNode(" Funding"));
    const updatesCheck = document.createElement("input");
    updatesCheck.type = "checkbox";
    updatesCheck.checked = !!f.hasUpdates;
    updatesCheck.title = "Has corrections/updates (Crossref)";
    updatesCheck.className = "su-filter-check";
    const updatesLabel = document.createElement("label");
    updatesLabel.className = "su-filter-label";
    updatesLabel.appendChild(updatesCheck);
    updatesLabel.appendChild(document.createTextNode(" Updates"));
    const openCiteCheck = document.createElement("input");
    openCiteCheck.type = "checkbox";
    openCiteCheck.checked = !!f.hasOpenCitations;
    openCiteCheck.title = "Has open citations (OpenCitations)";
    openCiteCheck.className = "su-filter-check";
    const openCiteLabel = document.createElement("label");
    openCiteLabel.className = "su-filter-label";
    openCiteLabel.appendChild(openCiteCheck);
    openCiteLabel.appendChild(document.createTextNode(" Open cites"));
    const datasetCheck = document.createElement("input");
    datasetCheck.type = "checkbox";
    datasetCheck.checked = !!f.hasDatasetDoi;
    datasetCheck.title = "Has dataset DOI (DataCite)";
    datasetCheck.className = "su-filter-check";
    const datasetLabel = document.createElement("label");
    datasetLabel.className = "su-filter-label";
    datasetLabel.appendChild(datasetCheck);
    datasetLabel.appendChild(document.createTextNode(" Dataset DOI"));
    const softwareCheck = document.createElement("input");
    softwareCheck.type = "checkbox";
    softwareCheck.checked = !!f.hasSoftwareDoi;
    softwareCheck.title = "Has software DOI (DataCite)";
    softwareCheck.className = "su-filter-check";
    const softwareLabel = document.createElement("label");
    softwareLabel.className = "su-filter-label";
    softwareLabel.appendChild(softwareCheck);
    softwareLabel.appendChild(document.createTextNode(" Software DOI"));
    const oaCheck = document.createElement("input");
    oaCheck.type = "checkbox";
    oaCheck.checked = !!f.hasOa;
    oaCheck.title = "Free legal copy (Unpaywall)";
    oaCheck.className = "su-filter-check";
    const oaLabel = document.createElement("label");
    oaLabel.className = "su-filter-label";
    oaLabel.appendChild(oaCheck);
    oaLabel.appendChild(document.createTextNode(" Free legal copy"));
    const preprintCheck = document.createElement("input");
    preprintCheck.type = "checkbox";
    preprintCheck.checked = !!f.hasPreprint;
    preprintCheck.title = "Has arXiv preprint";
    preprintCheck.className = "su-filter-check";
    const preprintLabel = document.createElement("label");
    preprintLabel.className = "su-filter-label";
    preprintLabel.appendChild(preprintCheck);
    preprintLabel.appendChild(document.createTextNode(" Preprint"));
    const pubmedCheck = document.createElement("input");
    pubmedCheck.type = "checkbox";
    pubmedCheck.checked = !!f.hasPubmed;
    pubmedCheck.title = "Listed in PubMed";
    pubmedCheck.className = "su-filter-check";
    const pubmedLabel = document.createElement("label");
    pubmedLabel.className = "su-filter-label";
    pubmedLabel.appendChild(pubmedCheck);
    pubmedLabel.appendChild(document.createTextNode(" PubMed"));
    const pmcCheck = document.createElement("input");
    pmcCheck.type = "checkbox";
    pmcCheck.checked = !!f.hasPmc;
    pmcCheck.title = "Available in PubMed Central (PMC)";
    pmcCheck.className = "su-filter-check";
    const pmcLabel = document.createElement("label");
    pmcLabel.className = "su-filter-label";
    pmcLabel.appendChild(pmcCheck);
    pmcLabel.appendChild(document.createTextNode(" PMC"));
    const meshCheck = document.createElement("input");
    meshCheck.type = "checkbox";
    meshCheck.checked = !!f.hasMesh;
    meshCheck.title = "Has MeSH terms (PubMed)";
    meshCheck.className = "su-filter-check";
    const meshLabel = document.createElement("label");
    meshLabel.className = "su-filter-label";
    meshLabel.appendChild(meshCheck);
    meshLabel.appendChild(document.createTextNode(" MeSH"));
    const qualitySelect = document.createElement("select");
    qualitySelect.className = "su-filter-select su-filter-quality";
    qualitySelect.title = "Venue quality filter";
    qualitySelect.innerHTML = `
      <option value="">Quality: Any</option>
      <optgroup label="Scimago Quartiles">
        <option value="q1">Q1</option>
        <option value="q2">Q2</option>
        <option value="q3">Q3</option>
        <option value="q4">Q4</option>
      </optgroup>
      <optgroup label="JCR Quartiles">
        <option value="jcr-q1">JCR Q1</option>
        <option value="jcr-q2">JCR Q2</option>
        <option value="jcr-q3">JCR Q3</option>
        <option value="jcr-q4">JCR Q4</option>
      </optgroup>
      <optgroup label="ABDC">
        <option value="abdc-a*">ABDC A*</option>
        <option value="abdc-a">ABDC A</option>
        <option value="abdc-b">ABDC B</option>
        <option value="abdc-c">ABDC C</option>
        <option value="abdc-d">ABDC D</option>
        <option value="a">ABDC A/A*</option>
      </optgroup>
      <optgroup label="VHB">
        <option value="vhb-a+">VHB A+</option>
        <option value="vhb-a">VHB A</option>
        <option value="vhb-b">VHB B</option>
        <option value="vhb-c">VHB C</option>
        <option value="vhb-d">VHB D</option>
        <option value="vhb-e">VHB E</option>
        <option value="vhb">VHB (any)</option>
      </optgroup>
      <optgroup label="ABS">
        <option value="abs4star">ABS 4*</option>
        <option value="abs-4">ABS 4</option>
        <option value="abs-3">ABS 3</option>
        <option value="abs-2">ABS 2</option>
        <option value="abs-1">ABS 1</option>
      </optgroup>
      <optgroup label="Conference Lists">
        <option value="core-a*">CORE A*</option>
        <option value="core-a">CORE A</option>
        <option value="core-b">CORE B</option>
        <option value="core-c">CORE C</option>
        <option value="ccf-a">CCF A</option>
        <option value="ccf-b">CCF B</option>
        <option value="ccf-c">CCF C</option>
      </optgroup>
      <optgroup label="Curated Lists">
        <option value="ft50">FT50</option>
        <option value="utd24">UTD24</option>
        <option value="era">ERA 2023</option>
        <option value="norwegian-2">Norwegian Level 2</option>
        <option value="norwegian-1">Norwegian Level 1</option>
      </optgroup>
      <optgroup label="Other">
        <option value="if">Impact Factor (IF)</option>
        <option value="h5">Google Scholar h5</option>
        <option value="preprint">Preprint</option>
        <option value="findings">ACL Findings</option>
      </optgroup>
    `;
    qualitySelect.value = f.qualityFilter || "";
    const clearBtn = document.createElement("button");
    clearBtn.type = "button";
    clearBtn.className = "su-filter-clear";
    clearBtn.textContent = "Clear";
    clearBtn.title = "Clear all filters";
    const summarizeBtn = document.createElement("button");
    summarizeBtn.type = "button";
    summarizeBtn.className = "su-filter-clear su-summarize-ai";
    summarizeBtn.textContent = "Summarize (local AI)";
    summarizeBtn.title = "One-sentence contribution per result using Chrome Prompt API (Gemini Nano). Runs on your device; 100% private.";
    summarizeBtn.addEventListener("click", () => runLocalSummaries());
    const triageBtn = document.createElement("button");
    triageBtn.type = "button";
    triageBtn.className = "su-filter-clear su-summarize-ai su-triage-toggle";
    triageBtn.textContent = "Triage cards (local AI)";
    triageBtn.title = "Pro. Adds design, sample and setting under each result, read from the snippet by Chrome's on-device model. A value appears only if it is in the snippet. Nothing leaves your device.";
    triageBtn.addEventListener("click", () => toggleTriageCards(triageBtn));
    const sortSelect = document.createElement("select");
    sortSelect.className = "su-filter-sort-citations";
    sortSelect.title = "Sort search results by citation count";
    sortSelect.innerHTML = `
      <option value="default">Sort: default</option>
      <option value="high">Sort: citations (high→low)</option>
      <option value="low">Sort: citations (low→high)</option>
    `;
    sortSelect.value = window.suSearchSortByCitations || "default";
    sortSelect.addEventListener("change", () => {
      window.suSearchSortByCitations = sortSelect.value;
      applyCitationSort();
      apply();
    });
    const loadMoreBtn = document.createElement("button");
    loadMoreBtn.type = "button";
    loadMoreBtn.className = "su-filter-clear su-load-more-pages";
    loadMoreBtn.textContent = "Load more pages";
    loadMoreBtn.title = "Fetch next pages and append results here so filter matches appear without clicking Next.";
    loadMoreBtn.addEventListener("click", async () => {
      if (loadMoreBtn.disabled) return;
      const waitMs = await scholarCooldownLeftMs();
      if (waitMs > 0) {
        loadMoreBtn.textContent = `Scholar blocked a request recently. Try again in ${Math.ceil(waitMs / 60000)} min.`;
        setTimeout(() => { loadMoreBtn.textContent = "Load more pages"; }, 6000);
        pauseForScholarCooldown(() => { if (loadMoreBtn.isConnected) loadMoreBtn.click(); });
        return;
      }
      const maxPages = 5;
      const delayMs = 1500;
      loadMoreBtn.disabled = true;
      loadMoreBtn.textContent = "Loading…";
      let totalAdded = 0;
      let lastVisible = 0;
      let blockedBy = null;
      for (let i = 0; i < maxPages; i++) {
        const next = getNextPageUrl();
        if (!next) break;
        const out = await fetchNextPageAndStitch(state);
        totalAdded += out.added;
        lastVisible = out.visible;
        if (out.blocked) {
          blockedBy = out.blocked;
          scholarRetryAction = () => { if (loadMoreBtn.isConnected) loadMoreBtn.click(); };
          cooldownNoticeHidden = false;
          await noteScholarBlock(out.blocked);
          break;
        }
        if (!out.hasMore || out.added === 0) break;
        await new Promise((r) => setTimeout(r, delayMs));
      }
      loadMoreBtn.disabled = false;
      if (blockedBy) {
        loadMoreBtn.textContent = blockedBy === "captcha"
          ? "Scholar is asking for a check. Open a Scholar page, complete it, then try again."
          : "Scholar is limiting requests. Wait a few minutes, then try again.";
        setTimeout(() => { loadMoreBtn.textContent = "Load more pages"; }, 8000);
      } else {
        loadMoreBtn.textContent = totalAdded ? `Loaded ${totalAdded} more (${lastVisible} match)` : "Load more pages";
        if (totalAdded) setTimeout(() => { loadMoreBtn.textContent = "Load more pages"; }, 3000);
      }
    });
    const MAX_BATCH_PDFS = 25;
    const openTabsInBackground = async (urls) => {
      if (!urls || urls.length === 0) return 0;
      try {
        const res = await chrome.runtime.sendMessage({ action: "openTabs", urls });
        if (res?.ok) return typeof res.opened === "number" ? res.opened : urls.length;
      } catch {}
      // Fallback: open directly (may focus the new tabs depending on browser settings)
      for (const url of urls) {
        try {
          window.open(url, "_blank", "noopener");
        } catch (_) {}
      }
      return urls.length;
    };
    // Copy the DOIs the visible results show (from their links or snippets; no lookup), one per line.
    const copyDoisBtn = document.createElement("button");
    copyDoisBtn.type = "button";
    copyDoisBtn.className = "su-filter-clear su-copy-dois";
    copyDoisBtn.textContent = "Copy DOIs";
    copyDoisBtn.title = "Copy the DOIs shown by the visible results, one per line (only results whose own links or snippet contain a DOI).";
    copyDoisBtn.addEventListener("click", async () => {
      const { results } = scanResults();
      const dois = [];
      for (const r of results) {
        if (r.classList.contains("su-filtered-out") || r.classList.contains("su-hidden") || r.style.display === "none") continue;
        const doi = findResultDoi(
          Array.from(r.querySelectorAll("a[href]")).map((a) => a.getAttribute("href") || ""),
          r.querySelector(".gs_rs")?.textContent || ""
        );
        if (doi && !dois.includes(doi)) dois.push(doi);
      }
      const prev = "Copy DOIs";
      if (!dois.length) {
        copyDoisBtn.textContent = "No DOIs on this page";
      } else {
        try {
          await navigator.clipboard.writeText(dois.join("\n"));
          copyDoisBtn.textContent = `Copied ${dois.length} DOI${dois.length === 1 ? "" : "s"}`;
        } catch (_) {
          copyDoisBtn.textContent = "Could not copy";
        }
      }
      setTimeout(() => { copyDoisBtn.textContent = prev; }, 2500);
    });
    const openPdfBtn = document.createElement("button");
    openPdfBtn.type = "button";
    openPdfBtn.className = "su-filter-clear su-batch-open-pdf";
    openPdfBtn.textContent = "Open PDFs";
    openPdfBtn.title = "Open the top N available PDFs in background tabs (asks for confirmation).";
    openPdfBtn.addEventListener("click", async () => {
      const defaultCount = Number(safeSessionGet("su-batch-open-count") || "5") || 5;
      const raw = window.prompt(`Open how many PDFs? (max ${MAX_BATCH_PDFS})`, String(defaultCount));
      if (raw == null) return;
      const parsed = parseInt(raw, 10);
      if (!Number.isFinite(parsed) || parsed <= 0) {
        window.alert("Please enter a positive number.");
        return;
      }
      const desired = Math.min(parsed, MAX_BATCH_PDFS);
      safeSessionSet("su-batch-open-count", String(desired));
      const { results, isAuthorProfile } = scanResults();
      if (isAuthorProfile) {
        window.alert("Batch PDF open is only available on search result pages.");
        return;
      }
      const urls = [];
      const seen = new Set();
      for (const r of results) {
        if (r.classList.contains("su-filtered-out") || r.classList.contains("su-hidden") || r.style.display === "none") continue;
        const best = getBestPdfUrl(r);
        if (!best || !best.url) continue;
        if (seen.has(best.url)) continue;
        seen.add(best.url);
        urls.push(best.url);
        if (urls.length >= desired) break;
      }
      if (!urls.length) {
        window.alert("No PDFs found in the current results.");
        return;
      }
      const msg = urls.length < desired
        ? `Found ${urls.length} PDFs. Open them in background tabs?`
        : `Open ${urls.length} PDFs in background tabs?`;
      if (!window.confirm(msg)) return;
      const prevText = openPdfBtn.textContent;
      openPdfBtn.disabled = true;
      openPdfBtn.textContent = "Opening…";
      const opened = await openTabsInBackground(urls);
      openPdfBtn.textContent = opened ? `Opened ${opened}` : "Opened";
      setTimeout(() => {
        openPdfBtn.textContent = prevText;
        openPdfBtn.disabled = false;
      }, 2500);
    });
    const reviewBtn = document.createElement("button");
    reviewBtn.type = "button";
    reviewBtn.className = "su-filter-clear su-review-workspace";
    reviewBtn.textContent = "Review workspace";
    reviewBtn.title = "Open the systematic review workspace for screening and extraction.";
    reviewBtn.addEventListener("click", async () => {
      const entitlement = await getEntitlementStatus();
      if (!entitlement.paid) {
        promptPro({ featureId: "reviewWorkspace" });
        return;
      }
      openReviewOverlay();
    });
    showReviewProgressOnButton(reviewBtn);
    const readFilterValues = () => ({
      yearMin: yearMinEl.value.trim(),
      yearMax: yearMaxEl.value.trim(),
      venueKeyword: venueEl.value.trim(),
      hasPdf: pdfCheck.checked,
      hasQuickRead: qrCheck.checked,
      hasCode: codeCheck.checked,
      qualityFilter: qualitySelect.value || "",
      hasFullText: fullTextCheck.checked,
      hasFunding: fundingCheck.checked,
      hasOpenCitations: openCiteCheck.checked,
      hasDatasetDoi: datasetCheck.checked,
      hasSoftwareDoi: softwareCheck.checked,
      hasUpdates: updatesCheck.checked,
      hasOa: oaCheck.checked,
      hasPreprint: preprintCheck.checked,
      hasPubmed: pubmedCheck.checked,
      hasPmc: pmcCheck.checked,
      hasMesh: meshCheck.checked,
      minCitations: citeEl.value.trim(),
      authorMatch: authorEl.value.trim(),
      maxCitations: showAdvancedFilters ? maxCiteEl.value.trim() : "",
      minCitesPerYear: showAdvancedFilters ? citesPerYearEl.value.trim() : "",
      minInfluential: showAdvancedFilters ? inflMinEl.value.trim() : "",
      maxInfluential: showAdvancedFilters ? inflMaxEl.value.trim() : "",
      affiliationContains: showAdvancedFilters ? affiliationEl.value.trim() : "",
      funderContains: showAdvancedFilters ? funderEl.value.trim() : ""
    });
    const quickButtons = new Map();
    const currentYear = new Date().getFullYear();
    const quickDefs = [
      {
        id: "recent5",
        label: "Last 5y",
        patch: { yearMin: String(currentYear - 4), yearMax: String(currentYear) },
        isActive: (v) => v.yearMin === String(currentYear - 4) && v.yearMax === String(currentYear)
      },
      {
        id: "recent10",
        label: "Last 10y",
        patch: { yearMin: String(currentYear - 9), yearMax: String(currentYear) },
        isActive: (v) => v.yearMin === String(currentYear - 9) && v.yearMax === String(currentYear)
      },
      {
        id: "cites100",
        label: "≥100 cites",
        patch: { minCitations: "100" },
        isActive: (v) => v.minCitations === "100"
      }
    ];
    function updateQuickButtons() {
      try {
        const vals = readFilterValues();
        for (const def of quickDefs) {
          const btn = quickButtons.get(def.id);
          if (!btn) continue;
          const active = !!def.isActive(vals);
          btn.classList.toggle("su-quick-active", active);
        }
      } catch (_) {}
    }
    const applyFilterValues = (next) => {
      try {
        state.filters.yearMin = next.yearMin;
        state.filters.yearMax = next.yearMax;
        state.filters.venueKeyword = next.venueKeyword;
        state.filters.hasPdf = next.hasPdf;
        state.filters.hasQuickRead = next.hasQuickRead;
        state.filters.hasCode = next.hasCode;
        state.filters.qualityFilter = next.qualityFilter;
        state.filters.hasFullText = next.hasFullText;
        state.filters.hasFunding = next.hasFunding;
        state.filters.hasOpenCitations = next.hasOpenCitations;
        state.filters.hasDatasetDoi = next.hasDatasetDoi;
        state.filters.hasSoftwareDoi = next.hasSoftwareDoi;
        state.filters.hasUpdates = next.hasUpdates;
        state.filters.hasOa = next.hasOa;
        state.filters.hasPreprint = next.hasPreprint;
        state.filters.hasPubmed = next.hasPubmed;
        state.filters.hasPmc = next.hasPmc;
        state.filters.hasMesh = next.hasMesh;
        state.filters.minCitations = next.minCitations;
        state.filters.authorMatch = next.authorMatch;
        state.filters.maxCitations = next.maxCitations;
        state.filters.minCitesPerYear = next.minCitesPerYear;
        state.filters.minInfluential = next.minInfluential;
        state.filters.maxInfluential = next.maxInfluential;
        state.filters.affiliationContains = next.affiliationContains;
        state.filters.funderContains = next.funderContains;
        apply();
        saveClientFilterToStorage(state);
        updateToggleLabel();
        updateQuickButtons();
      } catch (_) {
        // Avoid breaking the page if apply/scanResults/filters throw
      }
    };
    let updateStateAndApply = () => {
      try {
        const next = readFilterValues();
        applyFilterValues(next);
      } catch (_) {
        // Avoid breaking the page if apply/scanResults/filters throw
      }
    };
    let filterDebounceId = null;
    const scheduleFilterApply = () => {
      if (filterDebounceId) clearTimeout(filterDebounceId);
      filterDebounceId = setTimeout(() => {
        filterDebounceId = null;
        updateStateAndApply();
      }, 180);
    };
    const onFilterInput = () => {
      updateToggleLabel();
      scheduleFilterApply();
    };
    [yearMinEl, yearMaxEl, venueEl, pdfCheck, qrCheck, codeCheck, qualitySelect, fullTextCheck, fundingCheck, updatesCheck, openCiteCheck, datasetCheck, softwareCheck, oaCheck, preprintCheck, pubmedCheck, pmcCheck, meshCheck, citeEl, authorEl, maxCiteEl, citesPerYearEl, inflMinEl, inflMaxEl, affiliationEl, funderEl].forEach((el) => {
      el.addEventListener("input", onFilterInput);
      el.addEventListener("change", updateStateAndApply);
    });
    const setFilterInputs = (vals) => {
      yearMinEl.value = vals.yearMin || "";
      yearMaxEl.value = vals.yearMax || "";
      venueEl.value = vals.venueKeyword || "";
      citeEl.value = vals.minCitations || "";
      authorEl.value = vals.authorMatch || "";
      pdfCheck.checked = !!vals.hasPdf;
      qrCheck.checked = !!vals.hasQuickRead;
      codeCheck.checked = !!vals.hasCode;
      qualitySelect.value = vals.qualityFilter || "";
      fullTextCheck.checked = !!vals.hasFullText;
      fundingCheck.checked = !!vals.hasFunding;
      updatesCheck.checked = !!vals.hasUpdates;
      openCiteCheck.checked = !!vals.hasOpenCitations;
      datasetCheck.checked = !!vals.hasDatasetDoi;
      softwareCheck.checked = !!vals.hasSoftwareDoi;
      oaCheck.checked = !!vals.hasOa;
      preprintCheck.checked = !!vals.hasPreprint;
      pubmedCheck.checked = !!vals.hasPubmed;
      pmcCheck.checked = !!vals.hasPmc;
      meshCheck.checked = !!vals.hasMesh;
      if (showAdvancedFilters) {
        maxCiteEl.value = vals.maxCitations || "";
        citesPerYearEl.value = vals.minCitesPerYear || "";
        inflMinEl.value = vals.minInfluential || "";
        inflMaxEl.value = vals.maxInfluential || "";
        affiliationEl.value = vals.affiliationContains || "";
        funderEl.value = vals.funderContains || "";
      }
      syncSlidersFromInputs();
    };
    function applyYearToAllPages() {
      const yMin = yearMinEl.value.trim();
      const yMax = yearMaxEl.value.trim();
      const urlYear = readYearFilterFromUrl();
      if (yMin === urlYear.yearMin && yMax === urlYear.yearMax) return;
      const newUrl = getScholarSearchUrl({ yearMin: yMin || null, yearMax: yMax || null });
      if (!newUrl || newUrl === window.location.href) return;
      saveClientFilterToStorage(state);
      window.location.assign(newUrl);
    }
    yearMinEl.addEventListener("blur", applyYearToAllPages);
    yearMaxEl.addEventListener("blur", applyYearToAllPages);
    clearBtn.addEventListener("click", () => {
      try {
        const url = new URL(window.location.href);
        const hadYear = url.searchParams.has("as_ylo") || url.searchParams.has("as_yhi");
        if (hadYear && url.pathname.includes("/scholar")) {
          url.searchParams.delete("as_ylo");
          url.searchParams.delete("as_yhi");
          url.searchParams.delete("start");
          safeSessionRemove(FILTER_STORAGE_KEY);
          window.location.assign(url.toString());
          return;
        }
        state.filters.yearMin = state.filters.yearMax = "";
        state.filters.venueKeyword = state.filters.authorMatch = "";
        state.filters.hasPdf = false;
        state.filters.hasQuickRead = false;
        state.filters.hasCode = false;
        state.filters.qualityFilter = "";
        state.filters.hasFullText = false;
        state.filters.hasFunding = false;
        state.filters.hasOpenCitations = false;
        state.filters.hasDatasetDoi = false;
        state.filters.hasSoftwareDoi = false;
        state.filters.hasUpdates = false;
        state.filters.hasOa = false;
        state.filters.hasPreprint = false;
        state.filters.hasPubmed = false;
        state.filters.hasPmc = false;
        state.filters.hasMesh = false;
        state.filters.minCitations = "";
        state.filters.maxCitations = "";
        state.filters.minCitesPerYear = "";
        state.filters.minInfluential = "";
        state.filters.maxInfluential = "";
        state.filters.affiliationContains = "";
        state.filters.funderContains = "";
        setFilterInputs({
          yearMin: "",
          yearMax: "",
          venueKeyword: "",
          hasPdf: false,
          hasQuickRead: false,
          hasCode: false,
          qualityFilter: "",
          hasFullText: false,
          hasFunding: false,
          hasOpenCitations: false,
          hasDatasetDoi: false,
          hasSoftwareDoi: false,
          hasUpdates: false,
          hasOa: false,
          hasPreprint: false,
          hasPubmed: false,
          hasPmc: false,
          hasMesh: false,
          minCitations: "",
          authorMatch: "",
          maxCitations: "",
          minCitesPerYear: "",
          minInfluential: "",
          maxInfluential: "",
          affiliationContains: "",
          funderContains: ""
        });
        applyFilterValues(readFilterValues());
      } catch (_) {}
    });
    const toggleBtn = document.createElement("button");
    toggleBtn.type = "button";
    toggleBtn.className = "su-filter-toggle";
    toggleBtn.setAttribute("aria-expanded", "false");
    toggleBtn.title = "Show/hide filter options";
    function updateToggleLabel() {
      try {
        const g = readFilterValues();
        const n = [
          g.yearMin,
          g.yearMax,
          g.venueKeyword,
          g.hasPdf,
          g.hasQuickRead,
          g.hasCode,
          g.qualityFilter,
          g.hasFullText,
          g.hasFunding,
          g.hasOpenCitations,
          g.hasDatasetDoi,
          g.hasSoftwareDoi,
          g.hasUpdates,
          g.hasOa,
          g.hasPreprint,
          g.hasPubmed,
          g.hasPmc,
          g.hasMesh,
          g.minCitations,
          g.authorMatch,
          g.maxCitations,
          g.minCitesPerYear,
          g.minInfluential,
          g.maxInfluential,
          g.affiliationContains,
          g.funderContains
        ].filter(
          (v) => (typeof v === "string" ? v.trim() : v)
        ).length;
        const arrow = bar && bar.classList.contains("su-filter-open") ? "▴" : "▾";
        if (toggleBtn) toggleBtn.textContent = n ? `Filter (${n}) ${arrow}` : `Filter ${arrow}`;
      } catch (_) {}
    }
    const applyQuickFilter = (def) => {
      const current = readFilterValues();
      const active = def.isActive(current);
      const next = { ...current };
      const boolKeys = new Set(["hasPdf", "hasQuickRead", "hasCode"]);
      for (const [key, value] of Object.entries(def.patch || {})) {
        if (active) {
          next[key] = boolKeys.has(key) ? false : "";
        } else {
          next[key] = value;
        }
      }
      setFilterInputs(next);
      applyFilterValues(readFilterValues());
    };
    const row = document.createElement("div");
    row.className = "su-within-results-filter-row";
    try {
      row.appendChild(yearMinEl);
      row.appendChild(yearMaxEl);
      row.appendChild(qualitySelect);
      row.appendChild(venueEl);
      row.appendChild(pdfLabel);
      row.appendChild(qrLabel);
      row.appendChild(codeLabel);
      row.appendChild(citeEl);
      row.appendChild(authorEl);
      row.appendChild(sortSelect);
      row.appendChild(clearBtn);
      row.appendChild(loadMoreBtn);
      row.appendChild(openPdfBtn);
      row.appendChild(copyDoisBtn);
      row.appendChild(reviewBtn);
      if (summarizeBtn) row.appendChild(summarizeBtn);
      if (triageBtn) row.appendChild(triageBtn);
    } catch (_) {
      // If any append fails, still try to show the bar with what we have
    }
    const signalsRow = document.createElement("div");
    signalsRow.className = "su-within-results-filter-row su-filter-signals-row";
    const signalsLabel = document.createElement("span");
    signalsLabel.className = "su-filter-label su-filter-label-text";
    signalsLabel.textContent = "Signals:";
    signalsRow.appendChild(signalsLabel);
    signalsRow.appendChild(fullTextLabel);
    signalsRow.appendChild(fundingLabel);
    signalsRow.appendChild(updatesLabel);
    signalsRow.appendChild(openCiteLabel);
    signalsRow.appendChild(datasetLabel);
    signalsRow.appendChild(softwareLabel);
    const signalsRow2 = document.createElement("div");
    signalsRow2.className = "su-within-results-filter-row su-filter-signals-row";
    const signalsLabel2 = document.createElement("span");
    signalsLabel2.className = "su-filter-label su-filter-label-text";
    signalsLabel2.textContent = "Access:";
    signalsRow2.appendChild(signalsLabel2);
    signalsRow2.appendChild(oaLabel);
    signalsRow2.appendChild(preprintLabel);
    signalsRow2.appendChild(pubmedLabel);
    signalsRow2.appendChild(pmcLabel);
    signalsRow2.appendChild(meshLabel);
    const advRow = document.createElement("div");
    advRow.className = "su-within-results-filter-row su-filter-advanced-row";
    if (showAdvancedFilters) {
      const advLabel = document.createElement("span");
      advLabel.className = "su-filter-label su-filter-label-text";
      advLabel.textContent = "Intel:";
      advRow.appendChild(advLabel);
      advRow.appendChild(maxCiteEl);
      advRow.appendChild(citesPerYearEl);
      advRow.appendChild(inflMinEl);
      advRow.appendChild(inflMaxEl);
      advRow.appendChild(affiliationEl);
      advRow.appendChild(funderEl);
    }
    const quickRow = document.createElement("div");
    quickRow.className = "su-within-results-filter-row su-filter-quick-row";
    for (const def of quickDefs) {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "su-filter-quick-btn";
      btn.textContent = def.label;
      btn.title = "Quick filter";
      btn.addEventListener("click", () => applyQuickFilter(def));
      quickRow.appendChild(btn);
      quickButtons.set(def.id, btn);
    }
    // --- Year range dual-thumb slider ---
    // Determine year bounds from current results (fall back to 1990–currentYear)
    const SLIDER_MIN_YEAR = 1990;
    const SLIDER_MAX_YEAR = currentYear;
    const sliderRow = document.createElement("div");
    sliderRow.className = "su-year-slider-row";
    const sliderLabel = document.createElement("span");
    sliderLabel.className = "su-year-slider-label";
    sliderLabel.textContent = "Years:";
    sliderRow.appendChild(sliderLabel);
    const sliderWrap = document.createElement("div");
    sliderWrap.className = "su-year-slider-wrap";
    const sliderTrack = document.createElement("div");
    sliderTrack.className = "su-year-slider-track";
    const sliderFill = document.createElement("div");
    sliderFill.className = "su-year-slider-fill";
    sliderTrack.appendChild(sliderFill);
    const sliderMin = document.createElement("input");
    sliderMin.type = "range";
    sliderMin.className = "su-year-slider-thumb su-year-slider-thumb-min";
    sliderMin.min = String(SLIDER_MIN_YEAR);
    sliderMin.max = String(SLIDER_MAX_YEAR);
    sliderMin.step = "1";
    sliderMin.value = String(f.yearMin ? Math.max(SLIDER_MIN_YEAR, parseInt(f.yearMin, 10)) : SLIDER_MIN_YEAR);
    const sliderMax = document.createElement("input");
    sliderMax.type = "range";
    sliderMax.className = "su-year-slider-thumb su-year-slider-thumb-max";
    sliderMax.min = String(SLIDER_MIN_YEAR);
    sliderMax.max = String(SLIDER_MAX_YEAR);
    sliderMax.step = "1";
    sliderMax.value = String(f.yearMax ? Math.min(SLIDER_MAX_YEAR, parseInt(f.yearMax, 10)) : SLIDER_MAX_YEAR);
    sliderTrack.appendChild(sliderMin);
    sliderTrack.appendChild(sliderMax);
    sliderWrap.appendChild(sliderTrack);
    sliderRow.appendChild(sliderWrap);
    const updateSliderFill = () => {
      const lo = parseInt(sliderMin.value, 10);
      const hi = parseInt(sliderMax.value, 10);
      const span = SLIDER_MAX_YEAR - SLIDER_MIN_YEAR;
      const leftPct = ((lo - SLIDER_MIN_YEAR) / span) * 100;
      const rightPct = ((SLIDER_MAX_YEAR - hi) / span) * 100;
      sliderFill.style.left = leftPct + "%";
      sliderFill.style.right = rightPct + "%";
    };
    // Sync sliders → text inputs
    sliderMin.addEventListener("input", () => {
      const lo = parseInt(sliderMin.value, 10);
      const hi = parseInt(sliderMax.value, 10);
      if (lo > hi) { sliderMin.value = String(hi); return; }
      yearMinEl.value = lo <= SLIDER_MIN_YEAR ? "" : String(lo);
      updateSliderFill();
      scheduleFilterApply();
    });
    sliderMax.addEventListener("input", () => {
      const lo = parseInt(sliderMin.value, 10);
      const hi = parseInt(sliderMax.value, 10);
      if (hi < lo) { sliderMax.value = String(lo); return; }
      yearMaxEl.value = hi >= SLIDER_MAX_YEAR ? "" : String(hi);
      updateSliderFill();
      scheduleFilterApply();
    });
    // Sync text inputs → sliders
    const syncSlidersFromInputs = () => {
      const lo = parseInt(yearMinEl.value, 10);
      const hi = parseInt(yearMaxEl.value, 10);
      sliderMin.value = String(Number.isFinite(lo) ? Math.max(SLIDER_MIN_YEAR, lo) : SLIDER_MIN_YEAR);
      sliderMax.value = String(Number.isFinite(hi) ? Math.min(SLIDER_MAX_YEAR, hi) : SLIDER_MAX_YEAR);
      updateSliderFill();
    };
    yearMinEl.addEventListener("input", syncSlidersFromInputs);
    yearMaxEl.addEventListener("input", syncSlidersFromInputs);
    updateSliderFill();
    // --- End year slider ---
    const body = document.createElement("div");
    body.className = "su-within-results-filter-body";
    body.appendChild(quickRow);
    body.appendChild(row);
    body.appendChild(signalsRow);
    body.appendChild(signalsRow2);
    if (showAdvancedFilters) body.appendChild(advRow);
    // Pro: reading-order control, or a small locked hint with an Unlock button.
    if (signalsUi) {
      const signalsToolbarRow = signalsUi.buildSignalsToolbarRow({
        settings: state.settings,
        allowed: signalsAllowed,
        onUnlock: () => promptPro({ feature: "The result signals" }),
        isAllowed: async () => !!(await refreshSignalsAllowed()).readingOrder
      });
      if (signalsToolbarRow) body.appendChild(signalsToolbarRow);
    }
    body.appendChild(sliderRow);
    // Escape closes the open filter popover and puts focus back on its button.
    document.addEventListener("keydown", (ek) => {
      if (ek.key !== "Escape" || !bar?.classList.contains("su-filter-open")) return;
      bar.classList.remove("su-filter-open");
      toggleBtn.setAttribute("aria-expanded", "false");
      updateToggleLabel();
      toggleBtn.focus();
    });
    toggleBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      if (bar) bar.classList.toggle("su-filter-open");
      const open = bar && bar.classList.contains("su-filter-open");
      toggleBtn.setAttribute("aria-expanded", String(open));
      updateToggleLabel();
      if (open) {
        const covPanel = document.getElementById("su-coverage");
        if (covPanel && !covPanel.hidden) importModuleWithRetry("dist/content/coverage-check.js").then((m) => m.hidePanel?.()).catch(() => {});
        const close = (e2) => {
          if (bar && !bar.contains(e2.target)) {
            bar.classList.remove("su-filter-open");
            toggleBtn.setAttribute("aria-expanded", "false");
            updateToggleLabel();
            document.removeEventListener("click", close);
          }
        };
        setTimeout(() => document.addEventListener("click", close), 0);
      }
    });
    state.filters = state.filters || {};
    updateToggleLabel();
    updateQuickButtons();
    const triggerRow = document.createElement("div");
    triggerRow.className = "su-filter-trigger-row";
    triggerRow.appendChild(toggleBtn);
    triggerRow.appendChild(reviewBtn);
    // The occasional tools (Related, Coverage check, Dim opened) share one menu, so Filter and Review workspace lead.
    const tools = createToolsMenu();
    if (window.suState?.settings?.showRelatedWorks !== false) {
      const relatedBtn = document.createElement("button");
      relatedBtn.type = "button";
      relatedBtn.className = "su-filter-clear su-related-works-btn";
      relatedBtn.textContent = "Related (OpenAlex)";
      relatedBtn.title = "Fetch conceptually related works for this query from OpenAlex.";
      relatedBtn.addEventListener("click", () => toggleRelatedWorksPanel(relatedBtn));
      tools.add(relatedBtn);
    }
    if (window.suState?.settings?.coverageCheck !== false) {
      // Free coverage check (src/content/coverage-check.js): the panel, the comparison with the active check and the Known badges.
      const coverageBtn = document.createElement("button");
      coverageBtn.type = "button";
      coverageBtn.className = "su-filter-clear su-coverage-open";
      coverageBtn.textContent = "Coverage check";
      coverageBtn.title = "Test this search against papers you already know are relevant.";
      const coverageModule = importModuleWithRetry("dist/content/coverage-check.js");
      coverageBtn.addEventListener("click", () => {
        // One panel at a time: the filter popover would cover the coverage panel.
        if (bar.classList.contains("su-filter-open")) {
          bar.classList.remove("su-filter-open");
          toggleBtn.setAttribute("aria-expanded", "false");
          updateToggleLabel();
        }
        coverageModule.then((m) => m.togglePanel()).catch((e) => console.warn("[SU] coverage check failed", e));
      });
      coverageModule
        .then((m) => m.initCoverageCheck({ button: coverageBtn, anchor: bar }))
        .catch((e) => {
          coverageBtn.hidden = true;
          console.warn("[SU] coverage check failed", e);
        });
      tools.add(coverageBtn);
    }
    triggerRow.appendChild(tools.wrap);
    bar.appendChild(triggerRow);
    bar.appendChild(body);
    const origUpdate = updateStateAndApply;
    updateStateAndApply = () => {
      try {
        origUpdate();
      } catch (_) {}
      updateToggleLabel();
    };
    // Sit in the page, directly above the result list, so the bar never floats over results while scrolling.
    // Only a layout without Scholar's result column falls back to the old fixed position.
    const resultList = document.getElementById("gs_res_ccl_mid");
    if (resultList?.parentElement) {
      resultList.parentElement.insertBefore(bar, resultList);
    } else {
      bar.classList.add("su-within-results-filter-floating");
      document.body.appendChild(bar);
    }
  }
  /**
   * "Review workspace (18/42)": how far the review the workspace opens on (its first project) has got. Read from local
   * storage only; nothing shows before a review has papers.
   */
  async function showReviewProgressOnButton(btn) {
    try {
      if (!seenMod?.reviewProgress || !getStorageMap) return;
      const projects = await getStorageMap("reviewProjects");
      const first = projects && Object.values(projects)[0];
      const progress = seenMod.reviewProgress(first);
      if (!progress.total || !btn.isConnected) return;
      btn.textContent = `Review workspace (${progress.screened}/${progress.total})`;
      btn.title = `${seenMod.reviewProgressLine(progress)}. Open the systematic review workspace for screening and extraction.`;
    } catch {
      // The plain label stays.
    }
  }
  /**
   * The toolbar's "Tools" button and its menu. The items are the tools' own buttons, so their code (labels,
   * aria-expanded, panels) works unchanged. Esc closes the menu and returns focus to "Tools"; so does a tool that
   * closes its panel while its button sits in the closed menu.
   */
  function createToolsMenu() {
    const wrap = document.createElement("div");
    wrap.className = "su-tools";
    const toggle = document.createElement("button");
    toggle.type = "button";
    toggle.className = "su-filter-clear su-tools-toggle";
    toggle.textContent = "Tools ▾";
    toggle.setAttribute("aria-haspopup", "true");
    toggle.setAttribute("aria-expanded", "false");
    const menu = document.createElement("div");
    menu.className = "su-tools-menu";
    menu.setAttribute("role", "group");
    menu.setAttribute("aria-label", "Tools");
    menu.hidden = true;
    const items = () => Array.from(menu.querySelectorAll("button")).filter((b) => !b.hidden && !b.disabled);
    const close = ({ focusToggle = false } = {}) => {
      if (menu.hidden) return;
      menu.hidden = true;
      toggle.setAttribute("aria-expanded", "false");
      document.removeEventListener("click", onDocClick, true);
      if (focusToggle) toggle.focus();
    };
    const onDocClick = (ev) => {
      if (ev.target === toggle) return;
      // A tool ran (or a click landed elsewhere): the menu has done its job.
      close();
    };
    toggle.addEventListener("click", (e) => {
      e.stopPropagation();
      if (!menu.hidden) { close(); return; }
      closeActionMenu();
      closeBadgePopover();
      menu.hidden = false;
      toggle.setAttribute("aria-expanded", "true");
      document.addEventListener("click", onDocClick, true);
      items()[0]?.focus();
    });
    wrap.addEventListener("keydown", (ev) => {
      if (menu.hidden) return;
      if (ev.key === "Escape") {
        ev.stopPropagation();
        close({ focusToggle: true });
        return;
      }
      if (ev.key === "ArrowDown" || ev.key === "ArrowUp") {
        const list = items();
        if (!list.length) return;
        ev.preventDefault();
        const i = list.indexOf(document.activeElement);
        const next = ev.key === "ArrowDown" ? (i + 1) % list.length : (i - 1 + list.length) % list.length;
        list[next].focus();
      }
    });
    // Focus leaving the menu (Tab past the last item) closes it.
    wrap.addEventListener("focusout", (ev) => {
      if (!wrap.contains(ev.relatedTarget)) close();
    });
    wrap.append(toggle, menu);
    const add = (btn) => {
      btn.classList.add("su-tools-item");
      menu.appendChild(btn);
      // A tool's panel that closes and puts focus back on its own (now hidden) button: send focus to Tools.
      // Only a real close (true -> false), not the button being set up as closed.
      new MutationObserver((records) => {
        const closed = records.some((r) => r.oldValue === "true") && btn.getAttribute("aria-expanded") === "false";
        if (!closed || !menu.hidden) return;
        requestAnimationFrame(() => {
          if (document.activeElement === btn || document.activeElement === document.body) toggle.focus();
        });
      }).observe(btn, { attributes: true, attributeFilter: ["aria-expanded"], attributeOldValue: true });
      syncToolsMenu();
    };
    return { wrap, toggle, menu, add };
  }
  /** Hide "Tools" when every tool in it is switched off. */
  function syncToolsMenu() {
    const wrap = document.querySelector(".su-tools");
    if (!wrap) return;
    const any = Array.from(wrap.querySelectorAll(".su-tools-menu button")).some((b) => !b.hidden);
    wrap.hidden = !any;
  }
  const FILTER_STORAGE_KEY = "su-filter-client";
  function loadClientFilterFromStorage() {
    try {
      const q = getScholarSearchQuery();
      if (!q) return null;
      const raw = safeSessionGet(FILTER_STORAGE_KEY);
      if (!raw) return null;
      const data = JSON.parse(raw);
      if (data && data.q === q) return data;
      return null;
    } catch {
      return null;
    }
  }
  function saveClientFilterToStorage(state) {
    try {
      const q = getScholarSearchQuery();
      if (!q || !state.filters) return;
      safeSessionSet(FILTER_STORAGE_KEY, JSON.stringify({
        q,
        venueKeyword: state.filters.venueKeyword || "",
        hasPdf: !!state.filters.hasPdf,
        hasQuickRead: !!state.filters.hasQuickRead,
        hasCode: !!state.filters.hasCode,
        qualityFilter: state.filters.qualityFilter || "",
        hasFullText: !!state.filters.hasFullText,
        hasFunding: !!state.filters.hasFunding,
        hasOpenCitations: !!state.filters.hasOpenCitations,
        hasDatasetDoi: !!state.filters.hasDatasetDoi,
        hasSoftwareDoi: !!state.filters.hasSoftwareDoi,
        hasUpdates: !!state.filters.hasUpdates,
        hasOa: !!state.filters.hasOa,
        hasPreprint: !!state.filters.hasPreprint,
        hasPubmed: !!state.filters.hasPubmed,
        hasPmc: !!state.filters.hasPmc,
        hasMesh: !!state.filters.hasMesh,
        minCitations: state.filters.minCitations || "",
        authorMatch: state.filters.authorMatch || "",
        maxCitations: state.filters.maxCitations || "",
        minCitesPerYear: state.filters.minCitesPerYear || "",
        minInfluential: state.filters.minInfluential || "",
        maxInfluential: state.filters.maxInfluential || "",
        affiliationContains: state.filters.affiliationContains || "",
        funderContains: state.filters.funderContains || ""
      }));
    } catch (_) {}
  }
  async function run() {
    const state = {
      saved: {},
      settings: null,
      qIndex: null,
      venueCache: new Map(),
      allPublicationsLoaded: false,
      authorAutoLoadDisabled: false,
      authorStatsPartial: false,
      activeFilter: null,
      filters: {},
      localCohortSampleCache: new Map(),
      localCohortSampleAttempts: new Set(),
      localCohortSampleInFlight: new Map(),
      localCohortSamplePageCache: new Map(),
      localCohortSampleRequestCount: 0,
      localCohortPersistent: {},
      emergingPrefetchSeen: new Set(),
      emergingPrefetchScheduled: false,
      criticalRenderUntil: 0
    };
    try {
      await refreshState(state);
    } catch (e) {
      console.warn("[SU] refreshState failed during bootstrap; falling back to defaults", e);
      state.saved = {};
      state.settings = { ...DEFAULT_SETTINGS };
      state.qIndex = compileQualityIndex(state.settings, {
        quartilesIndex: {},
        jcrIndex: {},
        vhbIndex: new Map(),
        impactIndex: new Map(),
        eraSet: new Set(),
        absIndex: new Map(),
        norwegianMap: new Map(),
        h5Index: {}
      });
      state.qIndexCache = null;
      state.quartilesIndex = {};
      state.quartilesMeta = null;
      state.jcrIndex = {};
      state.jcrMeta = null;
      state.trajectoryVenueExpected = {};
      state.localCohortPersistent = {};
    }
    initSeenTracking(state);
    // Not awaited: the first render must not wait for the review projects.
    loadScreenedState(state);
    if (window.matchMedia && !window.__suThemeListener) {
      window.__suThemeListener = true;
      window.matchMedia("(prefers-color-scheme: dark)").addListener(() => {
        if (window.suState?.settings?.theme === "auto") applyTheme("auto");
      });
    }
    const q = getScholarSearchQuery();
    if (q) {
      const urlYear = readYearFilterFromUrl();
      const stored = loadClientFilterFromStorage();
      state.filters = {
        yearMin: urlYear.yearMin,
        yearMax: urlYear.yearMax,
        venueKeyword: (stored && stored.venueKeyword) || "",
        hasPdf: !!(stored && stored.hasPdf),
        hasQuickRead: !!(stored && stored.hasQuickRead),
        hasCode: !!(stored && stored.hasCode),
        qualityFilter: (stored && stored.qualityFilter) || "",
        hasFullText: !!(stored && stored.hasFullText),
        hasFunding: !!(stored && stored.hasFunding),
        hasOpenCitations: !!(stored && stored.hasOpenCitations),
        hasDatasetDoi: !!(stored && stored.hasDatasetDoi),
        hasSoftwareDoi: !!(stored && stored.hasSoftwareDoi),
        hasUpdates: !!(stored && stored.hasUpdates),
        hasOa: !!(stored && stored.hasOa),
      hasPreprint: !!(stored && stored.hasPreprint),
      hasPubmed: !!(stored && stored.hasPubmed),
      hasPmc: !!(stored && stored.hasPmc),
      hasMesh: !!(stored && stored.hasMesh),
      minCitations: (stored && stored.minCitations) || "",
      authorMatch: (stored && stored.authorMatch) || "",
      maxCitations: (stored && stored.maxCitations) || "",
      minCitesPerYear: (stored && stored.minCitesPerYear) || "",
      minInfluential: (stored && stored.minInfluential) || "",
      maxInfluential: (stored && stored.maxInfluential) || "",
      affiliationContains: (stored && stored.affiliationContains) || "",
      funderContains: (stored && stored.funderContains) || ""
    };
  }
    // Extract author name if on author profile page
    let authorVariations;
    const isAuthorProfilePage = document.querySelector(".gsc_a_tr") !== null;
    if (isAuthorProfilePage) {
      const authorName = extractAuthorName();
      if (authorName) {
        authorVariations = generateAuthorNameVariations(authorName);
        state.authorVariations = authorVariations;
      }
      const scholarId = new URL(window.location.href).searchParams.get("user");
      try {
        const [featureToggles, citedByColorScheme] = await Promise.all([
          getAuthorFeatureToggles(scholarId),
          getAuthorCitedByColorScheme(scholarId)
        ]);
        state.authorFeatureToggles = featureToggles;
        state.citedByColorScheme = citedByColorScheme;
      } catch (e) {
        console.warn("[SU] author profile settings bootstrap failed", e);
      }
      ensureGraphStateForAuthor(scholarId, authorName || getScholarAuthorName()).catch((e) => {
        console.warn("[SU] graph state bootstrap failed", e);
      });
      if (scholarId && state.settings && state.settings.top2pctPanel !== false) {
        setTimeout(() => { runTop2pctPanel(scholarId); }, 0);
      }
    }
    const scheduleNonCriticalBootstrap = () => {
      if (state.__suNonCriticalScheduled) return;
      state.__suNonCriticalScheduled = true;
      const runDeferred = async () => {
        try {
          await ensureExternalSignalCacheLoaded();
        } catch (e) {
          console.warn("[SU] external signal cache bootstrap failed", e);
        }
        try {
          await ensureSemanticExpansionPanel(state);
        } catch (e) {
          console.warn("[SU] semantic expansion bootstrap failed", e);
        }
        try {
          await ensureApiKeyBanner(state);
        } catch (e) {
          console.warn("[SU] API key banner bootstrap failed", e);
        }
        try {
          ensureSearchSyntaxHighlighting();
        } catch (e) {
          console.warn("[SU] syntax highlighting bootstrap failed", e);
        }
        try {
          await maybeRunGraphMonitorCheck();
        } catch (e) {
          console.warn("[SU] graph monitor check failed", e);
        }
      };
      if (typeof requestIdleCallback === "function") {
        requestIdleCallback(() => { runDeferred().catch(() => {}); }, { timeout: 1500 });
      } else {
        setTimeout(() => { runDeferred().catch(() => {}); }, 250);
      }
    };
    let scheduled = false;
    let processing = false;
    let needsRerun = false;
    let forceFull = true;
    const pendingDirtyRows = new Set();
    const UI_BATCH_SIZE = 10;
    const VIEWPORT_MARGIN = 200;
    const AUTHOR_AUTOLOAD_MAX = 200;
    let viewObserver = null;
    const visibleRows = new Set();
    const markDirtyRow = (row) => {
      if (!row || !row.isConnected) return;
      row.dataset.suDirty = "1";
      invalidateRowCache(row);
      pendingDirtyRows.add(row);
    };
    const ensureViewObserver = () => {
      if (viewObserver || typeof IntersectionObserver === "undefined") return;
      viewObserver = new IntersectionObserver((entries) => {
        const newlyVisible = [];
        for (const entry of entries) {
          const row = entry.target;
          if (entry.isIntersecting) {
            row.dataset.suInView = "1";
            visibleRows.add(row);
            newlyVisible.push(row);
          } else {
            row.dataset.suInView = "0";
            visibleRows.delete(row);
          }
        }
        if (newlyVisible.length > 0) scheduleProcess({ rows: newlyVisible });
      }, { rootMargin: `${VIEWPORT_MARGIN}px`, threshold: 0 });
    };
    const observeRow = (row) => {
      ensureViewObserver();
      if (!viewObserver || row.__suObserved) return;
      row.__suObserved = true;
      viewObserver.observe(row);
    };
    const processDirtyRows = async (rows, isAuthorProfile) => {
      if (!rows || rows.length === 0) return;
      const filteredRows = rows.filter((r) => r && r.isConnected);
      if (filteredRows.length === 0) return;
      if (typeof IntersectionObserver !== "undefined") {
        for (const r of filteredRows) observeRow(r);
      }
      if (!isAuthorProfile) {
        applyResultFiltersToRows(filteredRows, state);
      }
      await Promise.all(
        filteredRows.map((r) =>
          ensureResultUI(r, state, isAuthorProfile, { inViewport: r.dataset.suInView === "1" })
            .then(() => {
              if (isAuthorProfile && state.authorVariations && state.authorVariations.length > 0) {
                highlightAuthorName(r, state.authorVariations);
              }
            })
            .catch(() => {})
        )
      );
    };
    const processAll = async () => {
      if (document.hidden) return;
      if (processing) {
        needsRerun = true;
        return;
      }
      state.criticalRenderUntil = performance.now() + 1200;
      processing = true;
      const doFull = forceFull || pendingDirtyRows.size === 0;
      const dirtyRows = doFull ? [] : Array.from(pendingDirtyRows);
      forceFull = false;
      pendingDirtyRows.clear();
      try {
        // A "View article" page has no result rows: it gets its own features and nothing else.
        if (document.getElementById("gsc_oci_table")) {
          await renderArticlePage(state).catch((e) => console.warn("[SU] article page", e));
          return;
        }
        let { results, isAuthorProfile } = scanResults();
        if (!isAuthorProfile && window.suSearchSortByCitations && window.suSearchSortByCitations !== "default") {
          applyCitationSort();
          const next = scanResults();
          results = next.results;
        }
        if (isAuthorProfile) {
          const showMoreBtn = document.getElementById("gsc_bpf_more");
          const fullyLoadedNow = !showMoreBtn || showMoreBtn.disabled;
          if (fullyLoadedNow) {
            state.allPublicationsLoaded = true;
            state.authorStatsPartial = false;
            state.authorAutoLoadDisabled = false;
          }
        }
        if (!doFull) {
          await processDirtyRows(dirtyRows, isAuthorProfile);
          return;
        }
      // First pass: extract venues from all results and find the best one for each paper
      if (!isAuthorProfile) {
        const venueMap = new Map(); // clusterId -> best venue info
        for (const r of results) {
          try {
            let paper = getCachedPaperFast(r);
            if (!paper.authorsVenue || paper.authorsVenue.includes("…") || paper.authorsVenue.length < 20) {
              paper = getCachedPaperFull(r);
            }
            const clusterId = paper.clusterId || paper.key;
            if (clusterId) {
              const currentVenue = paper.venue || "";
              const existing = venueMap.get(clusterId);
              // Score venues: prefer complete, non-truncated venues with journal/conference names
              const scoreVenue = (venue) => {
                if (!venue) return 0;
                let score = venue.length; // Longer is generally better
                if (venue.includes("…") || venue.includes("…")) score -= 1000; // Heavily penalize truncated
                if (venue.toLowerCase().includes("journal")) score += 50;
                if (venue.toLowerCase().includes("conference")) score += 50;
                if (venue.match(/\d+\s*\([^)]*\)/)) score -= 20; // Penalize if still has volume/issue
                if (venue.length < 10) score -= 50; // Penalize very short venues
                return score;
              };
              const currentScore = scoreVenue(currentVenue);
              const existingScore = existing ? scoreVenue(existing) : -1;
              // Keep the best scored venue
              if (currentScore > existingScore) {
                venueMap.set(clusterId, currentVenue);
              }
            }
          } catch {
            // Skip errors
          }
        }
        // Update cache in state
        state.venueCache.clear();
        for (const [clusterId, venue] of venueMap) {
          state.venueCache.set(clusterId, venue);
        }
      }
      // Second pass: process all results with shared venue information
      // First, apply filters if active (quality filter and/or author position filter)
      const authorTopicFilters = normalizeTopicFilters(window.suAuthorTitleFilters || window.suAuthorTitleFilter);
      const authorVenueFilter = String(window.suAuthorVenueFilter || "").trim().toLowerCase();
      const authorCoauthorFilter = String(window.suAuthorCoauthorFilter || "").trim();
      const authorCitationBand = window.suAuthorCitationBand || null;
      if (isAuthorProfile && (window.suActiveFilter || (window.suAuthorPositionFilter && window.suAuthorPositionFilter !== "all") || authorTopicFilters.length || authorVenueFilter || authorCoauthorFilter || authorCitationBand)) {
        for (const r of results) {
          try {
            const paper = getCachedAuthorPaper(r);
            let show = true;
            if (window.suActiveFilter) {
              show = show && paperMatchesFilter(paper, window.suActiveFilter, state);
            }
            if (window.suAuthorPositionFilter && window.suAuthorPositionFilter !== "all") {
              show = show && paperMatchesPositionFilter(paper, window.suAuthorPositionFilter, state.authorVariations);
            }
            if (authorTopicFilters.length) show = show && paperMatchesTitleTokens(paper, authorTopicFilters);
            if (authorVenueFilter) {
              const venueKey = normalizeVenueKey(paper.venue || "");
              show = show && venueKey === authorVenueFilter;
            }
            if (authorCoauthorFilter) {
              show = show && paperHasCoauthor(paper, authorCoauthorFilter);
            }
            if (authorCitationBand) {
              const citations = getCachedAuthorCitationCount(r);
              const min = Number(authorCitationBand.min || 0);
              const max = authorCitationBand.max === Infinity ? Infinity : Number(authorCitationBand.max || 0);
              show = show && citations >= min && citations <= max;
            }
            r.style.display = show ? "" : "none";
          } catch {
            r.style.display = "none";
          }
        }
      } else {
        for (const r of results) {
          r.style.display = "";
        }
      }
      // New since last visit: compute page key and which keys are new
      const pageKey = (location.pathname || "") + (location.search || "");
      if (state.settings.showNewSinceLastVisit) {
        try {
          const cache = await getPageVisitCache();
          const previous = cache[pageKey];
          const previousSeen = new Set(Array.isArray(previous?.seenKeys) ? previous.seenKeys : []);
          const currentKeys = [];
          for (const r of results) {
            if (r.style.display === "none") continue;
            try {
              let paper = isAuthorProfile ? getCachedAuthorPaper(r) : getCachedPaperFast(r);
              if (!isAuthorProfile && (!paper.authorsVenue || paper.authorsVenue.includes("…")) && !paper.clusterId && !paper.url) {
                paper = getCachedPaperFull(r);
              }
              if (paper?.key) currentKeys.push(paper.key);
            } catch {}
          }
          state.newSinceLastVisitKeys = new Set(currentKeys.filter((k) => !previousSeen.has(k)));
          state.currentResultKeys = currentKeys;
          state.currentPageKey = pageKey;
        } catch {
          state.newSinceLastVisitKeys = new Set();
          state.currentResultKeys = [];
          state.currentPageKey = pageKey;
        }
      } else {
        state.newSinceLastVisitKeys = new Set();
        state.currentResultKeys = [];
      }
      if (state.settings.showCitationSpike || state.settings.showEmergingScore) {
        try {
          state.citationSnapshots = await getCitationSnapshots();
        } catch {
          state.citationSnapshots = {};
        }
      } else {
        state.citationSnapshots = {};
      }
      // Compute velocity bucket averages for trajectory arrows
      const needsVelocityBuckets = state.settings.viewMode !== "minimal";
      if (needsVelocityBuckets) {
        const bucketSums = { early: 0, mid: 0, late: 0 };
        const bucketCounts = { early: 0, mid: 0, late: 0 };
        for (const r of results) {
          if (r.style.display === "none") continue;
          let paper;
          try {
            paper = isAuthorProfile ? getCachedAuthorPaper(r) : getCachedPaperFast(r);
          } catch {
            continue;
          }
          const citations = isAuthorProfile ? getCachedAuthorCitationCount(r) : getCitationCountFromResult(r);
          const data = computeVelocityValue(citations, paper.year);
          if (!data) continue;
          const bucket = getVelocityBucket(data.yearsAgo);
          bucketSums[bucket] += data.velocity;
          bucketCounts[bucket] += 1;
        }
        state.velocityBucketAvg = {
          early: bucketCounts.early ? bucketSums.early / bucketCounts.early : 0,
          mid: bucketCounts.mid ? bucketSums.mid / bucketCounts.mid : 0,
          late: bucketCounts.late ? bucketSums.late / bucketCounts.late : 0
        };
      } else {
        state.velocityBucketAvg = { early: 0, mid: 0, late: 0 };
      }
      if (state.settings.showEmergingScore) {
        try {
          state.localCohortExpected = buildLocalCohortExpected(results, isAuthorProfile, state.settings.emergingScoreMinCohort);
          persistLocalCohortObservations(state);
        } catch {
          state.localCohortExpected = new Map();
        }
      } else {
        state.localCohortExpected = new Map();
      }
      window.suState = state;
      // Now process UI: visible rows first, offscreen rows when they enter viewport
      const visibleResults = results.filter((r) => r.style.display !== "none");
      const processBatch = (rows, inViewportDefault = false) =>
        Promise.all(
          rows.map((r) =>
            ensureResultUI(r, state, isAuthorProfile, { inViewport: inViewportDefault || r.dataset.suInView === "1" }).then(() => {
              if (isAuthorProfile && state.authorVariations && state.authorVariations.length > 0) {
                highlightAuthorName(r, state.authorVariations);
              }
            }).catch(() => {})
          )
        );
      let initialRowsForPrefetch = [];
      if (typeof IntersectionObserver !== "undefined") {
        ensureViewObserver();
        for (const r of visibleResults) observeRow(r);
        for (const r of Array.from(visibleRows)) {
          if (!r.isConnected) visibleRows.delete(r);
        }
        let initialRows = visibleRows.size > 0 ? Array.from(visibleRows) : visibleResults.slice(0, UI_BATCH_SIZE);
        // Rows already rendered under an older epoch (e.g. the cold pass before the quartile
        // lists arrived) must be re-rendered too, even when the observer has not reported them.
        const epochNow = String(state.renderEpoch || 0);
        const staleRendered = visibleResults.filter(
          (r) => r.dataset.suRenderEpoch !== undefined && r.dataset.suRenderEpoch !== epochNow && !initialRows.includes(r)
        );
        if (staleRendered.length > 0) initialRows = initialRows.concat(staleRendered);
        initialRowsForPrefetch = initialRows.slice();
        if (initialRows.length > 0) {
          initialRows.forEach((r) => { r.dataset.suInView = "1"; });
          await processBatch(initialRows, true);
        }
      } else {
        // Fallback for older browsers: process above-the-fold rows only
        const viewportHeight = window.innerHeight;
        const initialRows = [];
        for (const r of visibleResults) {
          try {
            if (r.getBoundingClientRect().top < viewportHeight + VIEWPORT_MARGIN) {
              initialRows.push(r);
              if (initialRows.length >= UI_BATCH_SIZE) break;
            }
          } catch {
            initialRows.push(r);
            if (initialRows.length >= UI_BATCH_SIZE) break;
          }
        }
        initialRowsForPrefetch = initialRows.slice();
        if (initialRows.length > 0) {
          initialRows.forEach((r) => { r.dataset.suInView = "1"; });
          await processBatch(initialRows, true);
        }
      }
      state.criticalRenderUntil = performance.now() + 400;
      // "New since your last visit": every row of the page, rendered or not, so the visit is recorded whole.
      if (newSinceMod && !isAuthorProfile && state.settings?.showSeenMarkers !== false) {
        const rows = [];
        for (const r of results) {
          const paper = getCachedPaperFast(r);
          if (paper) rows.push({ el: r, ...seenRowInfo(paper) });
        }
        newSinceMod.applyNewSinceMarkers(rows, getScholarSearchQuery()).catch(() => {});
      }
      const skipPrefetch = state.skipNextPrefetch;
      state.skipNextPrefetch = false;
      if (!skipPrefetch && initialRowsForPrefetch.length > 0) {
        scheduleEmergingPrefetch(initialRowsForPrefetch, state, isAuthorProfile);
      }
      // Smart-rename PDF: build url -> { author, year, title } for onDeterminingFilename in background
      try {
        const pdfUrlToMetadata = {};
        for (const r of results) {
          if (r.style.display === "none") continue;
          const pdfInfo = getBestPdfUrl(r);
          if (!pdfInfo?.url) continue;
          let paper;
          try {
            paper = isAuthorProfile ? getCachedAuthorPaper(r) : getCachedPaperFast(r);
          } catch {
            continue;
          }
          const authorsPart = (paper.authorsVenue || "").split(/\s*[-–—]\s*/)[0] || "";
          const firstAuthor = authorsPart.split(/\s*,\s*|\s+and\s+/i).map((s) => s.trim()).filter(Boolean)[0] || "Unknown";
          const year = paper.year != null ? String(paper.year).replace(/\D/g, "").slice(0, 4) : "";
          pdfUrlToMetadata[pdfInfo.url] = { author: firstAuthor, year: year || undefined, title: paper.title || "Paper" };
        }
        if (chrome.storage?.session?.set) {
          try {
            if (!sameFlatObject(state.pdfUrlToMetadataCache, pdfUrlToMetadata)) {
              state.pdfUrlToMetadataCache = pdfUrlToMetadata;
              // Merge into the shared map so a download from another open search still finds its name.
              await addPdfMetadata(pdfUrlToMetadata);
            }
          } catch (e) {
            if (!String(e?.message || "").includes("Extension context invalidated")) throw e;
          }
        }
      } catch {
        // Non-fatal
      }
      // Re-apply sort by citations/year if toggle is on (e.g. after "Show more")
      if (isAuthorProfile && window.suAuthorSortByVelocity) {
        applyAuthorSort();
      }
      if (isAuthorProfile) {
        const filterBar = document.getElementById("su-within-results-filter");
        if (filterBar) filterBar.style.display = "none";
      } else {
        applyVersionGrouping(results, state);
        ensureFilterBar(state);
        applyResultFilters(results, state);
      }
      if (isAuthorProfile) markAuthorProfileTitleToolbar();
      if (!isAuthorProfile && state.settings.showTrendTracker) {
        const q = getScholarSearchQuery();
        if (q) {
          try {
            if (!trendTracker_initTrendPanel) {
              const trendMod = await importModuleWithRetry("dist/content/trend-tracker.js");
              trendTracker_initTrendPanel = trendMod.initTrendPanel;
              trendTracker_destroyTrendPanel = trendMod.destroyTrendPanel;
            }
            const container = document.getElementById("gs_res_ccl_mid") || document.getElementById("gs_res_ccl") || document.querySelector("#gs_bdy");
            if (container) {
              trendTracker_initTrendPanel(container, q, state.settings);
            }
          } catch (e) {
            console.warn("[SU] trend tracker init failed", e);
          }
        }
      } else if (!isAuthorProfile && !state.settings.showTrendTracker && trendTracker_destroyTrendPanel) {
        trendTracker_destroyTrendPanel();
      }
      // Update author stats if on author profile page (use only visible rows when a filter is active)
      if (isAuthorProfile && state.settings && state.settings.showQualityBadges) {
        const visibleAuthorResults = results.filter(
          (r) => r.style.display !== "none" && !r.classList.contains("su-filtered-out")
        );
        if (!state.allPublicationsLoaded && !state.authorAutoLoadDisabled && state.authorAutoLoadRunning) {
          // A load-all is already in progress. Each "Show more" adds rows and triggers another pass,
          // which used to start another loop on top of the running one.
        } else if (!state.allPublicationsLoaded && !state.authorAutoLoadDisabled && !state.settings.autoLoadAuthorPapers) {
          // Auto-load is off (the default): no extra Scholar requests on a profile visit. Stats cover the loaded
          // papers and say so, with a "Load all for full stats" button that runs the same loader on request.
          const moreBtn = document.getElementById("gsc_bpf_more");
          state.authorStatsPartial = !!(moreBtn && !moreBtn.disabled);
          const fullStats = computeAuthorStats(visibleAuthorResults, state, window.suAuthorPositionFilter);
          await renderAuthorStatsWithGrowth(fullStats);
        } else if (!state.allPublicationsLoaded && !state.authorAutoLoadDisabled) {
          state.authorAutoLoadRunning = true;
          renderAuthorStats({ qualityCounts: { q1: 0, a: 0, vhb: 0, utd24: 0, ft50: 0, abs4star: 0 }, totalPublications: 0, totalCitations: 0, avgCitations: 0, recentActivity: { last5Years: 0 } }, true);
          const runLoadAll = () => {
            loadAllPublicationsRecursively({ maxPubs: AUTHOR_AUTOLOAD_MAX }).then(async (loadResult) => {
              state.authorAutoLoadRunning = false;
              const fullyLoaded = loadResult && loadResult.status === "complete";
              state.allPublicationsLoaded = fullyLoaded;
              state.authorStatsPartial = !fullyLoaded;
              state.authorAutoLoadDisabled = !fullyLoaded;
              const allResults = scanResults().results;
              const authorTopicFilters2 = normalizeTopicFilters(window.suAuthorTitleFilters || window.suAuthorTitleFilter);
              const authorVenueFilter2 = String(window.suAuthorVenueFilter || "").trim().toLowerCase();
              const authorCoauthorFilter2 = String(window.suAuthorCoauthorFilter || "").trim();
              const authorCitationBand2 = window.suAuthorCitationBand || null;
              if (window.suActiveFilter || (window.suAuthorPositionFilter && window.suAuthorPositionFilter !== "all") || authorTopicFilters2.length || authorVenueFilter2 || authorCoauthorFilter2 || authorCitationBand2) {
                for (const r of allResults) {
                  try {
                    const paper = getCachedAuthorPaper(r);
                    let show = true;
                    if (window.suActiveFilter) show = show && paperMatchesFilter(paper, window.suActiveFilter, state);
                    if (window.suAuthorPositionFilter && window.suAuthorPositionFilter !== "all") show = show && paperMatchesPositionFilter(paper, window.suAuthorPositionFilter, state.authorVariations);
                    if (authorTopicFilters2.length) show = show && paperMatchesTitleTokens(paper, authorTopicFilters2);
                    if (authorVenueFilter2) {
                      const venueKey = normalizeVenueKey(paper.venue || "");
                      show = show && venueKey === authorVenueFilter2;
                    }
                    if (authorCoauthorFilter2) {
                      show = show && paperHasCoauthor(paper, authorCoauthorFilter2);
                    }
                    if (authorCitationBand2) {
                      const citations = getCachedAuthorCitationCount(r);
                      const min = Number(authorCitationBand2.min || 0);
                      const max = authorCitationBand2.max === Infinity ? Infinity : Number(authorCitationBand2.max || 0);
                      show = show && citations >= min && citations <= max;
                    }
                    r.style.display = show ? "" : "none";
                  } catch {
                    r.style.display = "none";
                  }
                }
              }
              const visible = allResults.filter((r) => r.style.display !== "none" && !r.classList.contains("su-filtered-out"));
              const fullStats = computeAuthorStats(visible, state, window.suAuthorPositionFilter);
              await renderAuthorStatsWithGrowth(fullStats);
            }).catch(async () => {
              state.authorAutoLoadRunning = false;
              state.authorStatsPartial = true;
              state.authorAutoLoadDisabled = true;
              const fullStats = computeAuthorStats(visibleAuthorResults, state, window.suAuthorPositionFilter);
              await renderAuthorStatsWithGrowth(fullStats);
            });
          };
          if (typeof requestIdleCallback === "function") {
            requestIdleCallback(runLoadAll, { timeout: 1500 });
          } else {
            setTimeout(runLoadAll, 600);
          }
        } else {
          const fullStats = computeAuthorStats(visibleAuthorResults, state, window.suAuthorPositionFilter);
          await renderAuthorStatsWithGrowth(fullStats);
        }
      }
      // Persist visit cache for "new since last visit" next time
      if (state.settings.showNewSinceLastVisit && state.currentPageKey && Array.isArray(state.currentResultKeys) && state.currentResultKeys.length >= 0) {
        setPageVisitCacheEntry(state.currentPageKey, state.currentResultKeys).catch(() => {});
      }
      } finally {
        processing = false;
        if (needsRerun) {
          needsRerun = false;
          scheduleProcess();
        }
      }
    };
    const scheduleProcess = (opts = {}) => {
      if (opts.full) forceFull = true;
      if (Array.isArray(opts.rows)) {
        opts.rows.forEach((r) => markDirtyRow(r));
      }
      if (scheduled) return;
      scheduled = true;
      if (typeof requestIdleCallback === 'function') {
        requestIdleCallback(async () => {
          scheduled = false;
          await processAll();
        }, { timeout: 500 });
      } else {
        setTimeout(async () => {
          scheduled = false;
          await processAll();
        }, 250);
      }
    };
    /** Mark the papers table header row (TITLE / CITED BY / YEAR) so dark mode can style it. */
    function markAuthorProfileTitleToolbar() {
      const tbody = document.getElementById("gsc_a_b");
      if (!tbody) return;
      const table = tbody.closest("table");
      if (!table) return;
      const hasTitleAndCited = (el) => {
        const t = (el.textContent || "").toUpperCase();
        return t.includes("TITLE") && t.includes("CITED BY");
      };
      let header = null;
      const container = table.parentElement;
      if (container) {
        for (const child of container.children) {
          if (child === table) break;
          if (hasTitleAndCited(child)) {
            header = child;
            break;
          }
        }
      }
      if (!header) header = table.querySelector("thead tr");
      if (!header) {
        for (const tr of table.querySelectorAll("tr")) {
          if (hasTitleAndCited(tr)) {
            header = tr;
            break;
          }
        }
      }
      if (!header) header = table.querySelector("tr:first-child");
      if (header && !header.classList.contains("su-title-toolbar")) {
        header.classList.add("su-title-toolbar");
        for (const cell of header.querySelectorAll("th, td, div")) cell.classList.add("su-title-toolbar-cell");
      }
    }
    const resultsRoot = () => {
      const mid = document.querySelector("#gs_res_ccl_mid");
      return mid || document.querySelector("#gsc_a_b");
    };
    const isSuNode = (node) => {
      if (!node || node.nodeType !== 1) return false;
      const el = node;
      if (el.id && el.id.startsWith("su-")) return true;
      if (el.classList && el.classList.length) {
        for (const cls of el.classList) {
          if (cls && cls.startsWith("su-")) return true;
        }
      }
      return false;
    };
    const isWithinSuSubtree = (node) => {
      let cur = node?.nodeType === Node.ELEMENT_NODE ? node : node?.parentElement;
      while (cur) {
        if (isSuNode(cur)) return true;
        cur = cur.parentElement;
      }
      return false;
    };
    const mo = new MutationObserver((mutations) => {
      if (document.hidden) return;
      const root = resultsRoot();
      if (!root) return;
      const inResults = mutations.some((m) =>
        root.contains(m.target) || (typeof m.target.contains === "function" && m.target.contains(root))
      );
      if (!inResults) return;
      let structural = false;
      const dirtyRows = new Set();
      const markRowFromNode = (node) => {
        if (!node || node.nodeType !== Node.ELEMENT_NODE) return;
        const el = node;
        if (isSuNode(el)) return;
        if (el.matches && el.matches(".gs_r, .gsc_a_tr")) {
          structural = true;
          dirtyRows.add(el);
          return;
        }
        const row = el.closest && el.closest(".gs_r, .gsc_a_tr");
        if (row) dirtyRows.add(row);
        const inner = el.querySelector && el.querySelector(".gs_r, .gsc_a_tr");
        if (inner) {
          structural = true;
          dirtyRows.add(inner);
        }
      };
      for (const m of mutations) {
        if (!(root.contains(m.target) || (typeof m.target.contains === "function" && m.target.contains(root)))) continue;
        if (isWithinSuSubtree(m.target)) continue;
        const nodes = [];
        if (m.addedNodes && m.addedNodes.length) nodes.push(...m.addedNodes);
        if (m.removedNodes && m.removedNodes.length) nodes.push(...m.removedNodes);
        const elementNodes = nodes.filter((n) => n.nodeType === Node.ELEMENT_NODE);
        if (elementNodes.length > 0 && elementNodes.every((n) => isWithinSuSubtree(n))) {
          continue;
        }
        for (const n of elementNodes) markRowFromNode(n);
        const targetRow = m.target?.closest?.(".gs_r, .gsc_a_tr");
        if (targetRow && !isWithinSuSubtree(m.target) && !isSuNode(targetRow)) dirtyRows.add(targetRow);
      }
      if (dirtyRows.size === 0 && !structural) return;
      scheduleProcess({ full: structural, rows: Array.from(dirtyRows) });
    });
    mo.observe(document.documentElement, { childList: true, subtree: true });
    document.addEventListener("visibilitychange", () => {
      if (!document.hidden) scheduleProcess();
    });
    // Store processAll function and state globally so filter badges can trigger it
    window.suProcessAll = () => {
      forceFull = true;
      return processAll();
    };
    window.suState = state;
    await processAll();
    scheduleNonCriticalBootstrap();
    ensureReadingQueueSidebar().catch((e) => {
      console.warn("[SU] reading queue bootstrap failed", e);
    });
    // The first render above can take seconds, and the service worker may finish seeding the quartile lists in that
    // window, before the listener below exists. Compare what this page used with what storage holds now.
    try {
      if (typeof chrome !== "undefined" && chrome.storage?.local?.get) {
        const listStamp = (m) => (m && (m.importedAt || m.version || m.rowCount)) || "";
        const afterListener = async () => {
          const cur = await chrome.storage.local.get(["qualityQuartilesMeta", "qualityJcrMeta"]);
          if (listStamp(cur.qualityQuartilesMeta) !== listStamp(state.quartilesMeta) || listStamp(cur.qualityJcrMeta) !== listStamp(state.jcrMeta)) {
            await refreshState(state);
            scheduleProcess({ full: true });
          }
        };
        window.__suRecheckLists = afterListener;
      }
    } catch (_) { /* storage not available */ }
    try {
      if (typeof chrome !== "undefined" && chrome.storage?.onChanged?.addListener) {
        const onChanged = chrome.storage.onChanged;
        if (onChanged) {
          onChanged.addListener(async (changes, area) => {
            try {
              if (area !== "local") return;
              if (changes.readingQueue) await ensureReadingQueueSidebar();
              if (changes.reviewProjects) loadScreenedState(state);
              const hiddenChanged = changes.hiddenPapers || changes.hiddenVenues || changes.hiddenAuthors;
              // The quartile and impact lists are written by the service worker (first install, update, Options import),
              // often after this page has already rendered. Without this, badges stay without Q1/Q2 until a reload.
              const listsChanged = changes.qualityQuartilesIndex || changes.qualityQuartilesMeta || changes.qualityJcrIndex || changes.qualityJcrMeta;
              if (!changes.savedPapers && !changes.settings && !changes.customVenueList && !hiddenChanged && !listsChanged) return;
              // A quartile correction only changes badges: its redraw must not spend another round of lookups.
              if (onlyQuartilesChanged(changes)) state.skipNextPrefetch = true;
              await refreshState(state);
              if (changes.settings && state.screened == null) loadScreenedState(state);
              syncDimToggle(state);
              if (changes.savedPapers || changes.settings) await ensureSemanticExpansionPanel(state);
              scheduleProcess({ full: true });
              const guideBtn = document.getElementById("su-reading-guide-toggle");
              if (guideBtn) guideBtn.style.display = state.settings.showReadingGuide ? "" : "none";
            } catch (e) {
              if (!String(e?.message || "").includes("Extension context invalidated")) throw e;
            }
          });
          setTimeout(() => { window.__suRecheckLists?.().catch(() => {}); }, 1500);
        }
      }
    } catch (e) {
      const msg = String(e?.message || e || "");
      if (!msg.includes("Extension context invalidated") && !msg.includes("onChanged")) {
        throw e;
      }
      // Extension was reloaded or context invalidated; chrome.storage is no longer valid
    }
    // ——— Vim-style keyboard navigation (j/k, Enter, s, c, /) ———
    let keyboardSelectedIndex = null;
    function getVisibleResults() {
      const { results, isAuthorProfile } = scanResults();
      return results.filter(
        (r) =>
          r.style.display !== "none" &&
          !r.classList.contains("su-version-grouped-hidden") &&
          !r.classList.contains("su-filtered-out") &&
          !r.classList.contains("su-hidden")
      );
    }
    function updateKeyboardHighlight() {
      document.querySelectorAll(".su-keyboard-selected").forEach((el) => el.classList.remove("su-keyboard-selected"));
      const visible = getVisibleResults();
      if (visible.length === 0) return;
      if (keyboardSelectedIndex == null || keyboardSelectedIndex < 0) keyboardSelectedIndex = 0;
      if (keyboardSelectedIndex >= visible.length) keyboardSelectedIndex = visible.length - 1;
      const row = visible[keyboardSelectedIndex];
      if (row) {
        row.classList.add("su-keyboard-selected");
        row.scrollIntoView({ block: "nearest", behavior: "smooth" });
      }
    }
    document.addEventListener("keydown", (e) => {
      if (e.target?.closest?.("input, textarea, select") || (e.target?.isContentEditable && e.target?.isContentEditable)) return;
      const visible = getVisibleResults();
      if (visible.length === 0) return;
      const key = e.key?.toLowerCase();
      // Command palette (single key)
      if (key === "p") {
        e.preventDefault();
        openCommandPalette(visible);
        return;
      }
      if (key === "j") {
        e.preventDefault();
        if (keyboardSelectedIndex == null) keyboardSelectedIndex = 0;
        else keyboardSelectedIndex = Math.min(keyboardSelectedIndex + 1, visible.length - 1);
        updateKeyboardHighlight();
        return;
      }
      if (key === "k") {
        e.preventDefault();
        if (keyboardSelectedIndex == null) keyboardSelectedIndex = visible.length - 1;
        else keyboardSelectedIndex = Math.max(0, keyboardSelectedIndex - 1);
        updateKeyboardHighlight();
        return;
      }
      if (key === "enter" && keyboardSelectedIndex != null && visible[keyboardSelectedIndex]) {
        const row = visible[keyboardSelectedIndex];
        const titleLink = row.querySelector(".gs_rt a, .gsc_a_at");
        const href = titleLink?.getAttribute?.("href");
        if (href) {
          e.preventDefault();
          window.open(href, "_blank", "noopener");
        }
        return;
      }
      if (key === "s" && keyboardSelectedIndex != null && visible[keyboardSelectedIndex]) {
        e.preventDefault();
        const row = visible[keyboardSelectedIndex];
        const isAuthorProfile = document.querySelector(".gsc_a_tr") !== null;
        try {
          const paper = isAuthorProfile ? getCachedAuthorPaper(row) : extractPaperFromResult(row);
          const best = getBestPdfUrl(row);
          const pdfData = best?.url ? { pdfUrl: best.url, pdfLabel: best.label } : {};
          // Refresh only after the save has finished. It used to run at once, so the page often
          // re-read storage before the paper was written, and a failed save was an unhandled rejection.
          upsertPaper({ ...paper, ...pdfData, sourcePageUrl: window.location.href, savedAt: paper.savedAt || new Date().toISOString() })
            .then(() => refreshState(state))
            .then(() => window.suProcessAll?.())
            .catch(() => {});
          updateKeyboardHighlight();
        } catch {}
        return;
      }
      if (key === "c" && keyboardSelectedIndex != null && visible[keyboardSelectedIndex]) {
        e.preventDefault();
        const row = visible[keyboardSelectedIndex];
        for (const a of row.querySelectorAll("a")) {
          if (/^Cite$/i.test(text(a).trim())) {
            a.click();
            break;
          }
        }
        return;
      }
      if (key === "/") {
        e.preventDefault();
        const searchEl = document.querySelector("#gs_hdr_ts_in, input[name='q']");
        if (searchEl) {
          searchEl.focus();
          searchEl.select?.();
        }
        return;
      }
    });
    // Command palette (single key)
    let commandPaletteEl = null;
    let commandBackdropEl = null;
    let commandItems = [];
    let commandIndex = 0;
    let paletteOpen = false;
    function closeCommandPalette() {
      paletteOpen = false;
      if (commandBackdropEl) commandBackdropEl.classList.remove("su-command-visible");
      if (commandPaletteEl) commandPaletteEl.classList.remove("su-command-visible");
    }
    function ensureCommandPalette() {
      if (commandPaletteEl && commandBackdropEl) return;
      commandBackdropEl = document.createElement("div");
      commandBackdropEl.className = "su-command-backdrop";
      commandBackdropEl.addEventListener("click", closeCommandPalette);
      commandPaletteEl = document.createElement("div");
      commandPaletteEl.className = "su-command-palette";
      document.body.appendChild(commandBackdropEl);
      document.body.appendChild(commandPaletteEl);
      document.addEventListener("keydown", (e) => {
        if (!paletteOpen) return;
        const k = e.key?.toLowerCase();
        if (k === "escape") {
          e.preventDefault();
          closeCommandPalette();
          return;
        }
        if (k === "arrowdown" || k === "j") {
          e.preventDefault();
          commandIndex = (commandIndex + 1) % commandItems.length;
          renderCommandPalette();
          return;
        }
        if (k === "arrowup" || k === "k") {
          e.preventDefault();
          commandIndex = (commandIndex - 1 + commandItems.length) % commandItems.length;
          renderCommandPalette();
          return;
        }
        if (k === "enter") {
          e.preventDefault();
          commandItems[commandIndex]?.action?.();
          closeCommandPalette();
          return;
        }
      });
    }
    function renderCommandPalette() {
      if (!commandPaletteEl) return;
      commandPaletteEl.innerHTML = `
        <div class="su-command-title">Command Palette</div>
        ${commandItems.map((item, idx) => `
          <div class="su-command-item ${idx === commandIndex ? "su-command-active" : ""}" data-index="${idx}">
            ${item.label}
          </div>
        `).join("")}
      `;
      commandPaletteEl.querySelectorAll(".su-command-item").forEach((el) => {
        el.addEventListener("click", () => {
          const idx = parseInt(el.getAttribute("data-index") || "0", 10);
          commandItems[idx]?.action?.();
          closeCommandPalette();
        });
      });
    }
    function openCommandPalette(visible) {
      ensureCommandPalette();
      const { isAuthorProfile } = scanResults();
      const row = (keyboardSelectedIndex != null && visible[keyboardSelectedIndex]) ? visible[keyboardSelectedIndex] : visible[0];
      commandItems = [
        {
          label: "Hide venue",
          action: async () => {
            if (!row) return;
            try {
              const paper = isAuthorProfile ? getCachedAuthorPaper(row) : extractPaperFromResult(row);
              const venue = normalizeVenueName(paper.venue || "");
              if (venue) await addHiddenVenue(venue);
              await refreshState(state);
              await window.suProcessAll?.();
            } catch {}
          }
        },
        {
          label: "Toggle filters",
          action: () => {
            const bar = document.getElementById("su-within-results-filter");
            const toggle = bar?.querySelector(".su-filter-toggle");
            toggle?.click();
          }
        },
        {
          label: "Export Markdown",
          action: async () => {
            if (!row) return;
            try {
              const markdown = buildMarkdownFromRow(row, isAuthorProfile);
              await navigator.clipboard.writeText(markdown);
            } catch {}
          }
        },
        {
          label: "Clear queue",
          action: async () => {
            try {
              await clearReadingQueue();
              await ensureReadingQueueSidebar();
            } catch {}
          }
        }
      ];
      commandIndex = 0;
      renderCommandPalette();
      paletteOpen = true;
      commandBackdropEl.classList.add("su-command-visible");
      commandPaletteEl.classList.add("su-command-visible");
    }
    // ——— Funding tag tooltip (hover on search result; snippet-only) ———
    let fundingTooltipEl = document.getElementById("su-funding-tooltip");
    if (!fundingTooltipEl) {
      fundingTooltipEl = document.createElement("div");
      fundingTooltipEl.id = "su-funding-tooltip";
      fundingTooltipEl.className = "su-funding-tooltip";
      fundingTooltipEl.setAttribute("aria-hidden", "true");
      document.body.appendChild(fundingTooltipEl);
    }
    document.addEventListener("mouseover", (e) => {
      const row = e.target?.closest?.(".gs_r");
      if (!row) return;
      const st = window.suState?.settings;
      if (!st?.showFundingTag) return;
      const snippetEl = row.querySelector(".gs_rs");
      if (!snippetEl) return; // author profile or no snippet
      const snippetText = text(snippetEl);
      const funding = detectFunding(snippetText);
      if (!funding) {
        fundingTooltipEl.classList.remove("su-funding-tooltip-visible");
        return;
      }
      const typeClass =
        funding.type === "government"
          ? "su-funding-gov"
          : funding.type === "industry"
            ? "su-funding-industry"
            : "su-funding-unknown";
      fundingTooltipEl.className = `su-funding-tooltip ${typeClass}`;
      fundingTooltipEl.innerHTML = `<span class="su-funding-label">${escapeHtml(funding.label)}</span><span class="su-funding-excerpt">${escapeHtml(funding.excerpt)}</span>`;
      const rect = row.getBoundingClientRect();
      fundingTooltipEl.style.left = `${rect.left}px`;
      fundingTooltipEl.style.top = `${rect.bottom + 4}px`;
      fundingTooltipEl.classList.add("su-funding-tooltip-visible");
      requestAnimationFrame(() => clampFixedToViewport(fundingTooltipEl, 8));
    });
    document.addEventListener("mouseout", (e) => {
      const row = e.target?.closest?.(".gs_r");
      const related = e.relatedTarget;
      if (!row) return;
      if (related && (row.contains(related) || fundingTooltipEl.contains(related))) return;
      fundingTooltipEl.classList.remove("su-funding-tooltip-visible");
    });
    // ——— Hover-summary: fetch landing page and show abstract/description in tooltip ———
    const snippetCache = new Map();
    const SNIPPET_HOVER_DELAY_MS = 400;
    const SNIPPET_MAX_LEN = 520;
    let snippetHoverTimer = null;
    let snippetHoverRow = null;
    let snippetTooltipEl = document.getElementById("su-snippet-tooltip");
    if (!snippetTooltipEl) {
      snippetTooltipEl = document.createElement("div");
      snippetTooltipEl.id = "su-snippet-tooltip";
      snippetTooltipEl.className = "su-snippet-tooltip";
      snippetTooltipEl.setAttribute("aria-hidden", "true");
      document.body.appendChild(snippetTooltipEl);
    }
    document.addEventListener("mouseover", (e) => {
      const row = e.target?.closest?.(".gs_r");
      if (!row) return;
      if (!window.suState?.settings?.showHoverSummary) return;
      // Already waiting on, or showing, this row: skip the URL parsing the pointer would repeat on
      // every element it crosses inside the row.
      if (snippetHoverRow === row) return;
      const titleLink = row.querySelector(".gs_rt a");
      let url = titleLink?.href || "";
      if (!url) return;
      try {
        const u = new URL(url);
        if (isScholarHostname(u.hostname)) {
          const realUrl = u.searchParams.get("url") || u.searchParams.get("q") || "";
          if (!realUrl) return;
          try {
            url = decodeURIComponent(realUrl);
          } catch {
            url = realUrl;
          }
        }
      } catch {
        return;
      }
      if (snippetHoverTimer) clearTimeout(snippetHoverTimer);
      snippetHoverRow = row;
      snippetHoverTimer = setTimeout(async () => {
        snippetHoverTimer = null;
        const cached = snippetCache.get(url);
        // `cached ?? null` turned a cache miss (undefined) into null, so the fetch below never ran
        // and the hover summary never appeared. null stays "tried, nothing found".
        let summary = cached;
        if (summary === undefined) {
          try {
            const res = await chrome.runtime.sendMessage({ action: "fetchSnippet", url });
            if (res?.ok && res.html) summary = parseAbstractFromHtml(res.html);
            else summary = null;
          } catch {
            summary = null;
          }
          snippetCache.set(url, summary);
        }
        if (!summary || snippetHoverRow !== row) return;
        const text = summary.length > SNIPPET_MAX_LEN ? summary.slice(0, SNIPPET_MAX_LEN).trim() + "…" : summary;
        snippetTooltipEl.textContent = text;
        const rect = row.getBoundingClientRect();
        snippetTooltipEl.style.left = `${rect.left}px`;
        snippetTooltipEl.style.top = `${rect.bottom + 4}px`;
        snippetTooltipEl.classList.add("su-snippet-tooltip-visible");
        requestAnimationFrame(() => clampFixedToViewport(snippetTooltipEl, 8));
      }, SNIPPET_HOVER_DELAY_MS);
    });
    document.addEventListener("mouseout", (e) => {
      const row = e.target?.closest?.(".gs_r");
      const related = e.relatedTarget;
      if (row && related && (row.contains(related) || snippetTooltipEl.contains(related))) return;
      if (snippetHoverTimer) {
        clearTimeout(snippetHoverTimer);
        snippetHoverTimer = null;
      }
      snippetHoverRow = null;
      snippetTooltipEl.classList.remove("su-snippet-tooltip-visible");
    });
    // ——— Reading guide (visor): horizontal band that follows the mouse ———
    let visorActive = false;
    let visorRaf = null;
    let visorEl = document.getElementById("su-reading-visor");
    if (!visorEl) {
      visorEl = document.createElement("div");
      visorEl.id = "su-reading-visor";
      visorEl.className = "su-reading-visor";
      visorEl.setAttribute("aria-hidden", "true");
      document.body.appendChild(visorEl);
    }
    // Floating toolbar: theme toggle above reading guide
    function themeLabel(t) {
      return themeButtonLabel(t);
    }
    let toolbarEl = document.getElementById("su-theme-guide-toolbar");
    if (!toolbarEl) {
      toolbarEl = document.createElement("div");
      toolbarEl.id = "su-theme-guide-toolbar";
      toolbarEl.className = "su-theme-guide-toolbar";
      document.body.appendChild(toolbarEl);
    }
    let themeToggleEl = document.getElementById("su-theme-toggle");
    if (!themeToggleEl) {
      themeToggleEl = document.createElement("button");
      themeToggleEl.id = "su-theme-toggle";
      themeToggleEl.className = "su-theme-toggle";
      themeToggleEl.type = "button";
      themeToggleEl.title = themeButtonTitle(state.settings.theme);
      themeToggleEl.addEventListener("click", async () => {
        const next = { auto: "light", light: "dark", dark: "auto" }[state.settings.theme] || "auto";
        // Update the page before the write resolves, so a quick second click steps on from this choice
        // instead of from the old one.
        state.settings.theme = next;
        applyTheme(next);
        themeToggleEl.textContent = themeLabel(next);
        themeToggleEl.title = themeButtonTitle(next);
        await setSettings({ theme: next });
      });
      toolbarEl.appendChild(themeToggleEl);
    }
    themeToggleEl.textContent = themeLabel(state.settings.theme);
    themeToggleEl.title = themeButtonTitle(state.settings.theme);
    if (!document.getElementById("su-dim-toggle") && !document.querySelector("#gsc_prf_in, #gsc_prf")) {
      const dimEl = document.createElement("button");
      dimEl.id = "su-dim-toggle";
      dimEl.className = "su-theme-toggle su-dim-toggle";
      dimEl.type = "button";
      dimEl.addEventListener("click", async () => {
        const next = !state.settings.dimOpenedResults;
        state.settings.dimOpenedResults = next;
        syncDimToggle(state);
        refreshSeenMarkers(state);
        await setSettings({ dimOpenedResults: next });
      });
      toolbarEl.appendChild(dimEl);
    }
    syncDimToggle(state);
    let settingsToggleEl = document.getElementById("su-settings-toggle");
    if (!settingsToggleEl) {
      settingsToggleEl = document.createElement("button");
      settingsToggleEl.id = "su-settings-toggle";
      settingsToggleEl.className = "su-settings-toggle";
      settingsToggleEl.type = "button";
      settingsToggleEl.title = "Scholar Utility Belt settings";
      settingsToggleEl.setAttribute("aria-label", "Scholar Utility Belt settings");
      settingsToggleEl.textContent = "⚙";
      settingsToggleEl.addEventListener("click", () => {
        chrome.runtime.sendMessage({ action: "openOptionsPage" });
      });
      toolbarEl.appendChild(settingsToggleEl);
    }
    // Reading guide button removed per request; ensure any existing instance is removed.
    let guideToggleEl = document.getElementById("su-reading-guide-toggle");
    if (guideToggleEl) {
      guideToggleEl.parentNode?.removeChild(guideToggleEl);
      guideToggleEl = null;
    }
    function setVisorActive(active) {
      visorActive = active;
      if (visorActive) {
        visorEl.classList.add("su-reading-visor-active");
        if (guideToggleEl) guideToggleEl.classList.add("su-reading-guide-on");
      } else {
        visorEl.classList.remove("su-reading-visor-active");
        if (guideToggleEl) guideToggleEl.classList.remove("su-reading-guide-on");
      }
    }
    function updateVisorY(clientY) {
      if (!visorEl || !visorActive) return;
      visorEl.style.setProperty("--visor-y", `${clientY}px`);
    }
    const onVisorMouseMove = (e) => {
      if (!visorActive) return;
      if (visorRaf) cancelAnimationFrame(visorRaf);
      visorRaf = requestAnimationFrame(() => {
        updateVisorY(e.clientY);
        visorRaf = null;
      });
    };
    const onVisorKeyDown = (e) => {
      if (e.key === "Escape" && visorActive) {
        setVisorActive(false);
        document.removeEventListener("mousemove", onVisorMouseMove);
        document.removeEventListener("keydown", onVisorKeyDown);
      }
    };
    if (guideToggleEl) {
      guideToggleEl.addEventListener("click", () => {
        if (!state.settings.showReadingGuide) return;
        visorActive = !visorActive;
        setVisorActive(visorActive);
        if (visorActive) {
          document.addEventListener("mousemove", onVisorMouseMove);
          document.addEventListener("keydown", onVisorKeyDown);
          updateVisorY(typeof window.lastMouseY === "number" ? window.lastMouseY : window.innerHeight / 2);
        } else {
          document.removeEventListener("mousemove", onVisorMouseMove);
          document.removeEventListener("keydown", onVisorKeyDown);
        }
      });
    }
    document.addEventListener("mousemove", (e) => { window.lastMouseY = e.clientY; }, { passive: true });
    if (guideToggleEl) {
      guideToggleEl.style.display = state.settings.showReadingGuide ? "" : "none";
    } else if (visorActive) {
      setVisorActive(false);
      document.removeEventListener("mousemove", onVisorMouseMove);
      document.removeEventListener("keydown", onVisorKeyDown);
    }
  }
  // Watch lists (Pro). On a Scholar page visit, and only if the user saved at least one watch item, ask
  // OpenAlex for recent works, at most once per item per 24 hours. Goes through the service worker like the
  // other OpenAlex calls. Never fetches Scholar. The gate and the 24-hour rule live in watchlist-runner.js.
  let watchCheckScheduled = false;
  async function watchFetchJson(url) {
    try {
      const res = await chrome.runtime.sendMessage({ action: "fetchExternal", url, responseType: "json", timeoutMs: 10000 });
      if (res?.ok) return { ok: true, status: 200, body: res.body };
      const m = /HTTP (\d{3})/.exec(String(res?.error || ""));
      return { ok: false, status: m ? Number(m[1]) : 0 };
    } catch (_) {
      return { ok: false, status: 0 };
    }
  }
  function scheduleWatchListCheck() {
    if (watchCheckScheduled) return;
    watchCheckScheduled = true;
    setTimeout(async () => {
      try {
        const { watchLists } = await chrome.storage.local.get({ watchLists: null });
        if (!watchLists || !Array.isArray(watchLists.items) || !watchLists.items.length) return;
        const runner = await importModuleWithRetry("dist/common/watchlist-runner.js");
        await runner.maybeRunWatchCheck({ fetchJson: watchFetchJson });
      } catch (_) {}
    }, 8000);
  }
  let bootAttempts = 0;
  let bootInFlight = false;
  function scheduleBoot(reason) {
    if (bootInFlight) return;
    bootInFlight = true;
    const attempt = ++bootAttempts;
    Promise.resolve()
      .then(() => ensureModulesLoaded())
      .then(() => run())
      .then(() => { refreshScholarCooldownNotice(); })
      .then(() => scheduleWatchListCheck())
      .catch((e) => {
        console.warn(`[SU] bootstrap attempt ${attempt} failed (${reason})`, e);
        if (attempt >= 2) return;
        const retry = () => {
          bootInFlight = false;
          scheduleBoot("retry");
        };
        setTimeout(retry, 400);
      })
      .finally(() => {
        if (bootAttempts === attempt) bootInFlight = false;
      });
  }
  scheduleBoot("initial");
})();
