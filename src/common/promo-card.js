// Dismissible "From the same developer" cards on the extension's own pages (settings, library and popup), never on
// Google Scholar pages. Each is a plain link: the extension makes no request and records nothing about it. The only
// thing stored is that a card was dismissed, in chrome.storage.local, so it does not come back.
// ModernTex and Vitae are Mac apps, so the cards show only on macOS. See docs/store-listing-cross-sell.md.

export const PROMO_URL = "https://purplelink.llc/moderntex/?utm_source=sub&utm_medium=extension&utm_campaign=promo-card";
export const DISMISS_KEY = "promoModernTexDismissed";

/** True on macOS. Prefers userAgentData, falls back to the platform string. */
export function isMacPlatform(nav) {
  if (!nav) return false;
  const uad = nav.userAgentData && nav.userAgentData.platform;
  if (typeof uad === "string" && uad) return /mac/i.test(uad);
  return /^mac/i.test(String(nav.platform || ""));
}

export function shouldShowPromo({ isMac, dismissed }) {
  return Boolean(isMac) && !dismissed;
}

/**
 * Shows one promo element when it should be shown and wires its dismiss button. Any failure leaves it hidden,
 * so a storage problem never shows a promo that cannot be dismissed.
 */
async function initPromo({ ids, url, key, doc, storage, nav }) {
  const box = doc.getElementById(ids.box);
  const button = doc.getElementById(ids.dismiss);
  const link = doc.getElementById(ids.link);
  if (!box || !button) return false;
  let dismissed;
  try {
    const stored = await storage.get(key);
    dismissed = Boolean(stored && stored[key]);
  } catch (_) {
    return false;
  }
  if (link) link.href = url;
  if (!shouldShowPromo({ isMac: isMacPlatform(nav), dismissed })) return false;
  button.addEventListener("click", async () => {
    box.hidden = true;
    try { await storage.set({ [key]: true }); } catch (_) { /* hidden for this visit either way */ }
  });
  box.hidden = false;
  return true;
}

/** The ModernTex card on the settings and library pages. */
export function initPromoCard({ doc = document, storage = chrome.storage.local, nav = navigator } = {}) {
  return initPromo({ ids: { box: "promoCard", dismiss: "promoDismiss", link: "promoLink" }, url: PROMO_URL, key: DISMISS_KEY, doc, storage, nav });
}

// One plain, dismissible link line inside the LaTeX citation pack dialog on the library page. Same rules as the
// card above: macOS only, no request, nothing recorded except that it was dismissed. Its own dismissal key, so
// dismissing the card does not hide it and the other way round. utm_campaign=latex-pack is a separate row in the
// site's `sub` channel funnel.
export const LATEX_LINK_URL = "https://purplelink.llc/moderntex/?utm_source=sub&utm_medium=extension&utm_campaign=latex-pack";
export const LATEX_LINK_DISMISS_KEY = "promoLatexLinkDismissed";

export function initLatexLink({ doc = document, storage = chrome.storage.local, nav = navigator } = {}) {
  return initPromo({ ids: { box: "latexPromo", dismiss: "latexPromoDismiss", link: "latexPromoLink" }, url: LATEX_LINK_URL, key: LATEX_LINK_DISMISS_KEY, doc, storage, nav });
}

// The Vitae card in the popup, below Quick Settings. Same rules, its own dismissal key. `blocked`: a trial reminder or the
// rating card is showing, and the popup makes one request at a time.
export const VITAE_URL = "https://purplelink.llc/vitae/?utm_source=sub&utm_medium=extension&utm_campaign=popup-vitae&utm_content=sub-popup-vitae-card";
export const VITAE_DISMISS_KEY = "promoVitaeDismissed";

export async function initVitaeCard({ doc = document, storage = chrome.storage.local, nav = navigator, blocked = false } = {}) {
  if (blocked) return false;
  return initPromo({ ids: { box: "vitaeCard", dismiss: "vitaeDismiss", link: "vitaeLink" }, url: VITAE_URL, key: VITAE_DISMISS_KEY, doc, storage, nav });
}
