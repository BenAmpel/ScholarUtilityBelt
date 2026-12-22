// Scholar Utility Belt Pro plans page. Every "Unlock Pro" in the extension opens this page (the service worker's
// openUpsellModal). It shows the plans and prices from src/common/pro-plans.js without any network request, and
// only "Continue to checkout", the trial button, "Manage" and "Restore" reach ExtensionPay, through the service
// worker. Text is set with textContent only.
import { getSettings } from "../common/storage.js";
import { applyPageTheme, normalizeThemeChoice, watchPageTheme } from "../common/theme.js";
import { getEntitlementStatus } from "../common/entitlement.js";
import { PRO_FEATURE_LABELS } from "../common/pro-prompt.js";
import { DEFAULT_PLAN, PRO_GROUPS, PRO_PLANS, checkoutLabel, isPlanId } from "../common/pro-plans.js";

const el = (id) => document.getElementById(id);
let selected = DEFAULT_PLAN;

function sendBg(message) {
  return new Promise((resolve) => {
    try {
      chrome.runtime.sendMessage(message, (response) => {
        void chrome.runtime.lastError;
        resolve(response || {});
      });
    } catch {
      resolve({});
    }
  });
}

function renderPlans() {
  const list = el("plans");
  list.textContent = "";
  for (const plan of PRO_PLANS) {
    const label = document.createElement("label");
    label.className = "pro-plan";
    const input = document.createElement("input");
    input.type = "radio";
    input.name = "plan";
    input.value = plan.id;
    input.checked = plan.id === selected;
    input.addEventListener("change", () => {
      if (!input.checked) return;
      selected = plan.id;
      el("checkout").textContent = checkoutLabel(selected);
    });
    const name = document.createElement("span");
    name.className = "pro-plan-name";
    name.textContent = plan.label;
    const price = document.createElement("span");
    price.className = "pro-plan-price";
    const amount = document.createElement("strong");
    amount.textContent = plan.price;
    price.append(amount, ` ${plan.per}`);
    const note = document.createElement("span");
    note.className = "pro-plan-note";
    note.textContent = plan.note;
    label.append(input, name, price, note);
    list.appendChild(label);
  }
  el("checkout").textContent = checkoutLabel(selected);
}

function renderGroups() {
  const dl = el("groups");
  dl.textContent = "";
  for (const g of PRO_GROUPS) {
    const dt = document.createElement("dt");
    dt.textContent = g.title;
    const dd = document.createElement("dd");
    dd.textContent = g.items;
    dl.append(dt, dd);
  }
}

function showStatus(text) {
  el("status").textContent = text;
  el("status").hidden = !text;
}

/** Fill the page for the user's current plan. Called on load and when the tab gets focus back. */
async function renderEntitlement() {
  const ent = await getEntitlementStatus({ needPurchased: true });
  const owned = ent.purchased && ent.tier !== "trial" && ent.tier !== "grandfathered";
  el("buy").hidden = owned;
  el("manage").hidden = !owned;
  el("manageBtn").hidden = !(ent.tier === "monthly" || ent.tier === "yearly");
  if (owned) {
    el("manageText").textContent = {
      lifetime: "You have Pro for life. Every Pro feature is unlocked in this browser.",
      monthly: "You have Pro on the monthly plan. Every Pro feature is unlocked.",
      yearly: "You have Pro on the yearly plan. Every Pro feature is unlocked.",
      "app-pass": "Pro is unlocked through your App Pass. You can manage it in Options.",
    }[ent.tier] || "You have Pro. Every Pro feature is unlocked.";
    showStatus("");
    return;
  }
  if (ent.tier === "trial") {
    el("trial").hidden = true;
    showStatus(`Your free trial is on. It ends ${new Date(ent.trialEndsAt).toLocaleDateString()}. Buy a plan any time to keep Pro after that.`);
  } else if (ent.tier === "grandfathered" && !ent.purchased) {
    showStatus("You installed before Pro launched, so the original Pro features (author compare, idea lineage, extended bibliometrics, the research summary, the review workspace, the citation graph and the Publish-or-Perish report) stay free for you. A plan or the trial unlocks the Pro features added since.");
  } else {
    showStatus("");
  }
}

function setBusy(btn, busy) {
  btn.disabled = busy;
  btn.setAttribute("aria-busy", busy ? "true" : "false");
}

function wire() {
  const note = el("actionNote");
  el("checkout").addEventListener("click", async () => {
    if (!isPlanId(selected)) return;
    setBusy(el("checkout"), true);
    note.textContent = "Opening checkout in a new tab…";
    const res = await sendBg({ action: "openCheckout", plan: selected });
    setBusy(el("checkout"), false);
    note.textContent = res.ok
      ? "Checkout is open in a new tab. When you finish, come back here and Pro will be on."
      : "Couldn't open checkout. Check your connection and try again.";
  });
  el("trial").addEventListener("click", async () => {
    setBusy(el("trial"), true);
    const res = await sendBg({ action: "startTrial" });
    setBusy(el("trial"), false);
    if (res.ok) note.textContent = "The trial page is open. Enter your email there, then follow the link it sends you.";
    else if (res.reason === "already_used") { el("trial").hidden = true; note.textContent = "You have already used your free trial."; }
    else if (res.reason === "already_paid") renderEntitlement();
    else note.textContent = "Couldn't open the trial page. Check your connection and try again.";
  });
  el("manageBtn").addEventListener("click", () => sendBg({ action: "openManageSubscription" }));
  el("restore").addEventListener("click", () => sendBg({ action: "openLoginPage" }));
  window.addEventListener("focus", () => { renderEntitlement(); });
}

function showFeature() {
  const id = new URLSearchParams(location.search).get("feature") || "";
  const label = Object.prototype.hasOwnProperty.call(PRO_FEATURE_LABELS, id) ? PRO_FEATURE_LABELS[id] : "";
  if (!label) return;
  const p = el("feature");
  p.textContent = `${label} is part of Pro.`;
  p.hidden = false;
}

async function init() {
  getSettings()
    .then((s) => {
      let theme = normalizeThemeChoice(s.theme);
      watchPageTheme(document, () => theme);
      chrome.storage.onChanged.addListener((changes, area) => {
        if (area === "local" && changes.settings?.newValue) {
          theme = normalizeThemeChoice(changes.settings.newValue.theme);
          applyPageTheme(document, theme);
        }
      });
    })
    .catch(() => {});
  showFeature();
  renderPlans();
  renderGroups();
  wire();
  await renderEntitlement();
}

init();
