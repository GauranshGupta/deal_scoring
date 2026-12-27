const API_BASE = "http://127.0.0.1:8000";
const $ = (id) => document.getElementById(id);
let profile = null;
let deals = [];
let saved = new Set(JSON.parse(localStorage.getItem("dealpulse-saved") || "[]"));
let activeView = "deals";

const foodEmoji = (cuisine, item) => {
  const text = (cuisine + " " + item).toLowerCase();
  if (text.includes("biryani")) return "🍛";
  if (text.includes("dosa")) return "🥞";
  if (text.includes("burger")) return "🍔";
  if (text.includes("taco")) return "🌮";
  if (text.includes("rice")) return "🍚";
  if (text.includes("pizza")) return "🍕";
  if (text.includes("italian")) return "🍝";
  if (text.includes("chinese")) return "🥡";
  if (text.includes("mexican")) return "🌯";
  return "🍽️";
};

function showNotice(message, error = false) {
  const node = $("notice");
  node.textContent = message;
  node.classList.remove("hidden");
  node.style.background = error ? "#fff0ed" : "#edf5ed";
  node.style.borderColor = error ? "#f0c8bf" : "#d9e9d9";
  node.style.color = error ? "#a04432" : "#326444";
}
function clearNotice() { $("notice").classList.add("hidden"); }

async function api(path, options = {}) {
  const response = await fetch(API_BASE + path, {
    ...options,
    headers: { "Content-Type": "application/json", ...(options.headers || {}) }
  });
  const data = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(data.detail || "Request failed (" + response.status + ")");
  return data;
}
function currentCustomer() { return $("customer-id").value.trim(); }
function persistSaved() {
  localStorage.setItem("dealpulse-saved", JSON.stringify([...saved]));
  $("saved-count").textContent = saved.size;
}
function formatMoney(value) {
  return new Intl.NumberFormat("en-IN", { style: "currency", currency: "INR", maximumFractionDigits: 0 }).format(Number(value || 0));
}
function filteredDeals() {
  let rows = [...deals];
  const platform = $("platform-filter").value;
  if (platform !== "all") rows = rows.filter(x => x.offer.platform_id === platform);
  if (activeView === "saved") rows = rows.filter(x => saved.has(x.offer_id));
  const sort = $("sort-select").value;
  if (sort === "price") rows.sort((a,b) => Number(a.offer.item_price) - Number(b.offer.item_price));
  else if (sort === "eta") rows.sort((a,b) => (a.offer.estimated_delivery_minutes ?? 999) - (b.offer.estimated_delivery_minutes ?? 999));
  else rows.sort((a,b) => (b.personalization_score ?? -1) - (a.personalization_score ?? -1));
  return rows;
}
function renderDeals() {
  const rows = filteredDeals();
  $("deal-grid").innerHTML = rows.map(deal => {
    const offer = deal.offer;
    const restaurant = offer.restaurant || {};
    const name = restaurant.display_name || (offer.restaurant_id || "Restaurant");
    const score = deal.personalization_score == null ? "—" : Math.round(deal.personalization_score) + "%";
    const eta = offer.estimated_delivery_minutes == null ? "ETA unavailable" : offer.estimated_delivery_minutes + " min";
    return `<article class="deal-card">
      <div class="food-art"><span class="match-pill">${score} match</span><button class="save-button ${saved.has(deal.offer_id) ? "saved" : ""}" data-save="${deal.offer_id}" aria-label="Save deal">${saved.has(deal.offer_id) ? "♥" : "♡"}</button><span class="food-emoji">${foodEmoji(offer.cuisine, offer.item_name)}</span></div>
      <div class="card-body">
        <div class="restaurant-line"><span>${name}</span><span>${restaurant.rating ? "★ " + restaurant.rating.toFixed(1) : ""}</span></div>
        <h3>${offer.item_name}</h3><div class="deal-meta">${offer.cuisine} · ${eta}</div>
        <div class="price-row"><span class="price">${formatMoney(offer.item_price)}</span><span class="platform-tag">${offer.platform_id.replace("platform_", "Platform ")}</span></div>
        <div class="card-bottom"><span>Offer ${deal.offer_id}</span><strong>${deal.status === "scored" ? "Personalized pick" : deal.status}</strong></div>
      </div></article>`;
  }).join("");
  $("deal-grid").classList.toggle("hidden", rows.length === 0);
  $("empty-state").classList.toggle("hidden", rows.length !== 0);
  $("stat-matches").textContent = deals.length;
  $("stat-budget").textContent = profile ? formatMoney(profile.max_budget) : "—";
  const top = [...deals].sort((a,b) => (b.personalization_score ?? -1) - (a.personalization_score ?? -1))[0];
  $("stat-score").textContent = top?.personalization_score == null ? "—" : top.personalization_score.toFixed(1);
  $("stat-top-name").textContent = top ? top.offer.item_name : "No scored deals yet";
  $("saved-count").textContent = saved.size;
}
async function loadDashboard() {
  const customer = currentCustomer();
  if (!customer) return showNotice("Enter a customer ID to load your dashboard.", true);
  clearNotice();
  $("deal-grid").classList.remove("hidden");
  $("deal-grid").innerHTML = '<div class="loading-card">Finding your best deals…</div>';
  try {
    const [p, d] = await Promise.all([
      api("/api/v1/customers/" + encodeURIComponent(customer) + "/profile"),
      api("/api/v1/customers/" + encodeURIComponent(customer) + "/deals")
    ]);
    profile = p;
    deals = d.items || [];
    $("profile-customer").textContent = customer;
    $("profile-version").textContent = profile.profile_version;
    $("stat-matches").textContent = d.total ?? deals.length;
    $("stat-budget").textContent = formatMoney(profile.max_budget);
    $("breadcrumb-current").textContent = activeView === "saved" ? "Saved deals" : "For you";
    renderDeals();
  } catch (error) {
    $("deal-grid").classList.add("hidden");
    $("empty-state").classList.remove("hidden");
    $("empty-state").querySelector("h3").textContent = "Couldn't load your deals";
    $("empty-state").querySelector("p").textContent = error.message + ". Check that the API is running on port 8000.";
  }
}
function openProfile() {
  if (!profile) return;
  $("preferred-budget").value = Number(profile.preferred_budget);
  $("max-budget").value = Number(profile.max_budget);
  $("preferred-eta").value = profile.preferred_eta_minutes ?? "";
  $("max-eta").value = profile.max_eta_minutes ?? "";
  $("minimum-rating").value = profile.minimum_rating ?? "";
  const platforms = Object.entries(profile.preferred_platforms || {}).sort((a,b) => b[1]-a[1]);
  $("preferred-platform").value = platforms[0]?.[0] || "";
  document.querySelectorAll("#cuisine-options input").forEach(input => {
    input.checked = Boolean(profile.preferred_cuisines?.[input.value]);
  });
  $("profile-save-status").textContent = "";
  $("profile-modal").classList.remove("hidden");
}
function closeProfile() { $("profile-modal").classList.add("hidden"); }
async function saveProfile(event) {
  event.preventDefault();
  const preferredBudget = Number($("preferred-budget").value);
  const maxBudget = Number($("max-budget").value);
  if (maxBudget < preferredBudget) return $("profile-save-status").textContent = "Maximum budget must be at least the preferred budget.";
  const cuisineMap = {};
  document.querySelectorAll("#cuisine-options input:checked").forEach(input => cuisineMap[input.value] = 1);
  const platform = $("preferred-platform").value;
  const body = {
    preferred_budget: preferredBudget,
    max_budget: maxBudget,
    preferred_cuisines: cuisineMap,
    preferred_platforms: platform ? { [platform]: 1 } : {},
    blocked_restaurants: profile.blocked_restaurants || [],
    blocked_platforms: profile.blocked_platforms || [],
    minimum_rating: $("minimum-rating").value === "" ? null : Number($("minimum-rating").value),
    preferred_eta_minutes: $("preferred-eta").value === "" ? null : Number($("preferred-eta").value),
    max_eta_minutes: $("max-eta").value === "" ? null : Number($("max-eta").value),
    dietary_constraints: profile.dietary_constraints || []
  };
  $("save-profile").disabled = true;
  $("profile-save-status").textContent = "Publishing preference update…";
  try {
    const result = await api("/api/v1/customers/" + encodeURIComponent(currentCustomer()) + "/profile", {
      method: "PUT", body: JSON.stringify(body)
    });
    $("profile-save-status").textContent = "Accepted · profile v" + result.profile_version;
    showNotice("Preferences accepted. Your recommendations will refresh as the event pipeline processes the update.");
    closeProfile();
    await loadDashboard();
  } catch (error) {
    $("profile-save-status").textContent = error.message;
  } finally {
    $("save-profile").disabled = false;
  }
}

document.addEventListener("click", event => {
  const save = event.target.closest("[data-save]");
  if (save) {
    const id = save.dataset.save;
    saved.has(id) ? saved.delete(id) : saved.add(id);
    persistSaved(); renderDeals();
  }
});
$("reload-button").addEventListener("click", loadDashboard);
$("customer-id").addEventListener("keydown", e => { if (e.key === "Enter") loadDashboard(); });
$("platform-filter").addEventListener("change", renderDeals);
$("sort-select").addEventListener("change", renderDeals);
$("reset-filters").addEventListener("click", () => { $("platform-filter").value = "all"; activeView = "deals"; renderDeals(); });
$("profile-modal").addEventListener("click", e => { if (e.target === $("profile-modal")) closeProfile(); });
$("close-modal").addEventListener("click", closeProfile);
$("cancel-profile").addEventListener("click", closeProfile);
$("profile-form").addEventListener("submit", saveProfile);
$("edit-profile-top").addEventListener("click", openProfile);
$("preferences-nav").addEventListener("click", openProfile);
$("saved-nav").addEventListener("click", () => { activeView = "saved"; $("section-title").textContent = "Saved for later"; $("section-subtitle").textContent = "Your bookmarked picks."; renderDeals(); });
document.querySelector('[data-view="deals"]').addEventListener("click", () => { activeView = "deals"; $("section-title").textContent = "Picked for you"; $("section-subtitle").textContent = "Ranked against your preferences, not everyone else's."; renderDeals(); });
persistSaved();
loadDashboard();
