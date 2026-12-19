"use strict";
const $ = (id) => document.getElementById(id);
const pendingKey = "shopstream.pending.v1";
let user = $("user").value;
let session = crypto.randomUUID();
let catalog = [];
let cart = [];
let sending = false;
let pending = [];
try {
  pending = JSON.parse(localStorage.getItem(pendingKey) || "[]");
  if (!Array.isArray(pending)) throw new Error("Stored event queue is not an array");
} catch (error) {
  $("status").textContent = `Cannot restore event queue: ${error.message}. Clear site storage to recover.`;
  throw error;
}
function saveQueue() {
  try { localStorage.setItem(pendingKey, JSON.stringify(pending)); }
  catch (error) { $("status").textContent = `Queue persistence failed: ${error.message}`; throw error; }
}
function track(event_type, properties = {}) {
  pending.push({schema_version: 1, event_id: crypto.randomUUID(), event_type,
    event_time: new Date().toISOString(), user_id: user, session_id: session, properties});
  saveQueue();
  void flush();
}
async function flush() {
  if (sending || !pending.length) return;
  sending = true;
  try {
    while (pending.length) {
      const response = await fetch("/events", {method: "POST",
        headers: {"Content-Type": "application/json"}, body: JSON.stringify(pending[0])});
      if (!response.ok) throw new Error(`${response.status}: ${await response.text()}`);
      pending.shift(); saveQueue();
    }
    $("status").textContent = "Events acknowledged by Kafka. Streaming writes happen asynchronously.";
  } catch (error) {
    $("status").textContent = `${pending.length} events queued. ${error.message}. Retrying in 5 seconds.`;
  } finally { sending = false; }
}
function card(product) {
  const el = document.createElement("article"); el.className = "card";
  const tile = document.createElement("div"); tile.className = "tile"; tile.textContent = product.id.slice(1);
  const cat = document.createElement("span"); cat.className = "category"; cat.textContent = product.category;
  const title = document.createElement("h3"); title.textContent = product.name;
  const price = document.createElement("p"); price.textContent = `$${product.price.toFixed(2)}`;
  const view = document.createElement("button"); view.textContent = "View details";
  view.onclick = () => { track("click", {product_id: product.id}); track("product_view", {product_id: product.id});
    $("detail-name").textContent = product.name;
    $("detail-category").textContent = product.category;
    $("detail-price").textContent = `$${product.price.toFixed(2)}`;
    $("detail-add").onclick = () => { addToCart(product); $("product-dialog").close(); };
    $("product-dialog").showModal(); };
  const add = document.createElement("button"); add.textContent = "Add to cart";
  add.onclick = () => addToCart(product);
  el.append(tile, cat, title, price, view, add); return el;
}
function addToCart(product) {
  cart.push(product); track("add_to_cart", {product_id: product.id}); renderCart();
}
function renderCart() {
  $("cart").textContent = cart.length ? cart.map(p => p.name).join(", ") : "Cart is empty.";
}
async function loadRecommendations() {
  const requestedUser = user;
  $("rec-status").textContent = "Loading...";
  $("recommendations").replaceChildren();
  try {
    const response = await fetch(`/recommendations/${encodeURIComponent(requestedUser)}`);
    if (!response.ok) throw new Error(`${response.status}: ${await response.text()}`);
    const data = await response.json();
    if (user !== requestedUser) return;
    $("rec-status").textContent = data.status === "not_trained" ?
      "No model for this user yet. Run traffic, then the training stage." : `Model trained: ${data.trained_at}`;
    $("recommendations").replaceChildren(...data.products.map(card));
  } catch (error) {
    if (user === requestedUser) $("rec-status").textContent = `Recommendations unavailable: ${error.message}`;
  }
}
async function metrics() {
  try {
    const response = await fetch("/metrics");
    if (!response.ok) throw new Error(`${response.status}: ${await response.text()}`);
    $("metrics").textContent = JSON.stringify(await response.json(), null, 2);
  } catch (error) { $("metrics").textContent = `Metrics unavailable: ${error.message}`; }
}
$("user").onchange = () => { user = $("user").value; session = crypto.randomUUID(); cart = [];
  renderCart(); track("page_view", {page: "/"}); void loadRecommendations(); };
$("search-form").onsubmit = (e) => { e.preventDefault(); const query = $("search").value;
  track("search", {query}); $("products").replaceChildren(...catalog.filter(
    p => `${p.name} ${p.category}`.toLowerCase().includes(query.toLowerCase())).map(card)); };
$("checkout").onclick = () => { if (!cart.length) { $("cart").textContent = "Add a product first."; return; }
  cart.forEach(p => track("purchase", {product_id: p.id})); cart = []; renderCart(); };
$("newsletter").onsubmit = (e) => { e.preventDefault(); track("form_submit", {form_name: "newsletter"}); };
$("refresh").onclick = () => void loadRecommendations();
$("detail-close").onclick = () => $("product-dialog").close();
async function start() {
  const response = await fetch("/static/products.json");
  if (!response.ok) throw new Error(`Catalog HTTP ${response.status}`);
  catalog = await response.json(); $("products").replaceChildren(...catalog.map(card));
  track("page_view", {page: "/"}); await loadRecommendations(); await metrics();
}
setInterval(() => void flush(), 5000);
setInterval(() => void metrics(), 10000);
start().catch(error => { $("status").textContent = `Startup failed: ${error.message}`; });
