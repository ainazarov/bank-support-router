"use strict";

const $ = (id) => document.getElementById(id);
const number = new Intl.NumberFormat("en");
const pct = new Intl.NumberFormat("en", {style: "percent", maximumFractionDigits: 1});
const date = new Intl.DateTimeFormat(undefined, {month: "short", day: "numeric", hour: "2-digit", minute: "2-digit"});
const titles = {route: "Route a ticket", history: "Ticket history", analytics: "Analytics"};
const loadEpoch = {recent: 0, history: 0, analytics: 0};
let intents = [];
let activeTicket = null;
let routeEpoch = 0;
let currentPage = "route";

function node(tag, className, text) {
  const el = document.createElement(tag);
  if (className) el.className = className;
  if (text !== undefined) el.textContent = text;
  return el;
}
function icon(name) {
  const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  const use = document.createElementNS(svg.namespaceURI, "use");
  use.setAttribute("href", "#icon-" + name);
  svg.setAttribute("aria-hidden", "true");
  svg.append(use);
  return svg;
}
function human(value) {
  const text = String(value || "").replaceAll("_", " ");
  return text ? text[0].toUpperCase() + text.slice(1) : "—";
}
async function api(path, payload) {
  const options = payload === undefined ? {} : {
    method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(payload)
  };
  let response;
  try {
    response = await fetch(path, options);
  } catch {
    throw new Error("The service is unreachable. Check the connection and try again.");
  }
  if (!response.ok) {
    const body = await response.json().catch(() => ({}));
    const detail = typeof body.detail === "string" ? body.detail : body.detail?.[0]?.msg;
    throw new Error(detail || "Request failed (HTTP " + response.status + ").");
  }
  return response.json();
}
function placeholder(title, body, symbol = "route") {
  const section = node("div", "result-placeholder");
  const tile = node("span", "icon-tile");
  tile.append(icon(symbol));
  section.append(tile, node("h3", "", title), node("p", "", body));
  return section;
}
function action(label, className, fn) {
  const button = node("button", className, label);
  button.type = "button";
  button.addEventListener("click", fn);
  return button;
}
function showComposeError(message) {
  $("compose-error").textContent = message;
  $("compose-error").hidden = !message;
}
function formatDate(value) {
  const timestamp = new Date(value);
  return Number.isNaN(timestamp.getTime()) ? "—" : date.format(timestamp);
}
function drawResult(ticket) {
  activeTicket = ticket;
  const host = $("result");
  if (ticket.status !== "processed" || !ticket.intent) {
    const pending = ticket.status === "queued";
    host.replaceChildren(placeholder(
      pending ? "Routing your ticket" : "Routing failed",
      pending ? "The model is classifying the customer’s message." : "Check the message and submit it again.",
      pending ? "clock" : "ticket"
    ));
    return;
  }
  const prediction = node("div", "prediction");
  prediction.append(node("span", "field-label", "Suggested queue"), node("h3", "", human(ticket.queue)));
  prediction.append(node("p", "", human(ticket.intent) + " · " + pct.format(ticket.score) + " model score"));

  const details = node("details", "alternatives");
  details.append(node("summary", "", "Model details"));
  const list = node("ul");
  for (const guess of ticket.alternatives || []) {
    const item = node("li");
    item.append(node("span", "", human(guess.intent)), node("span", "", pct.format(guess.score)));
    list.append(item);
  }
  details.append(list, node("p", "", "Model version · " + (ticket.model_version || "—")));
  const review = node("div", "review-box");
  host.replaceChildren(prediction, details, review);
  function reviewActions() {
    review.replaceChildren();
    const actions = node("div", "action-row");
    if (ticket.reviewed_intent) {
      const accepted = ticket.reviewed_intent === ticket.intent;
      review.append(node("p", "review-note", accepted ? "Reviewed · Prediction accepted" : "Corrected · " + human(ticket.assigned_intent || ticket.reviewed_intent) + " → " + human(ticket.assigned_queue)));
    } else {
      actions.append(action("Accept prediction", "primary", () => saveReview(ticket.intent)));
    }
    actions.append(action(ticket.reviewed_intent ? "Edit review" : "Correct intent", "secondary", chooseCorrection));
    review.append(actions);
  }
  async function chooseCorrection() {
    review.replaceChildren(node("p", "review-note", "Loading available intents…"));
    try {
      if (!intents.length) intents = (await api("/api/intents")).intents;
      const label = node("label", "", "Correct intent");
      const select = node("select");
      label.htmlFor = select.id = "correct-intent";
      const sorted = [...intents].sort((a,b) => a.intent.localeCompare(b.intent));
      for (const row of sorted) select.add(new Option(human(row.intent), row.intent));
      select.value = ticket.reviewed_intent || ticket.intent;
      const actions = node("div", "action-row");
      actions.append(action("Save review", "primary", () => saveReview(select.value)), action("Cancel", "secondary", reviewActions));
      review.replaceChildren(label, select, actions);
      select.focus();
    } catch (e) {
      reviewActions();
      review.append(node("p", "error", e.message));
    }
  }
  async function saveReview(intent) {
    for (const button of review.querySelectorAll("button")) button.disabled = true;
    try {
      const updated = await api("/api/tickets/" + encodeURIComponent(ticket.id) + "/review", {intent});
      if (activeTicket?.id === ticket.id) drawResult(updated);
      await loadTickets("recent");
    } catch (e) {
      reviewActions();
      review.append(node("p", "error", e.message));
    }
  }
  reviewActions();
}
async function watchTicket(id, epoch) {
  const deadline = Date.now() + 45000;
  while (epoch === routeEpoch) {
    const ticket = await api("/api/tickets/" + encodeURIComponent(id));
    if (epoch !== routeEpoch) return;
    if (activeTicket?.id !== ticket.id || activeTicket.status !== ticket.status) drawResult(ticket);
    if (ticket.status !== "queued") {
      await loadTickets("recent");
      return;
    }
    if (Date.now() >= deadline) {
      $("result").replaceChildren(placeholder("Still in the queue", "Open this ticket from history to check its status.", "clock"));
      await loadTickets("recent");
      return;
    }
    await new Promise(resolve => setTimeout(resolve, 700));
  }
}
async function loadTickets(view) {
  const recent = view === "recent";
  const host = $(recent ? "recent-list" : "history-list");
  const epoch = ++loadEpoch[view];
  const params = new URLSearchParams({limit: recent ? 4 : 75});
  if (!recent && $("history-filter").value) params.set("queue", $("history-filter").value);
  try {
    const {tickets} = await api("/api/tickets?" + params);
    if (epoch !== loadEpoch[view]) return;
    if (!tickets.length) {
      host.replaceChildren(node("p", "empty", params.has("queue") ? "No tickets in this queue yet." : "Your first ticket will appear here after submission."));
      return;
    }
    const wrap = node("div", "table-scroll");
    const table = node("table");
    const header = table.createTHead().insertRow();
    for (const title of ["Message","Assigned queue","Status","Received"]) {
      const cell = node("th", "", title);
      cell.scope = "col";
      header.append(cell);
    }
    const body = table.createTBody();
    for (const ticket of tickets) {
      const tr = body.insertRow();
      tr.insertCell().append(action(ticket.text, "row-link", () => openTicket(ticket)));
      tr.insertCell().textContent = human(ticket.assigned_queue || ticket.queue);
      const status = ticket.reviewed_intent ? "reviewed" : ticket.status;
      tr.insertCell().append(node("span", "pill " + status, human(status)));
      tr.insertCell().textContent = formatDate(ticket.created_at);
    }
    wrap.append(table);
    host.replaceChildren(wrap);
  } catch (e) {
    if (epoch === loadEpoch[view]) host.replaceChildren(node("p", "error", e.message));
  }
}
function openTicket(ticket) {
  const epoch = ++routeEpoch;
  location.hash = "route";
  $("ticket-text").value = ticket.text;
  $("route-button").disabled = false;
  showComposeError("");
  drawResult(ticket);
  if (ticket.status === "queued") watchTicket(ticket.id, epoch).catch(e => {
    if (epoch === routeEpoch) showComposeError(e.message);
  });
  window.scrollTo({top: 0});
}
function metric(label,value,note) {
  const box = node("div", "card metric");
  box.append(node("h2", "", label), node("strong", "", value), node("small", "", note));
  return box;
}
function chart(title, data, key) {
  const box = node("section", "card chart");
  box.append(node("h2", "", title));
  const rows = [...data].sort((a,b) => b.count-a.count).slice(0,8);
  if (!rows.length) {
    box.append(node("p", "muted", "No routing data for this selection."));
    return box;
  }
  const max = Math.max(1, rows[0].count);
  for (const item of rows) {
    const bar = node("div", "bar-item");
    const label = node("div", "bar-label");
    label.append(node("span", "", human(item[key])), node("b", "", number.format(item.count)));
    const track = node("div", "bar-track");
    const fill = node("span");
    fill.style.width = (100 * item.count / max) + "%";
    track.append(fill);
    bar.append(label,track);
    box.append(bar);
  }
  return box;
}
async function loadAnalytics() {
  const host = $("analytics-output");
  const epoch = ++loadEpoch.analytics;
  const queue = $("analytics-filter").value;
  try {
    const data = await api("/api/analytics" + (queue ? "?queue=" + encodeURIComponent(queue) : ""));
    if (epoch !== loadEpoch.analytics) return;
    const stats = node("div", "stats");
    stats.append(
      metric("Routed tickets", number.format(data.processed), data.queued + " queued · " + data.failed + " failed"),
      metric("Reviewed tickets", number.format(data.reviewed), "Agent decisions"),
      metric("Acceptance rate", data.reviewed ? pct.format(data.accepted / data.reviewed) : "—", "Of reviewed predictions")
    );
    const charts = node("div", "charts");
    charts.append(chart("Most predicted queues", data.by_queue, "queue"), chart("Most predicted intents", data.by_intent, "intent"));
    host.replaceChildren(stats,charts);
  } catch (e) {
    if (epoch === loadEpoch.analytics) host.replaceChildren(node("p", "error", e.message));
  }
}
async function loadFilters() {
  try {
    const {queues} = await api("/api/queues");
    for (const id of ["history-filter", "analytics-filter"]) {
      for (const queue of queues) $(id).add(new Option(human(queue), queue));
    }
  } catch (e) {
    for (const id of ["history-filter", "analytics-filter"]) {
      $(id).parentElement.append(node("span", "error", "Queues unavailable. Reload to retry."));
    }
  }
}
function navigate() {
  const target = location.hash.slice(1);
  currentPage = Object.hasOwn(titles,target) ? target : "route";
  document.title = titles[currentPage] + " · Dispatch";
  for (const name of Object.keys(titles)) {
    $(name + "-page").hidden = name !== currentPage;
    const link = document.querySelector('[data-nav="' + name + '"]');
    if (name === currentPage) link.setAttribute("aria-current","page");
    else link.removeAttribute("aria-current");
  }
  if (currentPage === "history") loadTickets("history");
  else if (currentPage === "analytics") loadAnalytics();
  else loadTickets("recent");
}
function clearResult() {
  routeEpoch++;
  activeTicket = null;
  $("route-button").disabled = false;
  showComposeError("");
  $("result").replaceChildren(placeholder("Awaiting a ticket", "Submit a message to see the predicted queue and intent."));
}
$("ticket-text").addEventListener("input", clearResult);
for (const button of document.querySelectorAll("[data-example]")) {
  button.addEventListener("click", () => {
    $("ticket-text").value = button.dataset.example;
    clearResult();
    $("ticket-text").focus();
  });
}
$("ticket-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const text = $("ticket-text").value.trim();
  if (text.length < 3) { showComposeError("Enter at least three characters of ticket text."); return; }
  const epoch = ++routeEpoch;
  activeTicket = null;
  $("route-button").disabled = true;
  showComposeError("");
  $("result").replaceChildren(placeholder("Submitting your ticket", "Sending this message for classification.", "clock"));
  try {
    const {id} = await api("/api/tickets",{text});
    if (epoch === routeEpoch) await watchTicket(id, epoch);
  } catch (e) {
    if (epoch === routeEpoch) {
      showComposeError(e.message);
      $("result").replaceChildren(placeholder("Result unavailable", "Check ticket history for the latest status.", "ticket"));
    }
  } finally {
    if (epoch === routeEpoch) $("route-button").disabled = false;
  }
});
$("history-filter").addEventListener("change", () => loadTickets("history"));
$("analytics-filter").addEventListener("change", loadAnalytics);
window.addEventListener("hashchange", navigate);
clearResult();
loadFilters();
navigate();
