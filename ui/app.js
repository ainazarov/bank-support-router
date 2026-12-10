"use strict";

const $ = (id) => document.getElementById(id);
const number = new Intl.NumberFormat("en");
const pct = new Intl.NumberFormat("en", {style: "percent", maximumFractionDigits: 1});
const date = new Intl.DateTimeFormat(undefined, {month: "short", day: "numeric", hour: "2-digit", minute: "2-digit"});
const titles = {
  route: "Route a ticket", history: "Ticket history", analytics: "Analytics",
  modules: "Modules", controls: "Demo controls", commands: "Terminal commands",
  status: "Status", scenarios: "Scenarios", database: "Database"
};
const routerModules = [
  {
    id: 1, group: "Ticket processing",
    title: "Streaming inference", view: "Ticket trace",
    lead: "FastAPI assigns a UUID and publishes the full ticket to Kafka. Two independent consumers write the original and the model prediction to PostgreSQL under that ID.", input: "Customer message", output: "Predicted intent and team"
  }, {
    id: 2, group: "Ticket processing",
    title: "SQL storage", view: "Stored tickets",
    lead: "Inspect original submissions, model predictions and employee reviews, linked by ticket ID in PostgreSQL.", input: "Customer message", output: "Ticket awaiting routing"
  }, {
    id: 6, group: "Ticket processing",
    title: "Human review", view: "Employee decisions",
    lead: "See how a bank support employee accepts or corrects the model’s suggested intent and assigns the final queue.", input: "Model suggestion", output: "Reviewed assignment"
  }, {
    id: 4, group: "Analysis & monitoring",
    title: "Scheduled dbt mart", view: "Hourly table",
    lead: "Every five minutes Airflow runs dbt to build ticket-level facts and then hourly queue metrics.", input: "Ticket records", output: "Hourly queue metrics"
  }, {
    id: 5, group: "Analysis & monitoring",
    title: "Monitoring", view: "Service metrics",
    lead: "Read the signals that tell an operator how the routing service is performing.", input: "Routing events", output: "Service metrics"
  }, {
    id: 7, group: "Model operations",
    title: "Inference benchmark", view: "Benchmark results",
    lead: "Read the measured throughput and latency of the full routing path under load.", input: "Concurrent tickets", output: "Latency & throughput"
  }, {
    id: 3, group: "Model operations",
    title: "Live model updates", view: "Update test",
    lead: "See how a worker picks up a published model while it continues to process tickets.", input: "Versioned artifact", output: "Active classifier"
  }
];
const loadEpoch = {recent: 0, history: 0, analytics: 0};
let intents = [];
let activeTicket = null;
let routeEpoch = 0;
let currentPage = "route";
let lastAddress = "";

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
async function api(path, payload, headers = {}) {
  const options = payload === undefined ? {} : {
    method: "POST", headers: {"Content-Type": "application/json", ...headers}, body: JSON.stringify(payload)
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
    const error = new Error(detail || "Request failed (HTTP " + response.status + ").");
    error.status = response.status;
    throw error;
  }
  return response.json();
}
const pendingSubmissions = new Map();
function submissionKey() {
  // getRandomValues also works when a remote desktop opens the demo over plain HTTP.
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  bytes[6] = (bytes[6] & 15) | 64;
  bytes[8] = (bytes[8] & 63) | 128;
  const hex = Array.from(bytes, byte => byte.toString(16).padStart(2, "0")).join("");
  return [hex.slice(0, 8), hex.slice(8, 12), hex.slice(12, 16), hex.slice(16, 20), hex.slice(20)].join("-");
}
async function submitTicket(text, form) {
  let pending = pendingSubmissions.get(form);
  if (!pending || pending.text !== text) {
    pending = {text, key: submissionKey()};
    pendingSubmissions.set(form, pending);
  }
  const receipt = await api("/api/tickets", {text}, {"Idempotency-Key": pending.key});
  if (pendingSubmissions.get(form) === pending) pendingSubmissions.delete(form);
  return receipt;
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
  if (!value) return "—";
  const timestamp = new Date(value);
  return Number.isNaN(timestamp.getTime()) ? "—" : date.format(timestamp);
}
let routeRun;
function drawRoutePipeline(ticket) {
  const view = window.ticketPipeline;
  view.draw($("route-pipeline"), view.stages(routeRun, ticket), routeRun, ticket);
}
function drawResult(ticket) {
  drawRoutePipeline(ticket);
  activeTicket = ticket;
  const host = $("result");
  if (ticket.status !== "processed" || !ticket.intent) {
    const pending = ticket.status === "queued";
    host.replaceChildren(placeholder(
      pending ? "Routing your ticket" : "Routing failed",
      pending ? "Waiting for the worker’s stored decision." : "Check the message and submit it again.",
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
  function reviewRequest(intent) {
    const description = node("div", "request-note");
    description.append(node("code", "", "POST /api/tickets/" + ticket.id + "/review"),
      node("small", "", "Saves the employee’s decision as “" + human(intent) + "”."));
    return description;
  }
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
    if (!ticket.reviewed_intent) review.append(reviewRequest(ticket.intent));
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
      const preview = node("div");
      preview.append(reviewRequest(select.value));
      select.addEventListener("change", () => preview.replaceChildren(reviewRequest(select.value)));
      review.replaceChildren(label, select, actions, preview);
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
function progressPath(receipt) { return "/api/demo/ticket-progress/" + encodeURIComponent(receipt.id); }
async function readAcceptedTicket(receipt) {
  try {
    return await api(progressPath(receipt));
  } catch (error) {
    if (error.status === 404) return null;  // Kafka can acknowledge before either SQL insert.
    throw error;
  }
}
let pendingReceipt = null;
let watchEpoch = 0;
function pendingResult(receipt, status = "") {
  const saved = Boolean(receipt.raw_saved || receipt.stored_at);
  const predicted = receipt.status === "processed" || receipt.status === "failed";
  drawRoutePipeline(saved || predicted ? receipt : null);
  const title = predicted ? "Model outcome saved · awaiting original" : saved ? "Original saved · awaiting model" : "Kafka acknowledged";
  const detail = predicted ? "The router wrote ticket_predictions. The writer can still save the original independently." :
    saved ? "The writer saved the original in tickets. The ML router consumes the same Kafka message and writes its prediction separately." :
    "The writer and ML router each receive the full ticket from Kafka.";
  const view = placeholder(title, detail, "clock");
  const info = node("p", "module-meta", status || "Ticket " + receipt.id + (saved ? " · Stored " + formatDate(receipt.stored_at) : ""));
  info.setAttribute("role", "status");
  $("result").replaceChildren(view, info);
}
async function watchTicket(receipt) {
  pendingReceipt = receipt;
  if (currentPage !== "route") return;
  const token = ++watchEpoch;
  const current = () => token === watchEpoch && currentPage === "route";
  const started = Date.now();
  let reconnecting = false;
  pendingResult(receipt);
  while (current()) {
    let ticket;
    try {
      ticket = await readAcceptedTicket(receipt);
    } catch (error) {
      if (!current()) return;
      if (!reconnecting) {
        pendingResult(receipt, "Ticket " + receipt.id + " · Status temporarily unavailable. Checking again automatically.");
        reconnecting = true;
      }
      await new Promise(resolve => setTimeout(resolve, 2000));
      continue;
    }
    if (!current()) return;
    if (ticket && ticket.status !== "queued" && ticket.raw_saved !== false) {
      pendingReceipt = null;
      drawResult(ticket);
      await loadTickets("recent");
      return;
    }
    const changed = ticket && (ticket.raw_saved !== receipt.raw_saved || ticket.status !== receipt.status);
    if (changed) {
      pendingReceipt = receipt = {...receipt, ...ticket};
      if (ticket.raw_saved) loadTickets("recent");
    }
    if (changed || reconnecting) pendingResult(receipt);
    reconnecting = false;
    await new Promise(resolve => setTimeout(resolve, Date.now() - started < 30000 ? 700 : 2000));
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
      host.replaceChildren(node("p", "empty", params.has("queue") ? "No stored tickets in this worklist yet." : "Submit a ticket to see its message and routing status here."));
      return;
    }
    const wrap = node("div", "table-scroll");
    const table = node("table");
    const header = table.createTHead().insertRow();
    for (const title of ["Message","Assigned queue","Status","Submitted"]) {
      const cell = node("th", "", title);
      cell.scope = "col";
      header.append(cell);
    }
    const body = table.createTBody();
    for (const ticket of tickets) {
      const tr = body.insertRow();
      tr.insertCell().append(action(ticket.text, "row-link", () => openTicket(ticket)));
      tr.insertCell().textContent = ticket.status === "queued" ? "Awaiting routing" : human(ticket.assigned_queue || ticket.queue);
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
  if (routeRun?.id !== ticket.id) routeRun = null;
  routeEpoch++;
  watchEpoch++;
  pendingReceipt = null;
  location.hash = "route";
  $("ticket-text").value = ticket.text;
  $("route-button").disabled = false;
  showComposeError("");
  drawResult(ticket);
  if (ticket.status === "queued") watchTicket(ticket);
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
      metric("Routed tickets", number.format(data.processed), data.queued + " queued · " + data.failed + " failed SQL records"),
      metric("Reviewed tickets", number.format(data.reviewed), "Employee decisions"),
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
function buildModuleMenu() {
  const catalog = document.createDocumentFragment();
  let previousGroup, stack;
  const links = routerModules.map(({id: number, title, lead, view, group}) => {
    const link = node("a", "module-link");
    link.href = "#module-" + number;
    link.dataset.nav = "module-" + number;
    if (group !== previousGroup) {
      const section = node("section", "catalog-section");
      stack = node("div", "catalog-stack");
      section.append(node("h2", "catalog-group-title", group), stack);
      catalog.append(section);
      if (previousGroup) link.classList.add("new-module-group");
      previousGroup = group;
    }
    link.textContent = title;
    const card = node("a", "catalog-card");
    card.setAttribute("href", "#module-" + number);
    const enter = node("span", "catalog-action", view);
    enter.append(icon("arrow"));
    card.append(node("h3", "", title), node("p", "", lead), enter);
    stack.append(card);
    return link;
  });
  $("module-links")?.replaceChildren(...links);
  $("module-catalog")?.replaceChildren(catalog);
}
function expandModuleLinks(open) {
  const menu = $("module-menu");
  if (!menu) return;
  menu.dataset.expanded = String(open);
  if (menu.tagName === "DETAILS") {
    menu.open = open;
    return;
  }
  $("module-links").hidden = !open;
  $("module-disclosure").setAttribute("aria-expanded", String(open));
  $("module-disclosure").setAttribute("aria-label", open ? "Collapse module links" : "Expand module links");
}
function renderModule(number) {
  const position = routerModules.findIndex(entry => entry.id === number);
  const module = routerModules[position];
  expandModuleLinks(true);
  $("module-position").textContent = module.group;
  $("evidence-tab").textContent = module.view;
  $("module-title").textContent = module.title;
  $("module-lead").textContent = module.lead;
  const schema = document.createElement("dl");
  for (const [label, value] of [["Input",module.input],["Output",module.output]]) {
    const pair = document.createElement("div");
    pair.append(node("dt", "", label), node("dd", "", value));
    schema.append(pair);
  }
  $("module-schema").replaceChildren(schema);
  const pager = $("module-pager");
  pager.replaceChildren();
  for (const [step, label] of [[-1,"Previous module"],[1,"Next module"]]) {
    const neighbor = routerModules[position + step];
    if (!neighbor) continue;
    const link = node("a", step > 0 ? "next-module" : "previous-module");
    link.href = "#module-" + neighbor.id;
    const copy = node("span");
    copy.append(node("small","",label), node("strong","",neighbor.title));
    link.append(icon("arrow"), copy);
    pager.append(link);
  }

}
function selectModuleTab(number, implementation, updateAddress = false) {
  const selectedTab = implementation ? "implementation-tab" : "evidence-tab";
  for (const tab of document.querySelectorAll(".module-tabs button")) {
    const selected = tab.id === selectedTab;
    tab.setAttribute("aria-selected", String(selected));
    tab.tabIndex = selected ? 0 : -1;
    $(tab.getAttribute("aria-controls")).hidden = !selected;
  }
  const panel = $(implementation ? "implementation-content" : "module-content");
  if (!panel.hasChildNodes()) {
    // A late API response can only update the detached host for its original page.
    const host = node("div", "module-body");
    panel.append(host);
    const render = implementation ? window.showImplementation : window.showModule;
    Promise.resolve().then(() => render(number, host)).catch(() => {
      host.replaceChildren(node("p", "error", "This module could not load. Refresh the page to try again."));
    });
  }
  if (updateAddress) {
    history.replaceState(null, "", "#module-" + number + (implementation ? "/implementation" : ""));
    lastAddress = location.href;
  }
}
function navigate(event) {
  // Preserve existing bookmarks while keeping the current route canonical.
  const oldModule = /^#hw([1-7])(\/implementation)?$/.exec(location.hash);
  if (oldModule) history.replaceState(null, "", "#module-" + oldModule[1] + (oldModule[2] || ""));
  lastAddress = location.href;
  const target = location.hash.slice(1) || location.pathname.replace(/^\/+|\/+$/g,"");
  const moduleRoute = /^module-([1-7])(\/implementation)?$/.exec(target);
  const moduleNumber = moduleRoute ? Number(moduleRoute[1]) : 0;
  const previous = currentPage;
  currentPage = moduleRoute ? "module-" + moduleNumber : (Object.hasOwn(titles,target) ? target : "route");
  const pageTitle = moduleNumber ? routerModules.find(entry => entry.id === moduleNumber).title : titles[currentPage];
  document.title = pageTitle + " · Dispatch";
  const page = $((moduleNumber ? "module" : currentPage) + "-page");
  $("page-load-error")?.remove();
  for (const section of document.querySelectorAll("main > .page")) {
    section.hidden = section !== page;
  }
  if (!page) {
    const warning = node("div","error","This page needs the current workspace files. ");
    warning.id = "page-load-error";
    warning.append(action("Reload workspace","secondary", () => location.reload()));
    $("main").append(warning);
    return;
  }
  for (const link of document.querySelectorAll("[data-nav]")) {
    if (link.dataset.nav === currentPage) link.setAttribute("aria-current","page");
    else link.removeAttribute("aria-current");
  }
  if (previous !== currentPage) {
    if (previous === "route") watchEpoch++;
    for (const id of ["module-content","implementation-content","controls-content","status-content","scenarios-content","database-content"]) {
      $(id)?.replaceChildren();
    }
  }
  if (moduleNumber) {
    renderModule(moduleNumber);
    selectModuleTab(moduleNumber, Boolean(moduleRoute[2]));
  }
  else if (currentPage === "modules") expandModuleLinks(true);
  else if (["commands","controls","status","scenarios","database"].includes(currentPage)) {
    const host = node("div", currentPage === "commands" ? "command-reference" : currentPage + "-workspace");
    $(currentPage + "-content").replaceChildren(host);
    const render = {commands:window.showCommands, controls:window.showControls,
      status:window.showStatus, scenarios:window.showScenarios, database:window.showDatabase}[currentPage];
    Promise.resolve().then(() => render(host)).catch(() => {
      const error = node("p", "error", pageTitle + " could not load. ");
      error.append(action("Reload workspace","secondary", () => location.reload()));
      host.replaceChildren(error);
    });
  }
  else if (currentPage === "history") loadTickets("history");
  else if (currentPage === "analytics") loadAnalytics();
  else if (currentPage === "route") {
    loadTickets("recent");
    if (previous !== currentPage && pendingReceipt) watchTicket(pendingReceipt);
  }
  if (event) {
    $("main").focus({preventScroll:true});
    $("main").scrollIntoView({block:"start"});
  }
}
function clearResult() {
  watchEpoch++;
  pendingReceipt = null;
  routeRun = null;
  drawRoutePipeline(null);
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
  watchEpoch++;
  pendingReceipt = null;
  activeTicket = null;
  $("route-button").disabled = true;
  showComposeError("");
  routeRun = {flow:"parallel", sentAt:new Date().toISOString()};
  drawRoutePipeline(null);
  $("result").replaceChildren(placeholder("Submitting your ticket", "Sending this message for classification.", "clock"));
  try {
    const receipt = await submitTicket(text, "compose");
    if (epoch === routeEpoch) {
      routeRun.id = receipt.id;
      routeRun.receivedAt = new Date().toISOString();
      $("route-button").disabled = false;
      await watchTicket(receipt);
    }
  } catch (e) {
    if (epoch === routeEpoch) {
      showComposeError(e.message);
      routeRun.error = "Receipt unconfirmed. Retry the same message to check delivery.";
      drawRoutePipeline(null);
      $("result").replaceChildren(placeholder("Result unavailable", "Check ticket history for the latest status.", "ticket"));
    }
  } finally {
    if (epoch === routeEpoch) $("route-button").disabled = false;
  }
});
$("history-filter").addEventListener("change", () => loadTickets("history"));
$("analytics-filter").addEventListener("change", loadAnalytics);
function followAddress(event) {
  if (lastAddress !== location.href) navigate(event);
}
window.addEventListener("hashchange", followAddress);
window.addEventListener("popstate", followAddress);
document.querySelector(".sidebar").addEventListener("click", event => {
  const link = event.target.closest("a[data-nav]");
  if (!link || event.defaultPrevented || event.button !== 0 || event.ctrlKey ||
      event.metaKey || event.shiftKey || event.altKey) return;
  event.preventDefault();
  if (link.href !== location.href) history.pushState(null, "", link.href);
  navigate(event);
});
$("module-disclosure")?.addEventListener("click", () => expandModuleLinks($("module-links").hidden));
$("module-menu")?.querySelector("summary")?.addEventListener("click", event => {
  if (!$("modules-page")) return;
  event.preventDefault();
  history.pushState(null, "", "/modules");
  navigate(event);
});
for (const tab of document.querySelectorAll(".module-tabs button")) {
  tab.addEventListener("click", () => selectModuleTab(Number(currentPage.slice("module-".length)), tab.id === "implementation-tab", true));
  tab.addEventListener("keydown", event => {
    const targets = {
      Home: "evidence-tab", End: "implementation-tab",
      ArrowLeft: tab.id === "evidence-tab" ? "implementation-tab" : "evidence-tab",
      ArrowRight: tab.id === "evidence-tab" ? "implementation-tab" : "evidence-tab"
    };
    if (!Object.hasOwn(targets, event.key)) return;
    event.preventDefault();
    const next = $(targets[event.key]);
    next.focus();
    next.click();
  });
}
$("skip-link")?.addEventListener("click", event => {
  event.preventDefault();
  $("main").focus();
});
buildModuleMenu();
clearResult();
loadFilters();
navigate();
