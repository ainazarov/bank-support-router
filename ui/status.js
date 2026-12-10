(() => {
  "use strict";

  const states = {ready: "Ready", unavailable: "Unavailable", starting: "Starting", unknown: "Unverified"};
  const serviceNames = {
    api: "FastAPI", postgres: "PostgreSQL", "ticket-writer": "Ticket writer", kafka: "Kafka", worker: "Router (ML worker)",
    dbt: "dbt job runner", airflow: "Airflow scheduler", "model-jobs": "Model jobs", grafana: "Grafana"
  };
  const count = value => Number.isFinite(value) ? value.toLocaleString("en") : "—";
  function size(bytes) {
    if (!Number.isFinite(bytes)) return "—";
    if (bytes < 1024) return bytes + " B";
    if (bytes < 1024 * 1024) return (bytes / 1024).toFixed(1) + " KiB";
    return (bytes / (1024 * 1024)).toFixed(2) + " MiB";
  }
  function stamp(value) {
    if (!value || !Number.isFinite(Date.parse(value))) return "—";
    return new Date(value).toLocaleString(undefined, {
      month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", second: "2-digit"
    });
  }
  function badge(state, label) {
    const key = Object.hasOwn(states, state) ? state : "unknown";
    return node("span", "status-badge state-" + key, label || states[key]);
  }
  function card(heading) {
    const box = node("section", "status-card");
    box.append(node("h2", "", heading));
    return box;
  }
  function datasetCard(dataset) {
    const box = card((dataset?.name || "Banking77") + " dataset");
    box.append(node("p", "status-description", "English banking support messages labeled by intent."));
    const table = node("table", "dataset-status");
    const tr = table.createTHead().insertRow();
    for (const label of ["Split", "File rows", "Processed", "Labels", "File size"]) {
      const cell = node("th", "", label);
      cell.scope = "col";
      tr.append(cell);
    }
    const run = dataset?.completed_run;
    const body = table.createTBody();
    for (const split of ["train", "test"]) {
      const info = dataset?.splits?.find(item => item.name === split);
      const processed = run?.[split + "_rows"];
      const row = body.insertRow();
      row.insertCell().textContent = split === "train" ? "Train" : "Test";
      row.insertCell().textContent = count(info?.rows);
      const cell = row.insertCell();
      const known = info?.available && Number.isFinite(info.rows) && Number.isFinite(processed);
      let state = "unknown";
      let label = "Unverified";
      if (info?.available === false) {
        state = "unavailable";
        label = "File unavailable";
      } else if (known) {
        state = processed === info.rows ? "ready" : "unavailable";
        label = state === "ready" ? "Processed" : "Mismatch";
      }
      cell.append(node("span", "processed-count", count(processed)), badge(state, label));
      row.insertCell().textContent = count(info?.labels);
      row.insertCell().textContent = size(info?.bytes);
    }
    const wrap = node("div","table-scroll");
    wrap.append(table);
    const provenance = {
      serving: "currently serving model",
      last_reported: "last model reported by the worker",
      bundled_fallback: "bundled training and evaluation run"
    };
    box.append(wrap, node("p", "status-meta", run
      ? "Recorded counts · " + (provenance[run.selection] || "saved training and evaluation run") + " · " + run.model_version
      : "Processed row counts are awaiting training and evaluation evidence."));
    return box;
  }
  function modelCard(model, worker) {
    const box = card("Worker model");
    box.append(node("p", "status-description", "Word and character TF-IDF + logistic regression · 77 intents · 8 SQL support worklists."));
    const line = node("div", "status-model-head");
    const state = model?.loaded ? "ready" : (worker?.state === "unavailable" ? "unavailable" : "unknown");
    line.append(badge(state, model?.loaded ? "Loaded" : undefined));
    if (model?.loaded && model.source) line.append(node("span", "status-meta", model.source === "bundled" ? "Bundled artifact" : "Published artifact"));
    box.append(line, node("p", "status-version", model?.loaded ? model.version : "No confirmed loaded version"));
    const details = node("p","status-meta");
    details.textContent = model?.loaded
      ? size(model.artifact_bytes) + " · Worker observation " + stamp(model.observed_at)
      : "A fresh worker observation is needed to verify the model in memory.";
    if (Number.isFinite(model?.artifact_bytes)) details.title = count(model.artifact_bytes) + " bytes";
    box.append(details);
    return box;
  }
  function scheduleDetail(schedule) {
    const text = node("p", "check-detail");
    if (!schedule?.available) {
      text.textContent = "Schedule and run history unverified.";
      return text;
    }
    function utcTime(value) {
      return value && Number.isFinite(Date.parse(value))
        ? new Date(value).toISOString().slice(0, 16).replace("T", " ") + " UTC" : "unverified";
    }
    const next = schedule.is_paused ? "Paused" : "Next " + utcTime(schedule.next_scheduled_at);
    const last = schedule.last_run;
    text.textContent = "Every five minutes (UTC) · " + next + ". " + (last
      ? "Last run " + last.state + " · " + utcTime(last.finished_at || last.started_at) + "."
      : "No runs recorded.");
    return text;
  }
  function checkList(heading, items, expected, moduleList, schedule) {
    const box = card(heading);
    const rows = node("ul", "status-checks");
    for (const [id, fallbackName] of Object.entries(expected)) {
      const item = items?.find(entry => entry.id === id);
      const row = node("li");
      const copy = node("div", "check-copy");
      const consoleLink = id === "airflow" || id === "grafana";
      const name = node(moduleList || consoleLink ? "a" : "strong", "check-name", fallbackName);
      if (moduleList) name.href = "#" + id;
      if (consoleLink) {
        name.href = "/services/" + id;
        name.target = "_blank";
        name.rel = "noopener";
      }
      const detail = node("p", "check-detail", item?.detail || "No check result available.");
      if (item?.observed_at) detail.title = "Observed " + stamp(item.observed_at);
      if (item?.source === "saved" && item.observed_at) {
        detail.append(node("span", "saved-evidence", " · Recorded " + stamp(item.observed_at)));
      }
      copy.append(name, detail);
      if (id === "airflow") copy.append(scheduleDetail(schedule));
      row.append(copy, badge(item?.state));
      rows.append(row);
    }
    box.append(rows);
    return box;
  }

  window.showStatus = host => {
    const head = node("header", "status-head");
    const heading = node("div");
    const updated = node("p", "status-meta", "Checking the project…");
    updated.setAttribute("role", "status");
    heading.append(node("h1", "", "Status"), updated);
    const button = action("Refresh status", "secondary", refresh);
    const actions = node("div", "status-actions");
    actions.append(button, node("span", "status-meta", "Check data, model and services."),
      node("code", "status-meta", "GET /api/demo/status"));
    head.append(heading, actions);
    const message = node("p", "error");
    message.setAttribute("role","alert");
    message.hidden = true;
    const body = node("div", "status-panels");
    host.replaceChildren(head, message, body);

    const moduleNames = Object.fromEntries(routerModules.map(entry =>
      ["module-" + entry.id, entry.title]));
    let timer;
    let lastCheck;
    function render(data) {
      const worker = data.services?.find(entry => entry.id === "worker");
      body.replaceChildren(
        datasetCard(data.dataset), modelCard(data.model, worker),
        checkList("Services", data.services, serviceNames, false, data.airflow_schedule),
        checkList("Modules", data.modules, moduleNames, true)
      );
    }
    async function refresh() {
      clearTimeout(timer);
      if (!host.isConnected) return;
      button.disabled = true;
      body.setAttribute("aria-busy", "true");
      try {
        const data = await api("/api/demo/status");
        if (!host.isConnected) return;
        render(data);
        lastCheck = stamp(data.checked_at);
        updated.textContent = "Checked " + lastCheck + " · Refreshes every 30 seconds.";
        message.hidden = true;
      } catch (error) {
        render({});
        updated.textContent = lastCheck ? "Last successful check " + lastCheck + "." : "Status is unavailable.";
        message.textContent = "Could not refresh project status. " + error.message;
        message.hidden = false;
      } finally {
        button.disabled = false;
        body.removeAttribute("aria-busy");
        if (host.isConnected) timer = setTimeout(refresh, 30000);
      }
    }
    refresh();
  };
})();
