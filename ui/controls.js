(() => {
  "use strict";

  const jobs = {
    "dbt-build": ["Build the mart", "dbt rebuilds ticket-level facts and hourly queue totals, then checks the results.", "dbt build"],
    "dbt-test": ["Test the mart", "The dbt service checks the current mart for invalid keys and inconsistent counts.", "dbt test"],
    "train-publish": ["Train & publish", "The model-jobs service trains a CPU classifier and publishes it for the worker.", "python -m model.publish --c "],
    "restore-bundled": ["Restore bundled model", "The model-jobs service switches future predictions back to the shipped classifier.", "python -m model.publish --restore-bundled"]
  };
  const active = (j) => j.status === "queued" || j.status === "running";

  function element(tag, text, cls) {
    const e = document.createElement(tag);
    if (text !== undefined) e.textContent = text;
    if (cls) e.className = cls;
    return e;
  }
  function commandCaption(control, purpose, command) {
    const wrap = element("div", undefined, "control-action");
    const caption = element("span", purpose, "control-caption");
    const code = element("code", command, "control-command");
    wrap.append(control, caption, code);
    return wrap;
  }
  function panelLink(label, href, external) {
    const a = element("a", label, "text-link");
    a.href = href;
    if (external) {
      a.target = "_blank";
      a.rel = "noopener";
    }
    return a;
  }
  function timeLabel(value) {
    return new Date(value).toLocaleString(undefined, {month: "short", day: "numeric", hour: "2-digit",
      minute: "2-digit", second: "2-digit"});
  }

  // A panel owns its polling loop. Leaving the page detaches the panel and ends the loop.
  function jobPanel(host, keys, onComplete) {
    const section = element("section", undefined, "module-panel job-panel");
    const title = keys.length === 4 ? "Run a job" : keys.includes("dbt-build") ? "Operate the dbt mart" : "Operate the model";
    const cards = element("div", undefined, "control-board");
    const buttons = [];
    const c = element("select");
    for (const value of [1, 10, 12]) c.add(new Option(String(value), String(value)));
    c.value = "10";
    for (const key of keys) {
      const [label, purpose, command] = jobs[key];
      const card = element("div", undefined, "control-tile");
      const run = element("button", label, "secondary");
      run.type = "button";
      run.disabled = true;
      run.addEventListener("click", () => launch(key));
      buttons.push(run);
      const info = commandCaption(run, purpose, command + (key === "train-publish" ? c.value : ""));
      if (key === "train-publish") {
        const field = element("label", "Model C ", "control-parameter");
        field.title = "Inverse regularization strength for logistic regression";
        field.append(c);
        c.addEventListener("change", () => { info.querySelector("code").textContent = command + c.value; });
        card.append(field);
      }
      card.append(info);
      cards.append(card);
    }
    const monitor = element("section", undefined, "job-monitor");
    const heading = element("h3", "Run output");
    const pickerLabel = element("label", "Recent runs ", "job-picker");
    const picker = element("select");
    pickerLabel.append(picker);
    const controls = element("div", undefined, "job-monitor-head");
    controls.append(heading, pickerLabel);
    const status = element("p", "Connecting to the job runner…", "job-state");
    status.setAttribute("role", "status");
    const detail = element("p", "", "job-detail");
    const output = element("pre", "", "job-output");
    output.tabIndex = 0;
    output.setAttribute("aria-label", "Process output");
    const alert = element("p", "", "error");
    alert.setAttribute("role", "alert");
    alert.hidden = true;
    monitor.append(controls, status, detail, output, alert);
    section.append(element("h2", title), cards, monitor);
    host.append(section);
    let items = [], selected = "", changed = "", revision = 0, timer, launching = false, running = "", followLatest = true;
    function enable(ready) {
      for (const b of buttons) b.disabled = !ready;
      c.disabled = !ready;
    }
    function display() {
      const job = items.find(j => j.id === selected);
      const seconds = job && active(job) ? Math.max(0, Math.floor((Date.now() - Date.parse(job.started_at || job.created_at)) / 1000)) : null;
      const signature = job ? [job.id, job.status, job.started_at, job.finished_at, job.output, job.exit_code, seconds].join("|") : "empty";
      if (signature === changed) return;
      changed = signature;
      status.textContent = job ? (jobs[job.action]?.[0] || job.action) + " · " + job.status +
        (seconds !== null ? " · " + seconds + " s" : "") : "No runs yet.";
      status.dataset.status = job?.status || "";
      detail.hidden = !job;
      output.hidden = !job;
      if (!job) return;
      const stamp = job.finished_at || job.started_at || job.created_at;
      detail.textContent = [stamp && timeLabel(stamp), job.exit_code != null && "exit " + job.exit_code, "Terminal equivalent · " + job.command]
        .filter(v => v !== false && v != null).join(" · ");
      const atBottom = output.scrollHeight - output.scrollTop - output.clientHeight < 12;
      const content = job.output || (active(job) ? "Waiting for process output…" : "No process output recorded.");
      if (output.textContent !== content) output.textContent = content;
      if (atBottom) output.scrollTop = output.scrollHeight;
    }
    picker.addEventListener("change", () => { followLatest = false; selected = picker.value; display(); });
    async function refresh() {
      if (!section.isConnected || launching) return;
      const rev = ++revision;
      let delay = 6000;
      try {
        const {jobs: received} = await api("/api/demo/jobs");
        if (revision !== rev || !section.isConnected) return;
        const current = received.find(active);
        const finished = received.find(j => j.id === running && !active(j));
        running = current?.id || "";
        if (finished?.status === "succeeded" && keys.includes(finished.action) && onComplete) onComplete(finished);
        if (current) delay = 900;
        items = received.filter(j => keys.includes(j.action) || j.id === current?.id);
        const ids = items.map(j => j.id);
        if (followLatest || !ids.includes(selected)) selected = current?.id || ids[0] || "";
        const options = items.map(j => [j.id, (jobs[j.action]?.[0] || j.action) + " · " + j.status + " · " + timeLabel(j.created_at)]);
        if (picker.dataset.items !== JSON.stringify(options)) {
          picker.replaceChildren(...options.map(([id, label]) => new Option(label, id)));
          picker.dataset.items = JSON.stringify(options);
        }
        picker.value = selected;
        pickerLabel.hidden = items.length < 2;
        enable(!current);
        display();
      } catch (error) {
        if (revision !== rev) return;
        enable(false);
        changed = "";
        status.dataset.status = "unavailable";
        status.textContent = "Runner status unavailable · " + error.message + " Retrying…";
        detail.hidden = output.hidden = pickerLabel.hidden = true;
        delay = 2500;
      } finally {
        if (revision === rev && section.isConnected) timer = setTimeout(refresh, delay);
      }
    }
    async function launch(key) {
      if (launching) return;
      launching = true;
      followLatest = true;
      clearTimeout(timer);
      revision++;
      enable(false);
      alert.hidden = true;
      changed = "";
      status.dataset.status = "queued";
      status.textContent = "Submitting " + jobs[key][0].toLowerCase() + "…";
      output.hidden = detail.hidden = pickerLabel.hidden = true;
      try {
        const payload = key === "train-publish" ? {action: key, c: Number(c.value)} : {action: key};
        const job = await api("/api/demo/jobs", payload);
        running = selected = job.id;
        items = [job];
        display();
      } catch (error) {
        alert.textContent = error.message;
        alert.hidden = false;
      } finally {
        launching = false;
        refresh();
      }
    }
    refresh();
    return section;
  }

  const panels = [
    ["Tickets received", "Stored SQL records for messages submitted in the selected period."],
    ["Tickets routed", "Tickets from that period with a completed prediction."],
    ["Reviewed tickets", "Routed tickets checked by a support employee."],
    ["Intent agreement", "Matching reviews divided by all reviewed tickets."],
    ["Tickets by predicted queue", "Routed volume grouped by the model’s original queue."],
    ["Most frequent predicted intents", "The ten most common original intent predictions."],
    ["Hourly queue performance", "dbt counts, reviews and mean routing time by arrival hour and queue."]
  ];
  function grafanaPanels(url) {
    const details = element("details", undefined, "grafana-panels");
    details.append(element("summary", "Explore the seven dashboard panels"));
    const list = element("ul");
    for (const [index, [label, summary]] of panels.entries()) {
      const dest = new URL(url);
      dest.searchParams.set("viewPanel", String(index + 1));
      const item = element("li");
      item.append(panelLink(label + " ↗", dest.href, true), element("span", summary));
      list.append(item);
    }
    details.append(list);
    return details;
  }
  async function showControls(host) {
    const stack = element("div", undefined, "module-stack");
    host.replaceChildren(stack);
    jobPanel(stack, Object.keys(jobs));
    window.showTicketTrace(stack);
    const views = element("section", undefined, "module-panel");
    views.append(element("h2", "Service views"));
    const links = element("div", undefined, "control-services");
    for (const [name, path, detail] of [
      ["Airflow ↗", "/services/airflow", "See the five-minute schedule for rebuilding ticket facts and hourly queue totals."],
      ["Retrain model in Airflow ↗", "/services/airflow/retrain", "Choose Trigger DAG to train and publish a model. Each run starts manually."],
      ["Swagger UI ↗", "/docs", "Send requests directly to the FastAPI service."],
      ["Kafka delivery", "#module-1", "See the writer and ML router consume the same Kafka record independently."],
      ["PostgreSQL tables", "/database", "Open submissions, predictions, employee reviews and their live join."],
      ["Model worker", "#module-3", "See which versions scored tickets and when."],
      ["dbt mart", "#module-4", "Inspect hourly aggregates and their refresh time."],
      ["Employee reviews", "#module-6", "Confirm or correct a ticket in the reviewer."],
      ["Live metrics", "#module-5", "Inspect queue counts, agreement and recent events."]
    ]) {
      const row = element("div");
      row.append(panelLink(name, path, path.startsWith("/")), element("p", detail));
      links.append(row);
    }
    views.append(links);
    stack.append(views);
    try {
      const {grafana_port} = await api("/api/showcase/evidence");
      const url = new URL("/d/bank-support-router/support-routing", location.href);
      url.port = String(grafana_port);
      const row = element("div");
      row.append(panelLink("Grafana dashboard ↗", url.href, true), element("p", "Open the provisioned PostgreSQL dashboard."));
      links.append(row);
      views.append(grafanaPanels(url.href));
    } catch (error) { views.append(element("p", error.message, "error")); }
  }

  window.dispatchControls = {commandCaption, jobPanel, grafanaPanels};
  window.showControls = showControls;
})();
