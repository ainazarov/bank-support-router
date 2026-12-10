(() => {
  "use strict";

  const repo = "/api/showcase/file/";
  const fmt = (n, digits = 0) => Number(n).toLocaleString("en", {maximumFractionDigits: digits});
  const percent = (n) => fmt(100 * n, 2) + "%";
  const utc = (value) => new Date(value).toISOString().replace("T", " ").slice(0, 19) + " UTC";
  const evidence = () => api("/api/showcase/evidence");
  const writerBenchmark = report => report.ingress === "kafka-first" && report.consumer_groups?.length === 1 && report.consumer_groups[0] === "bank-ticket-writer-v1";
  const reportArchitecture = report => report.consumer_groups?.includes("bank-ticket-router-v1") ?
    "Kafka → parallel ticket writer and ML router" : writerBenchmark(report) ? "Earlier single-consumer run" :
    report.ingress === "kafka-first" ? "Earlier Kafka-first run" : "Earlier PostgreSQL-first run";

  function el(tag, text, cls) {
    const element = document.createElement(tag);
    if (text !== undefined) element.textContent = text;
    if (cls) element.className = cls;
    return element;
  }
  function panel(title, ...contents) {
    const box = el("section", undefined, "module-panel");
    box.append(el("h2", title), ...contents);
    return box;
  }
  function link(label, href, external = false) {
    const a = el("a", label, "text-link");
    a.href = href;
    if (external) {
      a.target = "_blank";
      a.rel = "noopener";
    }
    return a;
  }
  function actions(...items) {
    const box = el("div", undefined, "module-actions");
    box.append(...items);
    return box;
  }
  const described = (...args) => window.dispatchControls.commandCaption(...args);
  function inspect(ticket, label) {
    const anchor = link(label, "#route");
    anchor.addEventListener("click", event => { event.preventDefault(); openTicket(ticket); });
    return anchor;
  }
  function button(label, fn, cls = "secondary") {
    const b = el("button", label, cls);
    b.type = "button";
    b.addEventListener("click", fn);
    return b;
  }
  function table(headers, rows) {
    const wrap = el("div", undefined, "table-scroll");
    const t = el("table");
    const tr = t.createTHead().insertRow();
    for (const label of headers) {
      const th = el("th", label);
      th.scope = "col";
      tr.append(th);
    }
    const body = t.createTBody();
    for (const row of rows) {
      const line = body.insertRow();
      for (const content of row) line.insertCell().append(content);
    }
    wrap.append(t);
    return wrap;
  }
  function kpis(pairs) {
    const list = el("dl", undefined, "module-kpis");
    for (const [label, value] of pairs) {
      const group = el("div");
      group.append(el("dt", label), el("dd", value));
      list.append(group);
    }
    return list;
  }
  function note(text) { return el("p", text, "module-meta"); }
  function errorMessage(error) { return el("p", error.message, "error"); }
  function timestamp(value) {
    const ms = value ? Date.parse(value) : NaN;
    return Number.isFinite(ms) ? new Date(ms).toISOString().replace("T", " ").replace("Z", "") : "—";
  }
  function traceEvents(ticket, receipt) {
    const events = [
      ["Kafka", "Recorded ticket", ticket?.broker_timestamp],
      ["FastAPI", "Confirmed broker receipt", receipt?.accepted_at || ticket?.accepted_at],
      ["Ticket writer", "Inserted original in tickets", ticket?.stored_at],
      ["ML router", "Read full ticket from Kafka", ticket?.consumed_at],
      ["Router", "Inserted outcome in ticket_predictions", ticket?.processed_at]
    ];
    return table(["Source", "Event", "Timestamp (UTC)"], events.map(([source, event, time]) =>
      [source, event, timestamp(time)]));
  }
  function kafkaPanel(host) {
    const content = el("div");
    const refresh = button("Check Kafka", load);
    host.append(panel("Kafka input and consumer lag", content, actions(described(refresh,
      "Read committed offsets and lag separately for each consumer group.", "GET /api/showcase/kafka"))));
    async function load() {
      refresh.disabled = true;
      try {
        const snap = await api("/api/showcase/kafka");
        content.replaceChildren(note("Publisher · " + snap.producer + " → Topic · " + snap.topic),
          note("Each group reads every ticket and commits its own offset after its PostgreSQL write."));
        for (const group of snap.groups) {
          content.append(el("h3", group.role), note(group.consumer_group), kpis([["Uncommitted records",
            group.available && Number.isInteger(group.lag) ? fmt(group.lag) : "Unverified"]]));
          if (group.available) {
            const rows = group.partitions.map(row => [row.partition, row.end_offset, row.committed_offset, row.lag]
              .map(value => Number.isInteger(value) ? fmt(value) : "—"));
            content.append(table(["Partition", "End offset", "Committed offset", "Lag"], rows));
          }
        }
        if (snap.checked_at) content.append(note("Checked " + utc(snap.checked_at) + "."));
      } catch (error) {
        content.replaceChildren(errorMessage(error), note("Consumer lag is unverified."));
      } finally {
        refresh.disabled = false;
      }
    }
    load();
  }

  async function operationsPanel(host, heading, label, render) {
    const content = el("div");
    const reload = button(label, refresh);
    async function refresh() {
      reload.disabled = true;
      content.setAttribute("aria-busy", "true");
      try {
        const data = await api("/api/showcase/operations");
        content.replaceChildren(render(data));
      } catch (error) {
        content.replaceChildren(errorMessage(error));
      } finally {
        reload.disabled = false;
        content.removeAttribute("aria-busy");
      }
    }
    content.append(note("Loading records…"));
    host.append(panel(heading, content, actions(described(reload, "Read the newest stored records.",
      "GET /api/showcase/operations"))));
    await refresh();
  }

  function inference(host) {
    const flow = el("ol", undefined, "routing-flow");
    for (const [title, summary] of [
      ["FastAPI → Kafka", "Generate a ticket ID and send the full message to ticket-requests."],
      ["Kafka → Customer receipt", "Kafka acknowledges the record. FastAPI returns the ticket number."],
      ["Kafka → Ticket writer → PostgreSQL", "The writer saves the original text to tickets and commits its own Kafka offset."],
      ["Kafka → ML router → PostgreSQL", "The second consumer group independently reads the full message, classifies it and writes ticket_predictions."],
      ["Original + prediction → ticket_routes", "A LEFT JOIN matches the two rows by the UUID assigned at submission."]
    ]) {
      const step = el("li");
      step.append(el("strong", title), el("small", summary));
      flow.append(step);
    }
    host.append(panel("One ticket, one Kafka topic", flow, link("Open ticket pipeline diagram →", "/scenarios?diagram=1")));
    ticketTrace(host);
    kafkaPanel(host);
  }

  function ticketTrace(host, measure = false) {
    const sample = "My card is missing";
    const result = el("div");
    result.setAttribute("aria-live", "polite");
    const submitCommand = 'POST /api/tickets  {"text":"My card is missing"}';
    const submitLabel = measure ? "Time a ticket" : "Route this example";
    const submitPurpose = measure ? "Submit one ticket and measure the time between submission and the worker’s stored result."
                                  : "Create one example ticket and follow its real prediction.";
    let receipt, previous, stored;
    const run = button(submitLabel, async () => {
      run.disabled = true;
      try {
        if (!receipt) {
          result.replaceChildren(note("Submitting the example…"));
          receipt = await submitTicket(sample, "trace-" + currentPage);
        }
        const pending = () => result.replaceChildren(note("Ticket " + receipt.id + (stored?.raw_saved === false ? " · Prediction recorded. Waiting for original." : stored ? " · Original saved. Waiting for model outcome." : " · Kafka acknowledged. Waiting for both consumers.")), traceEvents(stored, receipt));
        pending();
        const started = Date.now();
        while (host.isConnected) {
          const ticket = await readAcceptedTicket(receipt);
          if (ticket?.status === "processed" && ticket.raw_saved !== false) {
            const metrics = [["Predicted intent", human(ticket.intent)], ["Queue", ticket.queue],
                             ["Model score", percent(ticket.score)]];
            if (measure) {
              const elapsed = Date.parse(ticket.processed_at) - Date.parse(ticket.created_at);
              metrics.unshift(["Submitted to processed", Number.isFinite(elapsed) ? fmt(elapsed) + " ms" : "Unverified"]);
            }
            const another = button("Route another example", () => {
              if (run.disabled) return;
              previous = ticket;
              receipt = null;
              stored = null;
              run.textContent = submitLabel;
              runInfo.querySelector(".control-caption").textContent = submitPurpose;
              runInfo.querySelector("code").textContent = submitCommand;
              run.click();
            });
            result.replaceChildren(
              kpis(metrics),
              note("Ticket " + ticket.id + " · " + ticket.model_version),
              traceEvents(ticket, receipt),
              actions(described(another, "Send the same message again to compare the model versions.", submitCommand),
                inspect(ticket, "Inspect this ticket"))
            );
            if (previous) result.append(table(["Run", "Ticket ID", "Serving model"], [
              ["Previous", previous.id, previous.model_version], ["Current", ticket.id, ticket.model_version]
            ]));
            return;
          }
          if (ticket?.status === "failed" && ticket.raw_saved !== false) {
            result.replaceChildren(note("Routing failed for ticket " + receipt.id + "."), traceEvents(ticket, receipt));
            run.hidden = true;
            return;
          }
          if (ticket && (!stored || ticket.stored_at !== stored.stored_at || ticket.consumed_at !== stored.consumed_at)) {
            stored = ticket;
            pending();
          }
          if (Date.now() - started >= 30000) {
            pending();
            break;
          }
          await new Promise(resolve => setTimeout(resolve, 450));
        }
      } catch (error) {
        result.replaceChildren(errorMessage(error));
        if (receipt) result.append(note("Receipt retained · Ticket " + receipt.id), traceEvents(stored, receipt));
      } finally {
        if (receipt) {
          run.textContent = "Refresh this trace";
          runInfo.querySelector(".control-caption").textContent = "Read the same ticket again.";
          runInfo.querySelector("code").textContent = "GET " + progressPath(receipt);
        }
        run.disabled = false;
      }
    }, "primary");
    const runInfo = described(run, submitPurpose, submitCommand);
    host.append(panel(measure ? "Time a live prediction" : "Trace one ticket", el("blockquote", "“" + sample + "”"), actions(runInfo), result));
  }

  async function storage(host) {
    const list = el("div");
    const label = el("label", "Predicted queue ", "filter");
    const select = el("select");
    select.add(new Option("All queues", ""));
    label.append(select);
    let request = 0;
    async function refresh() {
      const seq = ++request;
      list.setAttribute("aria-busy", "true");
      try {
        const params = new URLSearchParams({limit: 8});
        if (select.value) params.set("queue", select.value);
        const path = "/api/tickets?" + params;
        refreshInfo.querySelector("code").textContent = "GET " + path;
        const {tickets} = await api(path);
        if (seq !== request) return;
        list.replaceChildren(tickets.length
          ? table(["Customer message", "Predicted queue", "State", "Received (UTC)"], tickets.map(t => [
              inspect(t, t.text), t.queue || "Pending",
              t.reviewed_intent ? "Reviewed" : human(t.status), utc(t.created_at).slice(0, 19)
            ]))
          : note("No stored tickets match this selection."));
      } catch (error) {
        if (seq === request) list.replaceChildren(errorMessage(error));
      } finally {
        if (seq === request) list.removeAttribute("aria-busy");
      }
    }
    select.addEventListener("change", refresh);
    const refreshInfo = described(button("Refresh rows", refresh), "Read the latest rows for this predicted queue.", "GET /api/tickets?limit=8");
    host.append(panel("Latest database rows", note("The ticket writer inserts the original in tickets. The model output and any employee review appear alongside it through the ticket_routes view. Select a message to see its current state."),
      actions(label, refreshInfo, link("Open Database", "/database")), list));
    const [{queues}] = await Promise.all([api("/api/queues"), refresh()]);
    for (const q of queues) select.add(new Option(q, q));
  }

  async function updating(host) {
    window.dispatchControls.jobPanel(host, ["train-publish", "restore-bundled"]);
    host.append(actions(link("Open manual retraining in Airflow ↗", "/services/airflow/retrain", true),
      link("View retraining DAG ↗", repo + "airflow/dags/dispatch_retrain_model.py", true)));
    ticketTrace(host);
    const {update: r} = await evidence();
    const old = r.baseline_ticket.version;
    const next = r.candidate_version;
    const traffic = r.traffic;
    const loadedMs = Date.parse(r.load_window.activated_at) - Date.parse(r.load_window.loading_at);
    const workerSame = r.worker_before.id === r.worker_after.id &&
                       r.worker_before.started_at === r.worker_after.started_at;
    host.append(panel("Recorded model change", note(reportArchitecture(r) + " · " + utc(r.started_at) + " · " + traffic.clients + " concurrent clients"),
      table(["Stage", "What completed", "Version"], [
        ["Before publication", "1 baseline ticket", old],
        ["During publication", fmt(traffic.completed_within_publication) + " stream tickets", "Old → new"],
        ["After rollback", "1 verification ticket", r.restored_ticket.version]
      ]),
      el("p", "Across the full stream, " + fmt(traffic.versions[old]) + " tickets used " + old +
        " and " + fmt(traffic.versions[next]) + " used " + next + "."),
      note(fmt(r.load_window.tickets_routed_in_load_window) + " ticket(s) completed within the " +
        fmt(loadedMs) + " ms model-loading window. " + (workerSame ? "Same worker container" : "Worker container changed") +
        " · restart counter " + r.worker_before.restart_count + " → " + r.worker_after.restart_count + ".")),
      panel("Repeat the update", el("p", "Dispatch starts its trainer on demand. This check sends tickets during training and restores the bundled version at the end."),
        el("pre", "python scripts/check_live_update.py --url http://localhost:8095", "module-code"),
        link("Open recorded update report ↗", repo + "reports/live-update.json", true)));
    await operationsPanel(host, "Versions used by stored tickets", "Refresh version counts", ({versions}) =>
      versions.length ? table(["Model version", "Routed tickets", "Last routed (UTC)"], versions.map(row => [
        row.model_version, fmt(row.count), timestamp(row.last_routed_at)
      ])) : note("No tickets have a recorded model version yet."));
  }

  async function mart(host) {
    const contents = el("div");
    const stamp = el("p", "", "module-meta");
    const reload = button("Refresh table", load);
    async function load() {
      reload.disabled = true;
      try {
        const data = await api("/api/showcase/mart");
        stamp.textContent = data.refreshed_at ? "Mart refreshed " + utc(data.refreshed_at) : "Refresh time unavailable.";
        contents.replaceChildren(data.rows.length
          ? table(["Arrival hour (UTC)", "Predicted queue", "Routed", "Reviewed", "Agreed", "Mean route (s)"],
              data.rows.map(r => [utc(r.arrival_hour).slice(0, 16), r.queue, fmt(r.ticket_count), fmt(r.reviewed_count),
                                  fmt(r.agreed_count), fmt(r.mean_seconds_to_route, 2)]))
          : note("No hourly groups yet. Route a ticket, then refresh after the next dbt run."));
      } catch (error) {
        stamp.textContent = "";
        contents.replaceChildren(errorMessage(error));
      } finally {
        reload.disabled = false;
      }
    }
    window.dispatchControls.jobPanel(host, ["dbt-build", "dbt-test"], job => {
      if (job.action === "dbt-build") load();
    });
    host.append(panel("Hourly queue performance", el("p", "Every five minutes Airflow runs dbt. ticket_routing_facts joins submissions, predictions and reviews into one row per ticket. hourly_queue_performance groups the facts by arrival hour and predicted queue."),
      actions(described(reload, "Read the most recent materialized hourly groups.", "GET /api/showcase/mart"),
        link("Open Airflow runs ↗", "/services/airflow", true),
        link("View schedule source ↗", "/api/showcase/airflow-dag", true),
        link("Open ticket facts", "/database?table=ticket_routing_facts"),
        link("View facts SQL ↗", repo + "etl/models/ticket_routing_facts.sql", true),
        link("View hourly SQL ↗", repo + "etl/models/hourly_queue_performance.sql", true)), stamp, contents));
    await load();
  }

  async function monitoring(host) {
    const contents = el("div");
    const reload = button("Refresh counts", load);
    async function load() {
      reload.disabled = true;
      try {
        const d = await api("/api/analytics");
        const agreement = d.reviewed ? percent(d.accepted / d.reviewed) : "—";
        contents.replaceChildren(kpis([["Processed", fmt(d.processed)], ["Queued SQL rows", fmt(d.queued)], ["Failed SQL records", fmt(d.failed)],
          ["Employee agreement", agreement]]), note(fmt(d.accepted) + " matching decisions out of " + fmt(d.reviewed) +
            " reviewed tickets. Unreviewed tickets are excluded. Read " + utc(new Date()) + "."));
      } catch (error) {
        contents.replaceChildren(errorMessage(error));
      } finally {
        reload.disabled = false;
      }
    }
    const controls = actions(described(reload, "Recount tickets and employee reviews.", "GET /api/analytics"));
    const metrics = panel("Current service counts", contents, controls, note("The Dispatch dashboard reads routing and review counts from PostgreSQL."));
    host.append(metrics);
    kafkaPanel(host);
    const [{grafana_port}] = await Promise.all([evidence(), load(),
      operationsPanel(host, "Recent service events", "Refresh events", ({events}) =>
        events.length ? table(["Timestamp (UTC)", "Service", "Event", "Ticket ID", "Queue / model version"],
          events.map(row => [
            timestamp(row.timestamp), row.service || "—", row.event || "—", row.ticket_id || "—",
            [row.queue, row.model_version].filter(Boolean).join(" · ") || "—"
          ])) : note("No recent events are available. Route a ticket and refresh the log."))
    ]);
    const url = new URL("/d/bank-support-router/support-routing", location.href);
    url.port = String(grafana_port);
    controls.append(link("Open Grafana dashboard ↗", url.href, true));
    metrics.append(window.dispatchControls.grafanaPanels(url.href));
  }

  async function decisions(host) {
    const sample = "What stores will take my credit card as payment?";
    const prefill = link("Open prefilled ticket →", "#route");
    prefill.addEventListener("click", event => {
      event.preventDefault();
      const field = document.getElementById("ticket-text");
      location.hash = "route";
      field.value = sample;
      field.dispatchEvent(new Event("input", {bubbles: true}));
      requestAnimationFrame(() => field.focus());
    });
    host.append(panel("Try a correction", note("A bank support employee reviews the model’s suggested intent before saving the final route."),
      el("blockquote", "“" + sample + "”"),
      el("p", "The bundled model predicts Pending card payment (29.8%) and sends this to Payments & refunds. The official label is Card acceptance. Route the example, then save Card acceptance to send it to Cards."),
      actions(prefill)));
    const {tickets} = await api("/api/tickets?limit=100");
    const reviewed = tickets.find(t => t.reviewed_intent && t.assigned_queue !== t.queue) ||
                     tickets.find(t => t.reviewed_intent);
    if (reviewed) {
      host.append(panel("Saved employee decision", el("blockquote", "“" + reviewed.text + "”"),
        table(["Decision", "Intent", "Queue"], [
          ["Model prediction", human(reviewed.intent), reviewed.queue],
          ["Employee review", human(reviewed.reviewed_intent), reviewed.assigned_queue]
        ]), note("Review saved " + utc(reviewed.reviewed_at) + "."),
        actions(inspect(reviewed, "Inspect reviewed ticket"))));
      return;
    }
    const {benchmark} = await evidence();
    const corrected = benchmark.reviews.find(r => r.predicted_queue !== r.assigned_queue);
    if (corrected) {
      host.append(panel("Recorded employee decision", kpis([["Model suggested", corrected.predicted_queue],
        ["Employee assigned", corrected.assigned_queue]]),
        note("The original route is preserved alongside the employee’s choice. Ticket " + corrected.id + "."),
        link("Open review evidence ↗", repo + "reports/end-to-end.json", true)));
    }
  }

  function latencyBars(values) {
    const chart = el("div");
    const max = Math.max(...values.map(item => item[1]), 1);
    for (const [name, value] of values) {
      const line = el("div", undefined, "bar-label");
      line.append(el("span", name), el("b", fmt(value, 2) + " ms"));
      const track = el("div", undefined, "bar-track");
      track.setAttribute("aria-hidden", "true");
      const fill = el("span");
      fill.style.width = (value / max * 100) + "%";
      track.append(fill);
      const row = el("div", undefined, "bar-item");
      row.append(line, track);
      chart.append(row);
    }
    return chart;
  }

  async function performance(host) {
    ticketTrace(host, true);
    const {benchmark: report, model} = await evidence();
    const b = report.benchmark;
    const serverTiming = report.ingress === "kafka-first" && !writerBenchmark(report) ? "Submitted to processed" : "Database insert to processed";
    host.append(panel("CPU service benchmark", note(reportArchitecture(report) + " · " + utc(report.started_utc) + " · Linux / WSL2 · client and Docker on the same host"),
      kpis([["Tickets", fmt(b.tickets)], ["Concurrent clients", fmt(b.concurrency)],
            ["Tickets per second", fmt(b.tickets_per_second, 2)]]),
      latencyBars([["Submit to visible result · p50", b.client_submit_to_observed_p50_ms],
                   ["Submit to visible result · p95", b.client_submit_to_observed_p95_ms],
                   [serverTiming + " · p50", b.submitted_to_prediction_p50_ms ?? b.db_created_to_processed_p50_ms],
                   [serverTiming + " · p95", b.submitted_to_prediction_p95_ms ?? b.db_created_to_processed_p95_ms]]),
      note("p50 is the median. 95% of this run’s tickets finished within the p95 time. The client polled every " +
        fmt(b.poll_interval_ms) + " ms. This run measures the full ticket service with a CPU text classifier."),
      link("Open benchmark report ↗", repo + "reports/end-to-end.json", true)),
      panel("Banking77 classifier quality", el("p", fmt(model.train_examples) + " training messages · " +
        fmt(model.test_examples) + " official test messages · " + model.intents + " intents."),
        kpis([["Top-1 accuracy", percent(model.accuracy)], ["Top-3 accuracy", percent(model.top_3_accuracy)],
              ["Macro-F1", fmt(model.macro_f1, 4)]]),
        note("Always choosing the most common training intent scores " + percent(model.majority_accuracy) + " accuracy."),
        link("Open evaluation metrics ↗", repo + "model/artifacts/metrics.json", true)));
  }

  const modules = [inference, storage, updating, mart, monitoring, decisions, performance];
  const loadPaths = ["GET /api/showcase/kafka", "GET /api/queues · GET /api/tickets?limit=8",
    "GET /api/demo/jobs · GET /api/showcase/evidence · GET /api/showcase/operations",
    "GET /api/demo/jobs · GET /api/showcase/mart",
    "GET /api/analytics · GET /api/showcase/kafka · GET /api/showcase/evidence · GET /api/showcase/operations",
    "GET /api/tickets?limit=100 · GET /api/showcase/evidence (if no reviews)", "GET /api/showcase/evidence"];
  window.showTicketTrace = ticketTrace;
  window.showModule = async (number, host) => {
    const section = el("div", undefined, "module-stack");
    const loading = note("Loading module…");
    loading.setAttribute("role", "status");
    host.replaceChildren(loading, section);
    section.setAttribute("aria-busy", "true");
    try {
      await modules[number - 1](section);
    } catch (error) {
      const retry = button("Try again", () => window.showModule(number, host));
      section.append(errorMessage(error), actions(described(retry, "Reload this module.", loadPaths[number - 1] || "Open #module-1")));
    } finally {
      loading.remove();
      section.removeAttribute("aria-busy");
    }
  };
})();
