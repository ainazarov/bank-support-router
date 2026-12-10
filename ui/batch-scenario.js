(() => {
  "use strict";

  const size = 100;
  const poolPath = "/ui/data/batch-tickets.json";
  const progressPath = "/api/demo/batch-progress";
  const savedKey = "dispatch.scenarios.batch.kafka-v2";
  const stages = [
    ["published", "Accepted by Kafka", "FastAPI sends the full ticket to ticket-requests. Each broker acknowledgement allows the API to return a ticket ID."],
    ["saved", "Writer · originals saved", "The writer consumes the full ticket and inserts its ID and text into public.tickets."],
    ["routed", "ML router · successful predictions", "A separate Kafka group classifies the same message and inserts its intent and team into public.ticket_predictions."],
    ["joined", "Joined by ticket ID", "Both the original and the model outcome are present. The live LEFT JOIN also shows originals still awaiting predictions."]
  ];
  let batch;
  try {
    const saved = JSON.parse(sessionStorage.getItem(savedKey));
    if (Array.isArray(saved) && saved.length === size &&
        saved.every(t => typeof t?.key === "string" && typeof t.text === "string") &&
        new Set(saved.map(t => t.key)).size === size) batch = saved;
  } catch { /* No prior selection in this tab. */ }

  let snapshot, working = false, drawing = false, error = "";
  let updateCard = () => {}, updateTrace = () => {};
  const done = () => snapshot?.joined === size;
  function display() { updateCard(); updateTrace(); }

  async function start() {
    if (working || drawing || (batch && !done())) return;
    drawing = true;
    error = "";
    display();
    try {
      const pool = await api(poolPath);
      if (!Array.isArray(pool) || pool.length !== 1000 || new Set(pool).size !== 1000) {
        throw new Error("The scenario requires 1,000 distinct prepared ticket texts.");
      }
      // Partial Fisher-Yates draw. Each text appears at most once in this batch.
      const sample = [];
      for (let i = 0; i < size; i++) {
        const index = i + Math.floor(Math.random() * (pool.length - i));
        [pool[i], pool[index]] = [pool[index], pool[i]];
        sample.push({key: submissionKey(), text: pool[i]});
      }
      // Persist keys before the first POST so a reload can recover an ambiguous receipt.
      sessionStorage.setItem(savedKey, JSON.stringify(sample));
      batch = sample;
      snapshot = null;
    } catch (e) {
      error = "Could not start this batch. " + e.message;
      return;
    } finally {
      drawing = false;
      display();
    }
    sendAndTrack();
  }

  async function sendAndTrack() {
    if (!batch || done() || working || drawing) return;
    working = true;
    error = "";
    const keys = batch.map(t => t.key);
    const accepted = new Set(batch.filter(t => t.acceptedAt).map(t => t.key));
    async function readProgress() {
      snapshot = await api(progressPath, {keys});
      for (const key of snapshot.acknowledged_keys) accepted.add(key);
      display();
    }
    try {
      await readProgress();
      while (!done()) {
        const wave = batch.filter(t => !accepted.has(t.key)).slice(0, 4);
        const outcomes = await Promise.allSettled(wave.map(async t => {
          const receipt = await api("/api/tickets", {text: t.text}, {"Idempotency-Key": t.key});
          t.id = receipt.id;
          t.acceptedAt = receipt.accepted_at;
          sessionStorage.setItem(savedKey, JSON.stringify(batch));
          accepted.add(t.key);
        }));
        // Read immediately after intake so a fast router's pending work is visible.
        await readProgress();
        const issue = outcomes.find(result => result.status === "rejected");
        if (issue) throw issue.reason;
        if (!done()) await new Promise(resolve => setTimeout(resolve, wave.length ? 400 : 800));
      }
    } catch (e) {
      error = "Batch progress paused. " + e.message;
    } finally {
      working = false;
      display();
    }
  }

  function caption(control, description, command) {
    return window.dispatchControls.commandCaption(control, description, command);
  }

  function card(selected, disabled, open) {
    const box = node("article", "scenario-card batch-scenario-card" + (selected ? " is-selected" : ""));
    const heading = node("h2");
    heading.append(icon("scenarios"), document.createTextNode("Batch of 100 tickets"));
    const button = action("", "primary", () => {
      if (!batch) start();
      open();
    });
    const controls = caption(button, "", "");
    updateCard = () => {
      const view = Boolean(batch);
      button.textContent = drawing ? "Sampling…" : view ? selected ? "Viewing batch" : "View batch" : "Run batch of 100";
      button.disabled = disabled || drawing || (view && selected);
      controls.querySelector("code").textContent = view ? "POST /api/demo/batch-progress" : "100 × POST /api/tickets";
      controls.querySelector(".control-caption").textContent = view ?
        "See the saved stages and queue assignments for this sample." :
        "Draw 100 different messages from 1,000 prepared Banking77 examples and follow their routes.";
    };
    updateCard();
    box.append(heading, controls);
    if (batch && !error) sendAndTrack();
    return box;
  }

  function mount(host) {
    const panel = node("div", "batch-trace");
    const head = node("header", "scenario-trace-head");
    const top = node("div", "scenario-trace-top");
    const mode = node("span", "scenario-mode");
    top.append(node("h2", "", "Batch pipeline"), mode);
    const summary = node("p", "scenario-id");
    head.append(top, summary);

    const notice = node("p", "batch-notice");
    notice.setAttribute("role", "status");
    const flow = node("ol", "scenario-path batch-stages");
    const bars = stages.map(([key, title, description]) => {
      const row = node("li", "batch-stage");
      row.dataset.batchStage = key;
      const label = node("strong", "", title);
      const count = node("span", "batch-count");
      const line = node("div", "batch-stage-heading");
      line.append(label, count);
      const progress = node("progress");
      progress.max = size;
      progress.value = 0;
      progress.setAttribute("aria-label", title);
      row.append(line, progress, node("small", "", description));
      flow.append(row);
      return {key, progress, count};
    });
    const queues = node("div", "batch-queues");
    const actions = node("div", "scenario-tools");
    const again = caption(action("Sample next 100", "primary", start),
      "Create another random batch of 100 tickets.", "100 × POST /api/tickets");
    const retry = caption(action("Resume this batch", "secondary", sendAndTrack),
      "Check saved tickets, then continue with the same submission keys.", "POST /api/demo/batch-progress · POST /api/tickets");
    actions.append(again, retry);

    const sample = node("details", "batch-samples");
    sample.open = true;
    sample.append(node("summary", "", "Sampled tickets"));
    const scroll = node("div", "batch-scroll");
    scroll.tabIndex = 0;
    scroll.setAttribute("role", "region");
    scroll.setAttribute("aria-label", "100 sampled tickets and their routes");
    const table = node("table");
    const thead = table.createTHead().insertRow();
    for (const label of ["Ticket text", "Routing status"]) {
      const th = node("th", "", label);
      th.scope = "col";
      thead.append(th);
    }
    const tbody = table.createTBody();
    scroll.append(table);
    sample.append(scroll);
    panel.append(head, notice, flow, queues, actions, sample);
    host.replaceChildren(panel);
    let rowsFor, cells = [];

    updateTrace = () => {
      if (!panel.isConnected) return;
      const completed = done();
      mode.textContent = error ? "Paused" : completed ? "Finished" : batch ? "Live batch" : "Sample";
      mode.dataset.mode = error ? "paused" : batch ? "live" : "idle";
      const acknowledged = new Set([...(snapshot?.acknowledged_keys || []), ...(batch || []).filter(t => t.acceptedAt).map(t => t.key)]);
      const seen = snapshot?.saved ?? 0;
      const routed = snapshot?.routed ?? 0;
      const failed = snapshot?.failed ?? 0;
      summary.textContent = batch && !snapshot ? "Checking this batch in PostgreSQL…" :
        batch ? routed + " of " + size + " routed" + (failed ? " · " + failed + " failed" : "") :
        "Select a random sample of 100 prepared tickets.";
      notice.textContent = error || (drawing ? "Selecting a new sample…" : !batch ? "" : completed ?
        "Both branches finished. Open Ticket history to review successful predictions." :
        snapshot?.storage_available === false ? "Kafka intake is available. Waiting for PostgreSQL to report storage and routing progress." :
        acknowledged.size < size ? "Sending four tickets at a time so you can follow the live counts." :
        seen < size ? "Kafka accepted all 100. The writer and ML router are processing their own copies." :
        "All tickets are saved. Waiting for the remaining routing results.");
      notice.hidden = !notice.textContent;
      notice.classList.toggle("error", Boolean(error));
      for (const {key, progress, count} of bars) {
        if (batch && (!snapshot || (snapshot.storage_available === false && key !== "published"))) {
          progress.removeAttribute("value");
          count.textContent = snapshot?.storage_available === false ? "Unavailable" : "Checking…";
        } else {
          progress.value = key === "published" ? acknowledged.size : (snapshot?.[key] ?? 0);
          count.textContent = progress.value + " / " + size;
        }
      }
      const rows = new Map((snapshot?.tickets || []).map(t => [t.key, t]));
      const byTeam = new Map();
      for (const t of rows.values()) {
        if (t.status === "processed" && t.queue) byTeam.set(t.queue, (byTeam.get(t.queue) || 0) + 1);
      }
      queues.hidden = !byTeam.size;
      queues.replaceChildren(node("strong", "", "Assigned teams"), ...[...byTeam].sort((a,b) => b[1] - a[1] || a[0].localeCompare(b[0]))
        .map(([team, count]) => node("span", "", team + " · " + count)));
      again.hidden = !completed;
      again.querySelector("button").disabled = working || drawing;
      retry.hidden = !(error && batch && !completed);
      actions.hidden = again.hidden && retry.hidden;
      sample.hidden = !batch;
      if (batch !== rowsFor) {
        rowsFor = batch;
        tbody.replaceChildren();
        cells = (batch || []).map(t => {
          const row = tbody.insertRow();
          row.insertCell().textContent = t.text;
          return row.insertCell();
        });
        scroll.scrollTop = 0;
      }
      (batch || []).forEach((t, i) => {
        const saved = rows.get(t.key);
        const status = !saved ? (acknowledged.has(t.key) ? "Kafka acknowledged · awaiting consumers" : "Waiting to submit") :
          saved.status === "queued" ? "Original saved · awaiting model" :
          (saved.status === "failed" ? "Routing failed" : saved.queue) + (saved.raw_saved ? " · joined" : " · awaiting original");
        const cell = cells[i];
        if (cell.textContent !== status) {
          cell.textContent = status;
          cell.dataset.status = saved?.status || "waiting";
          if (saved?.intent) cell.title = human(saved.intent);
        }
      });
    };
    display();
    if (!error) sendAndTrack();
  }

  window.batchScenario = {card, mount};
})();
