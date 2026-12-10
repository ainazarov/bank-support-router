(() => {
  "use strict";

  const cases = [
    {title: "Missing card", text: "My card is missing", icon: "ticket", hint: "Follow a missing-card report to its support queue."},
    {title: "Pending transfer", text: "I had made a transfer but its still pending.", icon: "clock", hint: "See which intent the worker assigns to a delayed transfer."},
    {title: "Card acceptance", text: "What stores will take my credit card as payment?", icon: "route",
      hint: "Compare the prediction with the labeled intent and correct the queue.", correction: "card_acceptance"}
  ];
  const sessionKey = "dispatch.scenarios.v1";
  const replayDelay = 2000;
  let selected = -1;
  let runs = [];
  let updateView = () => {};
  let submissionPending = false;
  try {
    const saved = JSON.parse(sessionStorage.getItem(sessionKey));
    if (saved && Array.isArray(saved.runs)) {
      runs = cases.map((_, index) => {
        const r = saved.runs[index];
        return r && typeof r.id === "string" && typeof r.receivedAt === "string" ?
          {id: r.id, sentAt: r.sentAt, receivedAt: r.receivedAt, flow: r.flow} : null;
      });
      if (Number.isInteger(saved.selected) && (runs[saved.selected] || saved.selected === cases.length)) selected = saved.selected;
    }
  } catch { /* The page also works with in-memory receipts when browser storage is disabled. */ }

  function persist() {
    try {
      sessionStorage.setItem(sessionKey, JSON.stringify({selected,
        runs: runs.map(r => r?.id ? {id: r.id, sentAt: r.sentAt, receivedAt: r.receivedAt, flow: r.flow} : null)}));
    } catch { /* A receipt remains available in this page session. */ }
  }
  function path(run) { return "/api/tickets/" + encodeURIComponent(run.id); }
  function stamp(value) {
    if (typeof value === "string" && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|\+00:00)$/.test(value)) {
      return value.replace("T", " ").replace(/(?:Z|\+00:00)$/, " UTC");
    }
    const date = new Date(value);
    if (!value || Number.isNaN(date.getTime())) return "";
    return date.toISOString().replace("T", " ").replace("Z", " UTC");
  }
  function button(label, fn, kind = "secondary") {
    return action(label, kind, fn);
  }
  function caption(control, purpose, command) {
    return window.dispatchControls.commandCaption(control, purpose, command);
  }
  const steps = window.ticketPipeline.stages;

  async function submit(index) {
    if (submissionPending || runs[selected]?.saving) return;
    submissionPending = true;
    selected = index;
    const run = {sending: true, sentAt: new Date().toISOString(), flow: "parallel"};
    runs[index] = run;
    persist();
    updateView();
    try {
      const receipt = await submitTicket(cases[index].text, "scenario-" + index);
      run.id = receipt.id;
      run.receivedAt = new Date().toISOString();
      persist();
    } catch (error) {
      run.error = error.message + " Run this scenario again to retry the same submission.";
    } finally {
      run.sending = false;
      submissionPending = false;
      updateView();
    }
  }

  window.showScenarios = host => {
    const grid = node("div", "scenario-layout");
    const list = node("section", "scenario-picks");
    list.setAttribute("aria-label", "Ticket scenarios");
    const trace = node("section", "scenario-trace card");
    trace.setAttribute("aria-label", "Ticket pipeline");
    const backlog = node("aside", "scenario-backlog");
    backlog.setAttribute("aria-label", "Kafka consumer group lag");
    backlog.append(node("strong", "", "Kafka backlog"), node("span", "", "Checking the broker…"));
    grid.append(list, trace);
    const blueprint = node("details", "scenario-blueprint card");
    blueprint.open = new URLSearchParams(location.search).get("diagram") === "1";
    blueprint.append(node("summary", "", "Ticket pipeline diagram"));
    const reference = node("div");
    window.ticketPipeline.draw(reference, steps(null, null), null, null);
    reference.querySelector(".pipeline-caption").textContent = "Two consumer groups independently read the same Kafka record. PostgreSQL joins their rows by the original ticket ID.";
    blueprint.append(reference);
    host.replaceChildren(blueprint, grid);
    let epoch = 0, timer, replay = null, lastDraw = "";
    function clearTimer() { clearTimeout(timer); }
    function active() { return host.isConnected && updateView === activate; }
    async function checkBacklog() {
      if (!active()) return;
      try {
        const snapshot = await api("/api/showcase/kafka");
        if (!active()) return;
        backlog.replaceChildren(node("strong", "", "Kafka backlog"));
        for (const group of snapshot.groups) {
          const lag = group.available && Number.isInteger(group.lag) ? group.lag : "unavailable";
          backlog.append(node("span", "scenario-group-lag", group.role + " · " + lag));
        }
        backlog.append(node("small", "", "Uncommitted tickets on " + snapshot.topic +
          (snapshot.checked_at ? " · checked " + stamp(snapshot.checked_at) : "")));
      } catch {
        if (!active()) return;
        backlog.replaceChildren(node("strong", "", "Kafka backlog"), node("span", "", "Broker check unavailable."));
      }
      setTimeout(checkBacklog, 4000);
    }
    function focusPipelineOnMobile() {
      if (window.matchMedia("(max-width:650px)").matches) trace.scrollIntoView({block: "start"});
    }
    function select(index) {
      selected = index;
      persist();
      activate();
    }
    function cards() {
      const batch = window.batchScenario.card(selected === cases.length, submissionPending || Boolean(runs[selected]?.saving),
        () => { select(cases.length); focusPipelineOnMobile(); });
      list.replaceChildren(batch, ...cases.map((c, i) => {
        const r = runs[i];
        const box = node("article", "scenario-card" + (selected === i ? " is-selected" : ""));
        const heading = node("h2");
        heading.append(icon(c.icon), document.createTextNode(c.title));
        const quote = node("blockquote", "", "“" + c.text + "”");
        let control;
        if (r?.id) {
          control = button(selected === i ? "Viewing ticket" : "View this ticket", () => { select(i); focusPipelineOnMobile(); });
          control.disabled = selected === i || submissionPending || Boolean(runs[selected]?.saving);
          box.append(heading, quote, caption(control, "Open this scenario’s existing ticket.", "GET " + progressPath(r)));
        } else {
          control = button(r?.sending ? "Submitting…" : "Run scenario", () => { submit(i); focusPipelineOnMobile(); }, "primary");
          control.disabled = submissionPending || Boolean(runs[selected]?.saving);
          box.append(heading, quote, caption(control, c.hint, 'POST /api/tickets  ' + JSON.stringify({text: c.text})));
        }
        return box;
      }));
    }
    function draw(force = false) {
      if (!active()) return;
      const run = runs[selected];
      const ticket = replay ? replay.ticket : run?.ticket;
      const fingerprint = JSON.stringify([selected, run?.id, run?.error, run?.saving, run?.sending, ticket, replay?.cursor]);
      if (!force && lastDraw === fingerprint) return;
      lastDraw = fingerprint;
      const header = node("header", "scenario-trace-head");
      const top = node("div", "scenario-trace-top");
      const mode = node("span", "scenario-mode", replay ? "Recorded replay" : run?.error ? "Update paused" : run ? "Live ticket" : "Pipeline");
      mode.dataset.mode = replay ? "replay" : run?.error ? "paused" : run ? "live" : "idle";
      top.append(node("h2", "", "Ticket pipeline"), mode);
      header.append(top, node("p", "scenario-id", run?.id ? cases[selected].title + " · " + run.id :
        run?.sending ? "Submitting the selected message…" : "Run a scenario to follow one ticket through the service."));
      const flow = node("div", "scenario-live-tree");
      const records = steps(run, ticket);
      window.ticketPipeline.draw(flow, records, run, ticket, replay);
      trace.replaceChildren(header);
      if (!replay) trace.append(backlog);
      trace.append(flow);
      if (run?.error && !replay) {
        const err = node("p", "error", run.error);
        err.setAttribute("role", "alert");
        trace.append(err);
        if (!run.id) {
          const history = node("a", "text-link", "Open ticket history →");
          history.href = "#history";
          trace.append(history);
        }
      }
      if (!run?.id) return;
      const controls = node("div", "scenario-tools");
      if (replay) {
        const hasNext = replay.cursor < replay.indices.length - 1;
        if (hasNext) controls.append(button("Next recorded stage", advance));
        controls.append(button("Back to live", activate));
        trace.append(node("p", "scenario-note", hasNext ? "Replaying the diagram’s confirmed stages. The two Kafka consumers run independently." :
          "All confirmed stages have been shown. Pending stages are awaiting evidence."), controls);
        return;
      }
      if (ticket && records.filter(s => s.done || s.failed).length > 1) {
        controls.append(button("Replay recorded path", startReplay));
      }
      if (run.error || ticket?.status === "failed") {
        controls.append(caption(button("Refresh ticket", activate), "Read the same ticket again.", "GET " + progressPath(run)));
      }
      if (ticket?.status === "processed" && ticket.raw_saved !== false) {
        const review = node("div", "scenario-review");
        const candidates = [];
        if (!ticket.reviewed_intent) candidates.push(["Accept prediction", ticket.intent]);
        const correct = cases[selected].correction;
        if (correct && correct !== ticket.intent && correct !== ticket.reviewed_intent) candidates.push(["Correct to Card acceptance", correct]);
        for (const [label, intent] of candidates) {
          const b = button(label, () => saveReview(run, intent), intent === correct ? "primary" : "secondary");
          b.disabled = Boolean(run.saving);
          review.append(caption(b, intent === ticket.intent ? "Record the employee’s agreement." : "Assign this request to Cards.",
            "POST " + path(run) + "/review  " + JSON.stringify({intent})));
        }
        if (review.childNodes.length) trace.append(review);
      }
      if (ticket?.status === "processed" || ticket?.status === "failed") {
        const again = button("Run a new ticket", () => submit(selected));
        again.disabled = Boolean(run.saving) || submissionPending;
        controls.append(caption(again, "Create a separate ticket for this example.", "POST /api/tickets  " + JSON.stringify({text: cases[selected].text})));
      }
      if (controls.childNodes.length) trace.append(controls);
    }
    async function poll(run, token) {
      if (!active() || epoch !== token || replay) return;
      try {
        const ticket = await readAcceptedTicket(run);
        if (!active() || epoch !== token || replay) return;
        run.ticket = ticket;
        run.error = "";
        draw();
        if (ticket?.status !== "failed" || ticket?.raw_saved === false) {
          const delay = !ticket || ticket.status === "queued" || ticket.raw_saved === false ? 550 : ticket.reviewed_at ? 10000 : 4000;
          timer = setTimeout(() => poll(run, token), delay);
        }
      } catch (error) {
        if (!active() || epoch !== token) return;
        run.error = error.status === 503 ? "Ticket accepted. Waiting for PostgreSQL." : "Live update paused. " + error.message;
        draw();
        if (error.status === 503) timer = setTimeout(() => poll(run, token), 1400);
      }
    }
    async function saveReview(run, intent) {
      if (run.saving || replay) return;
      clearTimer();
      epoch++;
      run.saving = true;
      run.error = "";
      cards();
      draw();
      try {
        run.ticket = await api(path(run) + "/review", {intent});
      } catch (error) {
        run.error = "Review could not be confirmed. Refresh this ticket to check its saved review. " + error.message;
      } finally {
        run.saving = false;
        if (active()) {
          cards();
          draw();
          if (!run.error) activate();
        } else {
          updateView();
        }
      }
    }
    function advance() {
      clearTimer();
      if (!active() || !replay) return;
      if (replay.cursor < replay.indices.length - 1) replay.cursor++;
      draw();
      if (replay.cursor < replay.indices.length - 1) timer = setTimeout(advance, replayDelay);
    }
    function startReplay() {
      const run = runs[selected];
      if (!run?.ticket || run.saving) return;
      clearTimer();
      epoch++;
      const ticket = {...run.ticket};
      const records = steps(run, ticket);
      const indices = records.flatMap((step, i) => step.done || step.failed ? [i] : []);
      replay = {ticket, indices, cursor: 0};
      draw();
      if (indices.length > 1) timer = setTimeout(advance, replayDelay);
    }
    function activate() {
      if (!active()) return;
      clearTimer();
      replay = null;
      const token = ++epoch;
      lastDraw = "";
      cards();
      if (selected === cases.length) {
        window.batchScenario.mount(trace);
        return;
      }
      draw();
      const run = runs[selected];
      if (run?.id && !run.saving) poll(run, token);
    }
    updateView = activate;
    activate();
    checkBacklog();
  };
})();
