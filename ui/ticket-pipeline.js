(() => {
  "use strict";

  function stages(run, ticket) {
    const saved = Boolean(ticket?.raw_saved || ticket?.stored_at);
    const routed = ticket?.status === "processed";
    const failed = ticket?.status === "failed";
    const predicted = routed || failed;
    const reviewed = Boolean(ticket?.reviewed_at);
    const legacy = ticket?.intake_version ? ticket.intake_version < 3 : run?.id && run.flow !== "parallel";
    const finalTeam = ticket?.assigned_queue || ticket?.queue;
    const review = {key:"review", label:"Employee review", table:"ticket_reviews", detail:reviewed ?
      human(ticket.reviewed_intent) + " → " + finalTeam : "Ready for review", done:reviewed, time:ticket?.reviewed_at};
    if (legacy) return [
      {key:"sql", label:"PostgreSQL", detail:"Stored ticket · earlier intake flow", done:saved, time:ticket?.stored_at},
      {key:"assigned", label:"Routing result", detail:routed ? human(ticket.intent) + " → " + ticket.queue :
        failed ? "Routing failed" : "Awaiting routing", done:routed, failed, time:ticket?.processed_at},
      ...(routed ? [review] : [])
    ];
    const acknowledged = Boolean(run?.receivedAt || ticket?.accepted_at);
    const recorded = acknowledged || Boolean(ticket?.broker_timestamp) || saved || predicted;
    return [
      {key:"submit", label:"Customer", detail:"Submit ticket", done:Boolean(run?.sentAt) || recorded, time:run?.sentAt},
      {key:"api", label:"FastAPI", detail:"Create UUID · publish text and ID", done:recorded},
      {key:"kafka", label:"Kafka", detail:"ticket-requests · full ticket", done:recorded, time:ticket?.broker_timestamp},
      {key:"receipt", label:"Receipt", detail:run?.receivedAt ? "HTTP 202 · same ID" : ticket?.accepted_at ? "Acknowledgement recorded" : "Return ID after broker ACK",
        done:acknowledged, time:run?.receivedAt || ticket?.accepted_at},
      {key:"writer", label:"Ticket writer", detail:"Consume original text", done:saved},
      {key:"model", label:"ML router", detail:routed ? human(ticket.intent) : failed ? "Classification failed" : "Consume text · predict intent",
        done:predicted, failed, time:ticket?.consumed_at},
      {key:"sql", label:"Original", table:"public.tickets", detail:"Save with ticket ID", done:saved, time:ticket?.stored_at},
      {key:"assigned", label:"Prediction", table:"public.ticket_predictions", detail:routed ? ticket.queue : failed ? "Failure recorded" : "Save with same ID",
        done:predicted, failed, time:ticket?.processed_at},
      {key:"joined", label:"LEFT JOIN", table:"public.ticket_routes", detail:saved && routed ? "Assigned to " + ticket.queue :
        failed && saved ? "Original + failed prediction" : saved ? "Original visible · awaiting routing" : predicted ? "Waiting for original" : "Match by ticket ID", done:saved && predicted},
      ...(reviewed || (saved && routed) ? [review] : [])

    ];
  }
  function draw(host, records, run, ticket, replay) {
    const tree = node("ol", "pipeline-tree" + (records[0].key === "sql" ? " is-legacy" : ""));
    tree.setAttribute("aria-label", "Ticket processing stages");
    const revealed = replay ? new Set(replay.indices.slice(0, replay.cursor + 1)) : null;
    const status = (step, index) => revealed && !revealed.has(index) ? "later" :
      step.failed ? "failed" : step.done ? "done" : "pending";
    const keys = new Map(records.map((s, i) => [s.key, status(s, i)]));
    const parent = {api:"submit", kafka:"api", receipt:"kafka", writer:"kafka", sql:"writer", model:"kafka", assigned:"model", review:"joined"};
    for (const [i, step] of records.entries()) {
      const row = node("li", "pipeline-node");
      row.dataset.step = step.key;
      const state = status(step, i);
      row.dataset.state = state;
      if (run && state === "pending" && (keys.get(parent[step.key]) === "done" ||
          (step.key === "joined" && (keys.get("assigned") === "done" || keys.get("sql") === "done"))) &&
          !(step.key === "receipt" && !run.sentAt && ticket?.stored_at)) row.classList.add("pipeline-next");
      if (replay && i === replay.indices[replay.cursor]) row.classList.add("pipeline-highlight");
      const heading = node("strong", "", step.label);
      const mark = node("span", "pipeline-dot");
      mark.setAttribute("aria-label", {done:"Confirmed",failed:"Failed",pending:"Pending",later:"Later in replay"}[state]);
      heading.prepend(mark);
      let detail = step.detail;
      if (state === "later") detail = "Later in replay";
      row.append(heading);
      if (step.table) {
        const name = node("code", "pipeline-table");
        const parts = step.table.split(".");
        if (parts.length === 2) name.append(parts[0] + ".", node("wbr"));
        name.append(parts.at(-1));
        row.append(name);
      }
      row.append(node("small", "", detail));
      const id = run?.id || ticket?.id;
      if (id && (step.done || step.failed) && state !== "later" && ["api","sql","assigned","joined"].includes(step.key)) {
        const shortId = node("code", "pipeline-table", "ID " + id.slice(0, 8) + "…");
        shortId.title = id;
        row.append(shortId);
      }
      if (step.time && state !== "later") {
        const iso = new Date(step.time).toISOString();
        const time = node("time", "", iso.slice(11, 23) + " UTC");
        time.dateTime = iso;
        row.title = iso;
        row.append(time);
      }
      tree.append(row);
    }
    const label = run?.error ? run.error : ticket?.raw_saved === false ? "Model outcome saved · waiting for original" : ticket?.status === "failed" ? "Routing failed" :
      ticket?.reviewed_at ? "Reviewed · " + (ticket.assigned_queue || ticket.queue) :
      ticket?.status === "processed" ? "Routed · " + ticket.queue : ticket?.stored_at ? "Awaiting routing" :
      run?.id ? "Kafka acknowledged · waiting for consumers" : run?.sentAt ? "Waiting for Kafka acknowledgement" : "Submit a ticket to follow its progress.";
    const headline = node("div", "pipeline-caption", label);
    headline.setAttribute("role", "status");
    host.replaceChildren(headline, tree);
    if (ticket?.intake_version < 3) headline.append(node("small", "", "Earlier intake flow"));
    if ((run?.id || ticket?.id) && !replay) headline.append(node("small", "", run?.id || ticket.id));
  }
  window.ticketPipeline = {stages, draw};
})();
