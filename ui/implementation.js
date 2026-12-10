(() => {
  "use strict";

  const sourceRoot = "/api/showcase/file/";
  const implementations = [
    ["Routing a Kafka ticket", "FastAPI publishes the full ticket to ticket-requests. The ticket writer inserts it into PostgreSQL and commits the Kafka offset. A separate consumer group reads the same Kafka record, classifies the text and records the intent, team, score and model version in ticket_predictions.", "Ticket writer", "app/ticket_writer.py"],
    ["Ticket persistence", "The writer inserts the original message in tickets. The ML router inserts into ticket_predictions. The employee’s decision goes in ticket_reviews. The ticket_routes view joins them by ticket ID and includes submissions still awaiting routing.", "Submission and history", "app/api.py"],
    ["Background model loader", "The trainer atomically replaces the model file. The worker validates its labels and probabilities before activating it. Each ticket finishes with the version that started its prediction.", "Trainer and publisher", "model/publish.py"],
    ["Hourly aggregation", "dbt builds ticket_routing_facts from the live join. hourly_queue_performance groups those facts by arrival hour and predicted queue, incorporating late reviews on the next build. The SQL test checks that agreements ≤ reviews ≤ routed tickets.", "Data-quality test", "etl/tests/valid_queue_metrics.sql"],
    ["Grafana’s agreement query", "The numerator counts reviewed tickets whose final intent matches the model. The denominator counts all reviewed tickets in the selected time range. An empty denominator leaves the rate undefined.", "Dashboard provisioning", "monitoring/provisioning/dashboards/router.yml"],
    ["Review transaction", "A bank support employee can confirm or correct a processed ticket. The API validates the intent, writes the decision to ticket_reviews and returns the assigned support queue. The original inference remains available for evaluation.", "Intent-to-queue mapping", "app/taxonomy.py"],
    ["End-to-end timing", "Concurrent clients submit tickets and poll until the worker has saved the result. The benchmark records the time each client waits and the time between submitting the ticket and saving its prediction.", "Model evaluation", "model/README.md"]
  ];

  window.showImplementation = async (number, host) => {
    const [title, explanation, related, relatedPath] = implementations[number - 1];
    const panel = node("section", "module-panel");
    const status = node("p", "module-meta", "Loading source…");
    panel.append(node("h2", "", title), node("p", "", explanation), status);
    host.replaceChildren(panel);
    try {
      const {code, path} = await api("/api/showcase/source/" + number);
      const pre = node("pre", "module-code");
      pre.tabIndex = 0;
      pre.setAttribute("aria-label", path);
      pre.append(node("code", "", code));
      const links = node("div", "module-actions");
      for (const [label, file] of [["Full source ↗", path], [related + " ↗", relatedPath]]) {
        const link = node("a", "text-link", label);
        link.href = sourceRoot + file;
        link.target = "_blank";
        link.rel = "noopener";
        links.append(link);
      }
      const slide = node("a", "text-link", "Presentation slide ↗");
      slide.href = "/presentation/view?page=" + (number + 2);
      slide.target = "_blank";
      slide.rel = "noopener";
      links.append(slide);
      status.textContent = path;
      panel.append(pre, links);
    } catch (error) {
      status.className = "error";
      status.textContent = error.message;
      panel.append(action("Try again", "secondary", () => window.showImplementation(number, host)));
    }
  };
})();
