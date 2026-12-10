(() => {
  "use strict";
  const groups = [
    ["Compose", [
      ["Start the project", "docker compose up -d --wait"],
      ["Rebuild images and start the project", "docker compose up --build -d --wait"],
      ["Show container status and port mappings", "docker compose ps"],
      ["Shut down the project (keep data)", "docker compose down"]
    ]],
    ["Ticket pipeline", [
      ["Check API health", "curl http://localhost:8095/health"],
      ["Inspect the last 30 worker log lines", "docker compose logs --tail 30 worker"],
      ["Describe the Kafka request topic", "docker compose exec -T kafka kafka-topics --bootstrap-server kafka:9092 --describe --topic ticket-requests"],
      ["Show originals with no matching prediction", "docker compose exec -T postgres psql -U router -d router -c \"SELECT id, stored_at FROM public.ticket_routes WHERE status='queued' ORDER BY stored_at LIMIT 30;\""],
      ["Join original messages to their predictions", 'docker compose exec -T postgres psql -U router -d router -c "SELECT t.id, t.text, p.intent, p.queue FROM public.tickets t LEFT JOIN public.ticket_predictions p ON p.ticket_id = t.id ORDER BY t.created_at DESC LIMIT 10;"'],
      ["Inspect ML router offsets and lag", "docker compose exec -T kafka kafka-consumer-groups --bootstrap-server kafka:9092 --describe --group bank-ticket-router-v1"],
      ["Pause the writer to see predictions arrive first", "docker compose pause ticket-writer"],
      ["Resume the writer to save originals and join them", "docker compose unpause ticket-writer"],
      ["Pause the ML router to see saved tickets awaiting predictions", "docker compose pause worker"],
      ["Resume the ML router to classify its Kafka backlog", "docker compose unpause worker"],
      ["Inspect ticket writer logs", "docker compose logs --tail 30 ticket-writer"],
      ["Inspect ticket writer offsets and lag", "docker compose exec -T kafka kafka-consumer-groups --bootstrap-server kafka:9092 --describe --group bank-ticket-writer-v1"],
      ["Count stored SQL records by processing state", 'docker compose exec -T postgres psql -U router -d router -c "SELECT status, count(*) FROM public.ticket_routes GROUP BY status ORDER BY status;"']
    ]],
    ["Hourly mart", [
      ["Rebuild and test the dbt mart", "docker compose exec -T dbt dbt build"],
      ["Run dbt tests against the current table", "docker compose exec -T dbt dbt test"],
      ["Inspect the newest ticket facts", 'docker compose exec -T postgres psql -U router -d router -c "SELECT ticket_id, status, predicted_queue, assigned_queue FROM analytics.ticket_routing_facts ORDER BY created_at DESC LIMIT 10;"'],
      ["Inspect the newest hourly queue totals", 'docker compose exec -T postgres psql -U router -d router -c "SELECT arrival_hour, queue, ticket_count FROM analytics.hourly_queue_performance ORDER BY arrival_hour DESC, queue LIMIT 10;"']
    ]],
    ["Model updates", [
      ["Trigger one manual model retraining run in Airflow", "docker compose exec -T airflow airflow dags trigger dispatch_retrain_model"],
      ["Train and publish a candidate with C = 10", "docker compose run --rm --no-deps trainer --c 10"],
      ["Restore the bundled classifier", "docker compose run --rm --no-deps trainer --restore-bundled"]
    ]],
    ["Verification", [
      ["Test each Kafka consumer independently on a temporary stack", "python scripts/check_kafka_intake.py"],
      ["Check ticket routing and benchmark 80 tickets with eight clients", "python scripts/check.py --url http://localhost:8095 --count 80 --concurrency 8"],
      ["Verify a live model update and rollback under traffic", "python scripts/check_live_update.py --url http://localhost:8095"]
    ]]
  ];

  async function copyCommand(code, button, status) {
    let copied = false;
    try {
      await navigator.clipboard.writeText(code.textContent);
      copied = true;
    } catch {
      const range = document.createRange();
      range.selectNodeContents(code);
      const selection = window.getSelection();
      selection.removeAllRanges();
      selection.addRange(range);
      copied = document.execCommand("copy");
      if (copied) selection.removeAllRanges();
    }
    button.textContent = copied ? "Copied" : "Copy";
    status.textContent = copied ? "Copied to clipboard." : "Command selected. Use your device’s copy action.";
  }

  window.showCommands = host => {
    if (host.hasChildNodes()) return;
    for (const [heading, commands] of groups) {
      const section = node("section", "command-group");
      section.append(node("h2", "", heading));
      for (const [purpose, command] of commands) {
        const row = node("div", "command-row");
        const text = node("div", "command-text");
        const code = node("code", "", command);
        text.append(node("h3", "", purpose), code);
        const status = node("span", "copy-status");
        status.setAttribute("role", "status");
        const button = action("Copy", "copy-button", () => copyCommand(code, button, status));
        button.setAttribute("aria-label", "Copy command: " + purpose);
        row.append(text, button, status);
        section.append(row);
      }
      host.append(section);
    }
  };
})();
