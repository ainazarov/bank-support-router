"""Exercise broker acknowledgement, PostgreSQL persistence, and routing independently.

Run docker compose build api, then python scripts/check_kafka_intake.py. The check
owns a fresh Compose project, binds an ephemeral port, and removes only its volumes.
"""

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import time
from uuid import uuid4

from check import CONSUMER_GROUPS, Client, MESSAGES, check


ROOT = Path(__file__).resolve().parents[1]


def wait_until(predicate):
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.3)
    raise TimeoutError(f"Timed out waiting for {predicate.__name__}")


def verify(compose):
    def sql(statement):
        return compose("exec", "-T", "postgres", "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
                       "-U", "router", "-d", "router", "-c", statement)

    def start(*services):
        compose("up", "-d", "--wait", "--no-build", *services)

    # Starting the API must not transitively start PostgreSQL, the writer or the model.
    start("api")
    port = compose("port", "api", "8000").rsplit(":", 1)[1]
    client = Client(f"http://127.0.0.1:{port}")
    running = set(compose("ps", "--services", "--status", "running").splitlines())
    check(not running.intersection({"postgres", "ticket-writer", "worker"}), "Unexpected intake dependencies")

    keys = [str(uuid4()) for _ in range(32)]
    split = len(keys) // 2

    def submit(index):
        return client.request("/api/tickets", {"text": MESSAGES[index % len(MESSAGES)]},
                              expected=202, headers={"Idempotency-Key": keys[index]})

    with ThreadPoolExecutor(max_workers=8) as pool:
        repeated = list(pool.map(submit, [0] * 16))
        receipts = list(pool.map(submit, range(split)))
    ids = {receipt["id"] for receipt in receipts}
    check(len(ids) == split and all(r["id"] == receipts[0]["id"] for r in repeated),
          "Each distinct submission needs one stable ticket ID")
    # Restart the accepting process to exercise persistence of its transport receipts.
    compose("restart", "api")
    port = compose("port", "api", "8000").rsplit(":", 1)[1]
    client = Client(f"http://127.0.0.1:{port}")
    def api_ready():
        try:
            return client.request("/health")["status"] == "ok"
        except (OSError, ValueError):
            return False
    wait_until(api_ready)
    check(submit(0)["id"] == receipts[0]["id"], "Retry after API restart changed the ticket ID")

    def progress(selected):
        return client.request("/api/demo/batch-progress", {"keys": selected})

    without_storage = progress(keys)
    check(without_storage["published"] == len(ids) and not without_storage["storage_available"]
          and without_storage["saved"] is None, "Batch must distinguish confirmed receipts from unavailable SQL")
    start("postgres")
    compose("run", "--rm", "--no-deps", "migrate")
    check(sql("SELECT count(*) FROM tickets") == "0", "Only the writer should create ticket rows")
    ticket_id = receipts[0]["id"]
    client.request(f"/api/tickets/{ticket_id}", expected=404)
    stages = progress(keys)
    check(stages["published"] == split and stages["saved"] == stages["routed"] == stages["joined"] == 0,
          "Acknowledged tickets missing from batch progress before persistence")

    start("worker")
    wait_until(lambda: progress(keys[:split])["routed"] == split)
    predictions_only = progress(keys[:split])
    check(predictions_only["joined"] == predictions_only["saved"] == 0 and
          {row["id"] for row in predictions_only["tickets"]} == ids and
          all(not row["raw_saved"] and row["queue"] for row in predictions_only["tickets"]),
          "The batch must show predictions for the accepted IDs while the writer is offline")
    check(sql("SELECT count(*) FROM tickets") == sql("SELECT count(*) FROM ticket_routes") == "0" and
          set(sql("SELECT ticket_id FROM ticket_predictions").splitlines()) == ids,
          "The classifier must write predictions before any raw rows exist")
    client.request(f"/api/tickets/{ticket_id}", expected=404)
    single = client.request(f"/api/demo/ticket-progress/{ticket_id}")
    check(single["status"] == "processed" and single["id"] == ticket_id and not single["raw_saved"],
          "Single-ticket progress must display a prediction while the writer is paused")

    # Reverse the outage. The new cohort can be stored but cannot have any prediction yet.
    compose("stop", "worker")
    start("ticket-writer")
    with ThreadPoolExecutor(max_workers=8) as pool:
        remaining_ids = {receipt["id"] for receipt in pool.map(submit, range(split, len(keys)))}
    wait_until(lambda: progress(keys)["saved"] == len(keys))
    raw_only = progress(keys[split:])
    check(raw_only["routed"] == raw_only["consumed"] == raw_only["joined"] == 0 and
          {row["id"] for row in raw_only["tickets"]} == remaining_ids and
          all(row["raw_saved"] and row["status"] == "queued" and row["intent"] is None
              for row in raw_only["tickets"]), "Writer-only batch should display original rows with no predictions")
    check(set(sql("SELECT id FROM ticket_routes WHERE status='queued' AND intent IS NULL").splitlines()) == remaining_ids
          and set(sql("SELECT ticket_id FROM ticket_predictions").splitlines()) == ids,
          "LEFT JOIN must include awaiting tickets before their prediction exists")
    raw_snapshot = sql("SELECT to_jsonb(t) FROM tickets t ORDER BY id")
    start("worker")
    wait_until(lambda: progress(keys)["joined"] == len(keys))
    stages = progress(keys)
    check(stages["failed"] == 0 and stages["routed"] == len(keys) and
          all(row["intent"] and row["queue"] for row in stages["tickets"]),
          "All requests must join to their prediction after both consumers resume")
    check(set(sql("SELECT id FROM ticket_routes WHERE status='processed'").splitlines()) == ids | remaining_ids,
          "Every returned UUID should have one joined result")

    # An unacknowledged Kafka publish cannot produce a success response.
    compose("stop", "kafka")
    unavailable = client.request("/api/tickets", {"text": MESSAGES[1]}, expected=503,
                                 headers={"Idempotency-Key": str(uuid4())})
    check("id" not in unavailable, "API returned a receipt while Kafka was unavailable")
    path = f"/api/tickets/{ticket_id}"
    reviewed = client.request(path + "/review", {"intent": "declined_cash_withdrawal"})
    check(reviewed["intent"] != reviewed["assigned_intent"], "Review must change the assigned intent")
    start("kafka")
    def groups():
        return {g["consumer_group"]: g for g in client.request("/api/showcase/kafka")["groups"]}
    def caught_up():
        current = groups()
        return set(current) == set(CONSUMER_GROUPS) and all(g["available"] and g["lag"] == 0 for g in current.values())
    wait_until(caught_up)
    stream = client.request("/api/showcase/kafka")
    end = groups()[CONSUMER_GROUPS[0]]["partitions"][0]["end_offset"]
    # The first concurrent submissions all used the same key. Republish the exact
    # original Kafka key and envelope, including its creation time and intake version.
    record = compose("exec", "-T", "-e", "KAFKA_HEAP_OPTS=-Xms32m -Xmx96m", "kafka",
                     "kafka-console-consumer", "--bootstrap-server", "kafka:9092", "--topic", stream["topic"],
                     "--partition", "0", "--offset", "earliest", "--max-messages", "1",
                     "--property", "print.key=true", "--property", "key.separator=|")
    key, value = record.split("|", 1)
    check(key == ticket_id == json.loads(value)["id"], "The replay must use the reviewed ticket's original event")
    compose("exec", "-T", "-e", "KAFKA_HEAP_OPTS=-Xms32m -Xmx96m", "kafka",
            "kafka-console-producer", "--bootstrap-server", "kafka:9092", "--topic", stream["topic"],
            "--property", "parse.key=true", "--property", "key.separator=|",
            stdin=record + "\n")
    def replay_committed():
        current = groups()
        return set(current) == set(CONSUMER_GROUPS) and all(
            g["available"] and g["lag"] == 0 and g["partitions"][0]["committed_offset"] > end for g in current.values())
    wait_until(replay_committed)
    check(client.request(path) == reviewed, "Replay overwrote the prediction or the employee review")
    check(sql("SELECT to_jsonb(t) FROM tickets t ORDER BY id") == raw_snapshot,
          "Routing or a human review changed the source ticket")
    check(int(sql("SELECT count(*) FROM ticket_predictions")) == len(keys)
          and sql("SELECT count(*) FROM ticket_reviews") == "1",
          "There must be one prediction per ticket and one independent reviewer decision")
    # A queued ticket from the former SQL-polling router may have aged out of Kafka.
    # Repeat the upgrade with the classifier down, then verify both republished events converge.
    compose("stop", "worker")
    old_id = uuid4()
    sql(f"INSERT INTO tickets(id,text,intake_version,stored_at) VALUES ('{old_id}','My card is missing',2,now())")
    for _ in range(2):
        compose("run", "--rm", "--no-deps", "migrate")
    start("worker")
    wait_until(lambda: sql(f"SELECT count(*) FROM ticket_routes WHERE id='{old_id}' AND status='processed'") == "1")
    wait_until(caught_up)
    check(int(sql("SELECT count(*) FROM tickets")) == int(sql("SELECT count(*) FROM ticket_predictions")) == len(keys) + 1
          and client.request(path) == reviewed, "Repeated migration changed previous tickets or reviews")
    example_raw = sorted(remaining_ids)[0]
    return {"accepted_with_postgres_offline": len(ids), "concurrent_retries_same_id": len(repeated),
            "predictions_while_writer_offline": split, "joined_while_writer_offline": 0,
            "queued_while_router_offline": len(remaining_ids), "predictions_for_queued_cohort": 0,
            "joined_after_consumers_resume": stages["joined"], "consumer_groups": CONSUMER_GROUPS,
            "kafka_unavailable_http_status": 503,
            "classifier_first": {"sample_ticket_id": ticket_id, "raw_rows": 0, "prediction_rows": split,
                                 "joined_rows": 0, "sample_model_version": single["model_version"]},
            "writer_first": {"sample_ticket_id": example_raw, "raw_rows": len(remaining_ids),
                             "prediction_rows": 0, "joined_rows_with_prediction": 0,
                             "sample_model_after_resume": client.request(f"/api/tickets/{example_raw}")["model_version"]},
            "replayed_ticket_retained_review": True, "raw_records_unchanged": True,
            "legacy_pending_recovered_after_two_migrations": True}


def main():
    project = f"dispatch-kafka-intake-{uuid4().hex}"
    env = {**os.environ, "API_PORT": "0"}

    def compose(*args, stdin=None):
        result = subprocess.run(["docker", "compose", "-p", project, *args], cwd=ROOT, env=env,
                                input=stdin, check=True, stdout=subprocess.PIPE, text=True, timeout=180)
        return result.stdout.strip()

    try:
        print(json.dumps(verify(compose), indent=2))
    finally:
        compose("down", "--volumes")


if __name__ == "__main__":
    main()
