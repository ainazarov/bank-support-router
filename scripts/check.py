"""Exercise a running router over HTTP and measure a small concurrent workload."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
from math import ceil
from pathlib import Path
import time
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import UUID, uuid4


MESSAGES = (
    "My card is missing",
    "Why was my card payment declined?",
    "The cash machine gave me less money than I requested.",
    "My transfer is still pending.",
    "How can I order a spare card?",
    "Can I top up my account with a cheque?",
    "There is an error when I try to verify my identity.",
    "How much do you charge for exchanging currencies?",
)
POLL_SECONDS = 0.1


def check(condition, message):
    if not condition:
        raise ValueError(message)


class Client:
    def __init__(self, url):
        self.url = url.rstrip("/")

    def request(self, path, data=None, expected=200):
        body = json.dumps(data).encode() if data is not None else None
        request = Request(self.url + path, data=body, headers={"Content-Type": "application/json"})
        try:
            response = urlopen(request, timeout=15)
        except HTTPError as error:
            response = error
        with response:
            payload = response.read().decode()
            check(response.status == expected,
                  f"{request.get_method()} {path}: "
                  f"expected HTTP {expected}, received {response.status}: {payload[:200]}")
            if "application/json" in response.headers.get("Content-Type", ""):
                return json.loads(payload)
            return payload

    def route(self, text):
        start = time.perf_counter()
        ticket_id = str(UUID(self.request("/api/tickets", {"text": text}, expected=202)["id"]))
        path = f"/api/tickets/{ticket_id}"
        while time.perf_counter() - start < 60:
            ticket = self.request(path)
            if ticket["status"] == "processed":
                elapsed_ms = (time.perf_counter() - start) * 1000
                check(ticket["id"] == ticket_id and ticket["text"] == text,
                      f"Returned ticket differs from submission {ticket_id}")
                return ticket, elapsed_ms
            check(ticket["status"] == "queued", f"{ticket_id} entered state {ticket['status']}")
            time.sleep(POLL_SECONDS)
        raise TimeoutError(f"No prediction within 60 seconds for ticket {ticket_id}")


def validate_prediction(ticket, routing):
    top = ticket["intent"]
    alternatives = ticket["alternatives"]
    labels = [top] + [item["intent"] for item in alternatives]
    scores = [ticket["score"]] + [item["score"] for item in alternatives]
    check(len(labels) == len(set(labels)) == 3 and set(labels) <= routing.keys(),
          "The three predicted intents must be distinct and known")
    check(all(0 <= p <= 1 for p in scores) and scores == sorted(scores, reverse=True),
          "Prediction scores must be bounded and ordered")
    check(routing[top] == ticket["queue"] == ticket["assigned_queue"]
          and ticket["assigned_intent"] == top and ticket["model_version"],
          "Unreviewed ticket has an inconsistent route or missing model version")


def check_api(client):
    check(client.request("/health")["status"] == "ok", "Database health check failed")
    schema = client.request("/openapi.json")
    check("swagger-ui" in client.request("/docs").lower(), "Swagger UI missing")
    for path, method in (("/api/tickets", "post"), ("/api/tickets/{ticket_id}", "get"),
                         ("/api/tickets/{ticket_id}/review", "post"), ("/api/analytics", "get")):
        check(method in schema["paths"].get(path, {}), f"OpenAPI missing {method.upper()} {path}")
    mapping = client.request("/api/intents")["intents"]
    routing = {row["intent"]: row["queue"] for row in mapping}
    queues = set(client.request("/api/queues")["queues"])
    check(len(mapping) == len(routing) == 77 and len(queues) == 8 and set(routing.values()) == queues,
          "Routing policy must cover all intents and queues")
    client.request("/api/tickets", {"text": "   "}, expected=422)
    client.request("/api/tickets", {"text": "x" * 3001}, expected=422)
    client.request("/api/analytics?queue=unknown", expected=422)
    client.request(f"/api/tickets/{uuid4()}", expected=404)
    before = client.request("/api/analytics")
    observed = []
    # First confirm a ticket. Then simulate an agent clarifying that the decline was at an ATM.
    for text, predicted, reviewed in (
        (MESSAGES[0], "lost_or_stolen_card", "lost_or_stolen_card"),
        (MESSAGES[1], "declined_card_payment", "declined_cash_withdrawal"),
    ):
        ticket, _ = client.route(text)
        validate_prediction(ticket, routing)
        check(ticket["intent"] == predicted, "Model prediction differs on a known example")
        path = f"/api/tickets/{ticket['id']}"
        client.request(path + "/review", {"intent": "unknown"}, expected=422)
        response = client.request(path + "/review", {"intent": reviewed})
        check(client.request(path) == response and response["reviewed_at"], "Review was not persisted")
        check(response["intent"] == predicted and response["queue"] == routing[predicted]
              and response["reviewed_intent"] == response["assigned_intent"] == reviewed
              and response["assigned_queue"] == routing[reviewed], "Review changed the wrong route")
        if predicted != reviewed:
            check(response["assigned_queue"] != response["queue"], "Correction must move queues")
        query = urlencode({"queue": ticket["queue"], "limit": 250})
        history = client.request("/api/tickets?" + query)["tickets"]
        check(response in history and all(t["queue"] == ticket["queue"] for t in history),
              "Filtered history is missing the reviewed ticket or includes a different predicted queue")
        observed.append({"id": ticket["id"], "predicted_queue": ticket["queue"],
                         "assigned_queue": response["assigned_queue"]})
    after = client.request("/api/analytics")
    for field, increase in (("processed", 2), ("reviewed", 2), ("accepted", 1)):
        check(after[field] >= before[field] + increase, f"Analytics count {field} did not update")
    for field in ("by_queue", "by_intent"):
        check(sum(row["count"] for row in after[field]) == after["processed"], f"Inconsistent {field}")
    return routing, observed


def percentile(data, p):
    return round(sorted(data)[ceil(len(data) * p) - 1], 2)


def benchmark(client, count, concurrency, routing):
    def submit_one(index):
        ticket, elapsed_ms = client.route(MESSAGES[index % len(MESSAGES)])
        validate_prediction(ticket, routing)
        created = datetime.fromisoformat(ticket["created_at"])
        processed = datetime.fromisoformat(ticket["processed_at"])
        db_ms = (processed - created).total_seconds() * 1000
        check(db_ms >= 0, "processed_at predates created_at")
        return ticket["id"], elapsed_ms, db_ms

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        samples = list(pool.map(submit_one, range(count)))
    duration = time.perf_counter() - started
    ids, observed_ms, db_ms = zip(*samples)
    check(len(set(ids)) == count, "Submission IDs must be unique")
    return {
        "tickets": count, "concurrency": concurrency, "poll_interval_ms": POLL_SECONDS * 1000,
        "elapsed_seconds": round(duration, 3), "tickets_per_second": round(count / duration, 2),
        "client_submit_to_observed_p50_ms": percentile(observed_ms, .5),
        "client_submit_to_observed_p95_ms": percentile(observed_ms, .95),
        "db_created_to_processed_p50_ms": percentile(db_ms, .5),
        "db_created_to_processed_p95_ms": percentile(db_ms, .95),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8095")
    parser.add_argument("--count", type=int, default=40, help="Measured tickets after two functional checks")
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--output", type=Path, help="Also write the JSON report to this file")
    args = parser.parse_args()
    if min(args.count, args.concurrency) < 1:
        parser.error("--count and --concurrency must be positive")
    report = {"url": args.url, "started_utc": datetime.now(timezone.utc).isoformat(), "passed": False}
    client = Client(args.url)
    try:
        routing, report["reviews"] = check_api(client)
        report["benchmark"] = benchmark(client, args.count, min(args.count, args.concurrency), routing)
        report["passed"] = True
    except (OSError, ValueError, TypeError, KeyError) as error:
        report["failure"] = str(error)
    output = json.dumps(report, indent=2) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(output, encoding="utf-8")
    print(output, end="")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
