"""Publish a newly trained classifier under live traffic, then restore the bundled model.

Run on the Docker Compose host, starting with the bundled version and no other
publisher. Creates synthetic tickets. Requires Python 3.11+ and Docker Compose.
"""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
from threading import Event
import time
from uuid import uuid4

from check import CONSUMER_GROUPS, Client, MESSAGES, check


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def docker(*args, timeout=25):
    result = subprocess.run(["docker", *args], capture_output=True, text=True,
                            encoding="utf-8", errors="replace", timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"docker {' '.join(args)}: {(result.stderr or result.stdout)[-2000:]}")
    return result.stdout.strip()


def worker_state():
    worker_id = docker("compose", "ps", "-q", "worker")
    check(len(worker_id.splitlines()) == 1, "Start exactly one worker before running this check")
    info = json.loads(docker("inspect", worker_id))[0]
    check(info["State"]["Running"], "Worker is stopped")
    return {"id": info["Id"], "started_at": info["State"]["StartedAt"],
            "restart_count": info["RestartCount"]}


def run_trainer(name, *args, timeout):
    try:
        output = docker("compose", "run", "--rm", "--no-deps", "-T", "--name", name,
                        "trainer", *args, timeout=timeout)
    except (subprocess.TimeoutExpired, KeyboardInterrupt):
        # Terminate this run's trainer before rollback so a late publish cannot undo it.
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, timeout=20)
        raise
    return json.loads(output)


def route(client, message):
    started = utc_now()
    ticket, _ = client.route(message)
    return {"id": ticket["id"], "version": ticket["model_version"],
            "submitted_at": started, "observed_at": utc_now(), "processed_at": ticket["processed_at"]}


def traffic(client, lane, samples, stop, activated, candidate):
    for index in range(300):
        if stop.is_set():
            return
        sample = route(client, MESSAGES[(lane + index) % len(MESSAGES)])
        samples.append(sample)
        if sample["version"] == candidate:
            activated.set()
        stop.wait(0.15)
    raise TimeoutError("Reached the per-client ticket limit before publication finished")


def load_window(worker_id, since, candidate, ticket_ids):
    logs = docker("logs", "--since", since, worker_id)
    events = [json.loads(line) for line in logs.splitlines() if line.startswith("{")]
    activation = next((e for e in events if e["event"] == "model_activated"
                       and e.get("model_version") == candidate), None)
    check(activation is not None, "Worker did not log activation of the published artifact")
    starts = [e for e in events if e["event"] == "model_loading" and e.get("source") == "active"
              and e["timestamp"] <= activation["timestamp"]]
    check(starts, "Worker did not log loading of the published artifact")
    first, last = starts[-1]["timestamp"], activation["timestamp"]
    routed = [e for e in events if e["event"] == "ticket_routed" and e["ticket_id"] in ticket_ids
              and first <= e["timestamp"] <= last]
    return {"loading_at": first, "activated_at": last, "tickets_routed_in_load_window": len(routed),
            "sample_ticket_id": routed[0]["ticket_id"] if routed else None}


def publish_under_load(client, report, original, candidate, name, clients):
    stop, activated = Event(), Event()
    lanes = [[] for _ in range(clients)]
    with ThreadPoolExecutor(max_workers=len(lanes)) as pool:
        futures = [pool.submit(traffic, client, i, samples, stop, activated, candidate)
                   for i, samples in enumerate(lanes)]
        try:
            started = utc_now()
            clock = time.monotonic()
            receipt = run_trainer(name, "--version", candidate, "--c", "10", timeout=180)
            elapsed, finished = time.monotonic() - clock, utc_now()
            report["publication"] = {"started_at": started, "finished_at": finished, "trainer": receipt}
            check(receipt["model_version"] == candidate, "Unexpected version from the trainer")
            activated.wait(25)
        finally:
            stop.set()
        for future in futures:
            future.result()
    samples = [s for lane in lanes for s in lane]
    ids = {s["id"] for s in samples}
    check(len(samples) == len(ids), "Expected unique ticket IDs")
    versions = Counter(s["version"] for s in samples)
    check(versions.keys() == {original, candidate}, f"Unexpected persisted versions: {versions}")
    # Both bounds use the client's UTC clock. Each qualifying ticket was submitted AND observed
    # processed during publication. The worker's event clock is used separately for the load window.
    during = [s for s in samples if s["submitted_at"] >= started and s["observed_at"] <= finished]
    check(during, "No complete ticket observed during publication")
    report["traffic"] = {
        "clients": len(lanes), "processed": len(samples), "versions": dict(versions),
        "completed_within_publication": len(during),
        "completed_within_publication_per_second": round(len(during) / elapsed, 2),
        "evidence": [next(s for s in samples if s["version"] == v) for v in (original, candidate)],
    }
    report["load_window"] = load_window(report["worker_before"]["id"], started, candidate, ids)


def verify(client, report, clients):
    bundled = json.loads(Path("model/artifacts/metrics.json").read_text("utf-8"))["model_version"]
    before = report["worker_before"] = worker_state()
    active = "/var/lib/router-models/active.joblib"
    marker = docker("compose", "exec", "-T", "worker", "sh", "-c",
                    'if test -e "$1"; then echo active; else echo bundled; fi', "sh", active)
    check(marker == "bundled", "This check requires the bundled model. Restore it before starting.")
    baseline = report["baseline_ticket"] = route(client, MESSAGES[0])
    check(baseline["version"] == bundled, "Worker is still serving a different model")
    run_id = uuid4().hex[:12]
    candidate = report["candidate_version"] = f"banking77-livecheck-{run_id}"
    try:
        publish_under_load(client, report, bundled, candidate, "bank-router-fit-" + run_id, clients)
    finally:
        report["rollback"] = run_trainer("bank-router-restore-" + run_id, "--restore-bundled", timeout=45)
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline:
            restored = route(client, MESSAGES[0])
            if restored["version"] == bundled:
                report["restored_ticket"] = restored
                break
            time.sleep(0.2)
        check("restored_ticket" in report, "Bundled version was not observed after rollback")
        after = report["worker_after"] = worker_state()
        check(after == before, "Worker container or process restarted during verification")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8095")
    parser.add_argument("--clients", type=int, default=4, help="Concurrent clients submitting and polling tickets")
    parser.add_argument("--output", type=Path, help="Also write the JSON report to this file")
    args = parser.parse_args()
    if args.clients < 1:
        parser.error("--clients must be positive")
    report = {"url": args.url, "ingress": "kafka-first", "consumer_groups": CONSUMER_GROUPS,
              "started_at": utc_now(), "passed": False}
    try:
        verify(Client(args.url), report, args.clients)
        report["passed"] = True
    except (OSError, ValueError, RuntimeError, KeyError, subprocess.SubprocessError) as exc:
        report["failure"] = str(exc)
    report["finished_at"] = utc_now()
    result = json.dumps(report, indent=2) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(result, encoding="utf-8")
    print(result, end="")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
