"""Readiness of the deployed components and provenance of the classifier and data."""

from concurrent.futures import ThreadPoolExecutor
from base64 import b64encode
import csv
from datetime import datetime, timezone
from functools import lru_cache
import json
import os
from pathlib import Path
from urllib.request import ProxyHandler, Request, build_opener

from confluent_kafka.admin import AdminClient
from fastapi import APIRouter
import psycopg

from app.common import BROKER, TOPIC
from app.demo_jobs import STORE

router = APIRouter(prefix="/api/demo", tags=["Demo controls"])
ROOT = Path(__file__).resolve().parents[1]
NAMES = {"api": "FastAPI", "postgres": "PostgreSQL", "ticket-writer": "Ticket writer", "kafka": "Kafka", "worker": "Scoring worker",
         "dbt": "dbt", "model-jobs": "Model jobs", "grafana": "Grafana", "airflow": "Airflow"}


def json_file(path):
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def service(key, state, detail, observed_at):
    return {"id": key, "name": NAMES[key], "state": state, "detail": detail, "observed_at": observed_at}


def heartbeat(key, directory, filename, checked_at):
    record = json_file(directory / filename)
    stamp = record.get("observed_at")
    try:
        age = (checked_at - datetime.fromisoformat(stamp)).total_seconds()
        fresh = -1 <= age <= 8
    except (TypeError, ValueError):
        fresh = False
        stamp = None
    if not fresh:
        last_model = record.get("model", {}) if key == "worker" and stamp else {}
        return service(key, "unavailable", "No heartbeat in the last 8 seconds.", stamp), last_model
    if key == "worker":
        model = record.get("model") or {}
        ready = record.get("ready") and bool(model.get("version"))
        detail = "Classifier loaded. Reading full tickets from Kafka and writing predictions to PostgreSQL." if ready else "Router is waiting for Kafka, PostgreSQL or the classifier."
        return service(key, "ready" if ready else "unavailable", detail, stamp), model
    if key == "ticket-writer":
        ready = record.get("ready")
        detail = "Reading full tickets from Kafka and saving them to PostgreSQL." if ready else "Writer is waiting for storage or Kafka."
        return service(key, "ready" if ready else "unavailable", detail, stamp), record
    activity = record.get("activity", "unknown")
    if record.get("ready"):
        return service(key, "ready", f"Runner heartbeat · {activity}.", stamp), record
    if activity == "dbt-build":
        return service(key, "starting", "Building ticket facts and the hourly mart.", stamp), record
    return service(key, "starting", "Runner accepting jobs; waiting for a successful dbt build.", stamp), record


def postgres():
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=2,
                         options="-c statement_timeout=1000 -c lock_timeout=800") as db:
        db.execute("SELECT status, reviewed_at, reviewed_intent FROM public.ticket_routes LIMIT 1").fetchall()
    return "The live join can read submissions, predictions and reviews."


@lru_cache(maxsize=1)
def kafka_admin():
    return AdminClient({"bootstrap.servers": BROKER, "socket.timeout.ms": 1500})


def kafka():
    topic = kafka_admin().list_topics(timeout=1.5).topics.get(TOPIC)
    if topic is None or topic.error or not topic.partitions or any(p.leader < 0 for p in topic.partitions.values()):
        raise ValueError("Topic unavailable")
    return f"{TOPIC} · {len(topic.partitions)} partition(s) with a leader."


def grafana():
    opener = build_opener(ProxyHandler({}))
    with opener.open("http://grafana:3000/api/health", timeout=1.5) as response:
        if json.loads(response.read(8192)).get("database") != "ok":
            raise ValueError("Database unavailable")
    return "Grafana health endpoint reports database OK."


def airflow():
    opener = build_opener(ProxyHandler({}))
    with opener.open("http://airflow:8080/health", timeout=1.5) as response:
        health = json.loads(response.read(8192))
    if not all(health.get(key, {}).get("status") == "healthy" for key in ("metadatabase", "scheduler")):
        raise ValueError("Airflow metadata database or scheduler unavailable")
    return "Webserver reachable; metadata database and scheduler healthy."


def airflow_schedule():
    dag_id = "dispatch_refresh_queue_mart"
    schedule = {"dag_id": dag_id, "available": False, "cron": "*/5 * * * *", "timezone": "UTC",
                "next_scheduled_at": None, "is_paused": None, "last_run": None}
    opener = build_opener(ProxyHandler({}))
    password = os.getenv("AIRFLOW_DEMO_PASSWORD", "dispatch-demo")
    token = b64encode(("dispatch:" + password).encode()).decode("ascii")

    def read(suffix):
        request = Request("http://airflow:8080/api/v1/dags/" + dag_id + suffix,
                          headers={"Authorization": "Basic " + token})
        with opener.open(request, timeout=1.5) as response:
            return json.loads(response.read(32768))

    try:
        dag = read("")
        runs = read("/dagRuns?order_by=-start_date&limit=1")["dag_runs"]
        schedule.update(available=True, is_paused=dag["is_paused"],
                        next_scheduled_at=None if dag["is_paused"] else dag.get("next_dagrun_create_after"))
        if runs:
            last = runs[0]
            schedule["last_run"] = {"id": last["dag_run_id"], "state": last["state"], "run_type": last["run_type"],
                                    "started_at": last["start_date"], "finished_at": last["end_date"]}
    except (OSError, ValueError, KeyError):
        pass  # Webserver may be starting or the scheduler may still be parsing the DAG.
    return schedule


def probe(key, command, stamp):
    try:
        return service(key, "ready", command(), stamp)
    except Exception:
        return service(key, "unavailable", f"{NAMES[key]} readiness check failed.", stamp)


@lru_cache(maxsize=4)
def scan_csv(path, size, mtime_ns):
    with path.open(encoding="utf-8", newline="") as file:
        rows = csv.DictReader(file)
        if not {"text", "category"} <= set(rows.fieldnames or []):
            raise ValueError("Unexpected dataset columns")
        labels = set()
        count = 0
        for row in rows:
            labels.add(row["category"])
            count += 1
    return {"available": True, "rows": count, "bytes": size, "labels": len(labels)}


def split(name):
    path = ROOT / "model/data" / f"{name}.csv"
    try:
        stat = path.stat()
        return {"name": name, **scan_csv(path, stat.st_size, stat.st_mtime_ns)}
    except (OSError, ValueError, csv.Error):
        return {"name": name, "available": False, "rows": None, "bytes": None, "labels": None}


def completed_run(model, worker_ready):
    version = model.get("version")
    metrics = json_file(ROOT / "model/artifacts/metrics.json")
    selection = "serving" if worker_ready else "last_reported"
    if not version:
        selection = "bundled_fallback"
    if not version or version == metrics.get("model_version"):
        source, version, evidence = "bundled", metrics.get("model_version"), metrics
    else:
        source, evidence = "active", model.get("training") or {}
    train, test = evidence.get("train_examples"), evidence.get("test_examples")
    if version and isinstance(train, int) and isinstance(test, int):
        return {"source": source, "selection": selection, "model_version": version,
                "train_rows": train, "test_rows": test}
    return None


def modules(services, splits, checked_at):
    modules = []
    live = [
        ("Messaging and inference", ["api", "postgres", "ticket-writer", "kafka", "worker"]),
        ("Ticket storage", ["postgres"]),
        ("Model updates", ["worker", "model-jobs"]),
        ("Hourly mart", ["dbt", "postgres"]),
        ("Monitoring", ["grafana", "postgres"]),
        ("Review workflow", ["api", "postgres"]),
    ]
    for index, (name, dependencies) in enumerate(live, 1):
        checks = [services[k] for k in dependencies]
        state = next((state for state in ("unavailable", "starting") if any(c["state"] == state for c in checks)), "ready")
        detail = ", ".join(c["name"] + " " + c["state"] for c in checks)
        if index == 3 and not all(item["available"] for item in splits):
            state, detail = "unavailable", detail + "; training data unavailable"
        modules.append({"id": f"module-{index}", "name": name, "state": state, "source": "live",
                        "detail": detail, "observed_at": checked_at})
    report = json_file(ROOT / "reports/end-to-end.json")
    tickets = (report.get("benchmark") or {}).get("tickets")
    verified = report.get("passed") is True and isinstance(tickets, int) and tickets > 0
    modules.append({"id": "module-7", "name": "Performance benchmark", "state": "ready" if verified else "unknown",
                    "source": "saved", "detail": f"Saved passing run · {tickets} tickets." if verified else "No passing benchmark report.",
                    "observed_at": report.get("started_utc")})
    return modules


@router.get("/status")
def status():
    checked = datetime.now(timezone.utc)
    stamp = checked.isoformat()
    services = {"api": service("api", "ready", "API handled this status request.", stamp)}
    with ThreadPoolExecutor(max_workers=5) as pool:
        schedule = pool.submit(airflow_schedule)
        probes = {key: pool.submit(probe, key, fn, stamp)
                  for key, fn in (("postgres", postgres), ("kafka", kafka), ("grafana", grafana), ("airflow", airflow))}
        services["worker"], reported = heartbeat("worker", Path(os.getenv("LOG_DIR", "/var/log/router")),
                                                 "worker-status.json", checked)
        services["ticket-writer"], _ = heartbeat("ticket-writer", Path(os.getenv("LOG_DIR", "/var/log/router")),
                                          "ticket-writer-status.json", checked)
        services["dbt"], _ = heartbeat("dbt", STORE, "dbt-status.json", checked)
        services["model-jobs"], _ = heartbeat("model-jobs", STORE, "model-status.json", checked)
        services.update({key: result.result() for key, result in probes.items()})
    if services["ticket-writer"]["state"] == "ready" and services["kafka"]["state"] != "ready":
        services["ticket-writer"] = service("ticket-writer", "unavailable",
                                     "Ticket writer is running. Kafka is unavailable.", stamp)
    worker_ready = services["worker"]["state"] == "ready"
    loaded = reported if worker_ready else {}
    model = {"loaded": worker_ready, "version": loaded.get("version"), "source": loaded.get("source"),
             "artifact_bytes": loaded.get("artifact_bytes"), "observed_at": services["worker"]["observed_at"]}
    splits = [split("train"), split("test")]
    return {"checked_at": stamp, "services": [services[k] for k in NAMES], "model": model,
            "airflow_schedule": schedule.result(),
            "modules": modules(services, splits, stamp),
            "dataset": {"name": "Banking77", "splits": splits, "completed_run": completed_run(reported, worker_ready)}}
