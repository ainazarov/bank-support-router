"""Read-only evidence for the module pages."""

import ast
from datetime import datetime, timezone
import json
import os
from pathlib import Path

from confluent_kafka import ConsumerGroupTopicPartitions, KafkaException, TopicPartition
from confluent_kafka.admin import OffsetSpec
from fastapi import APIRouter, HTTPException
from fastapi.responses import PlainTextResponse
from psycopg.errors import UndefinedColumn, UndefinedTable

from app.common import TOPIC, connect
from app.demo_status import kafka_admin
from app.ticket_stream import ROUTER_GROUP, WRITER_GROUP

router = APIRouter(prefix="/api/showcase", tags=["Modules"])
ROOT = Path(__file__).resolve().parents[1]
SOURCES = (
    ("app/worker.py", "route"),
    ("database/init.sql", None),
    ("app/live_model.py", "_refresh"),
    ("etl/models/hourly_queue_performance.sql", None),
    ("monitoring/dashboards/router.json", None),
    ("app/api.py", "review"),
    ("scripts/check.py", "benchmark"),
)
READABLE_FILES = {path for path, _ in SOURCES} | {
    "airflow/dags/dispatch_retrain_model.py", "airflow/dags/dispatch_jobs.py",
    "app/ticket_writer.py", "app/ticket_stream.py", "app/intake.py", "app/taxonomy.py", "model/publish.py",
    "etl/models/ticket_routing_facts.sql", "etl/tests/valid_queue_metrics.sql", "monitoring/provisioning/dashboards/router.yml",
    "model/README.md", "model/artifacts/metrics.json", "reports/end-to-end.json", "reports/live-update.json",
}


@router.get("/file/{path:path}", response_class=PlainTextResponse)
def installed_file(path: str):
    if path not in READABLE_FILES:
        raise HTTPException(404, "Unknown project source")
    return (ROOT / path).read_text("utf-8")


@router.get("/evidence")
def evidence():
    """Recorded evaluation and load-test results shipped with this release."""
    return {
        "model": json.loads((ROOT / "model/artifacts/metrics.json").read_text("utf-8")),
        "benchmark": json.loads((ROOT / "reports/end-to-end.json").read_text("utf-8")),
        "update": json.loads((ROOT / "reports/live-update.json").read_text("utf-8")),
        "grafana_port": int(os.getenv("GRAFANA_PORT", "3095")),
    }


@router.get("/airflow-dag", response_class=PlainTextResponse)
def airflow_dag():
    """The scheduler definition installed with this project."""
    return (ROOT / "airflow/dags/dispatch_refresh_queue_mart.py").read_text("utf-8")


@router.get("/kafka")
def kafka_backlog():
    """Read each consumer group's lag without joining either group."""
    groups = [{"consumer_group": name, "role": role, "lag": None, "available": False, "partitions": []}
              for name, role in [(WRITER_GROUP, "Ticket writer"), (ROUTER_GROUP, "ML router")]]
    snapshot = {"topic": TOPIC, "producer": "FastAPI", "groups": groups,
                "checked_at": datetime.now(timezone.utc), "available": False}
    admin = kafka_admin()
    try:
        topic = admin.list_topics(timeout=2).topics.get(TOPIC)
        if topic is None or topic.error or not topic.partitions:
            return snapshot
        partitions = [TopicPartition(TOPIC, i) for i in sorted(topic.partitions)]
        beginnings = admin.list_offsets({p: OffsetSpec.earliest() for p in partitions}, request_timeout=2)
        ends = admin.list_offsets({p: OffsetSpec.latest() for p in partitions}, request_timeout=2)
        bounds = [(p.partition, beginnings[p].result(timeout=3).offset, ends[p].result(timeout=3).offset)
                  for p in partitions]
        snapshot["available"] = True
        for group in groups:
            name = group["consumer_group"]
            request = ConsumerGroupTopicPartitions(name, partitions)
            try:
                committed = admin.list_consumer_group_offsets([request], request_timeout=2)[name].result(timeout=3)
                offsets = {p.partition: p.offset for p in committed.topic_partitions if not p.error and p.offset >= 0}
                if any(p.error for p in committed.topic_partitions):
                    continue
            except (KafkaException, TimeoutError):
                continue
            rows = []
            for partition, start, end in bounds:
                offset = offsets.get(partition)
                lag = max(0, end - max(start, offset)) if offset is not None else end - start
                rows.append({"partition": partition, "start_offset": start, "end_offset": end,
                             "committed_offset": offset, "lag": lag})
            group.update(available=True, partitions=rows, lag=sum(r["lag"] for r in rows))
    except (KafkaException, TimeoutError):
        pass
    return snapshot


@router.get("/source/{module}")
def source(module: int):
    """The excerpt used by this module, read from this installation."""
    if not 1 <= module <= len(SOURCES):
        raise HTTPException(404, "Unknown module")
    path, function = SOURCES[module - 1]
    code = (ROOT / path).read_text("utf-8")
    if function:
        definition = next(node for node in ast.walk(ast.parse(code))
                          if isinstance(node, ast.FunctionDef) and node.name == function)
        code = ast.get_source_segment(code, definition)
    elif module == 2:
        code = code.split("CREATE SCHEMA analytics;", 1)[0]
    elif module == 5:
        panel = next(p for p in json.loads(code)["panels"] if p["title"] == "Intent agreement")
        code = panel["targets"][0]["rawSql"]
    return {"path": path, "code": code.strip()}


def recent_events():
    fields = ("timestamp", "service", "event", "ticket_id", "model_version", "queue")
    events = []
    for service in ("api", "ticket-writer", "worker"):
        path = Path(os.getenv("LOG_DIR", "/var/log/router")) / f"{service}.log"
        try:
            with path.open("rb") as log:
                log.seek(max(0, os.fstat(log.fileno()).st_size - 8192))
                lines = log.read(8192).splitlines()
        except FileNotFoundError:
            continue
        for line in lines:
            try:
                entry = json.loads(line)
            except (ValueError, UnicodeDecodeError):
                continue  # The tail may begin or end in the middle of a record.
            if isinstance(entry, dict) and all(isinstance(entry.get(k), str) for k in fields[:3]):
                events.append({k: entry[k] for k in fields if k in entry})
    return sorted(events, key=lambda e: e["timestamp"], reverse=True)[:12]


@router.get("/operations")
def operations():
    """Persisted versions used for inference and the newest structured service events."""
    with connect() as db:
        versions = db.execute("""
            SELECT model_version, count(*) AS count, max(processed_at) AS last_routed_at
            FROM public.ticket_predictions WHERE status='processed' AND model_version IS NOT NULL
            GROUP BY model_version ORDER BY last_routed_at DESC LIMIT 12
        """).fetchall()
    return {"versions": versions, "events": recent_events()}


@router.get("/mart")
def hourly_mart():
    """Latest 32 hourly queue groups materialized by the scheduled dbt build."""
    try:
        with connect() as db:
            rows = db.execute("""
                SELECT arrival_hour, queue, ticket_count, reviewed_count, agreed_count,
                       mean_seconds_to_route, refreshed_at
                FROM analytics.hourly_queue_performance
                ORDER BY arrival_hour DESC, queue
                LIMIT 32
            """).fetchall()
    except (UndefinedColumn, UndefinedTable) as exc:
        raise HTTPException(503, "Waiting for the first dbt build. Refresh in a moment.") from exc
    return {"refreshed_at": rows[0]["refreshed_at"] if rows else None, "rows": rows}
