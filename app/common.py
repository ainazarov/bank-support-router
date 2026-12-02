import json
import logging
import os
import sys
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "ticket-requests")


def connect():
    return psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row, connect_timeout=4)


def logger(service):
    log = logging.getLogger(service)
    log.setLevel(logging.INFO)
    log.propagate = False
    if not log.handlers:
        directory = Path(os.getenv("LOG_DIR", "/var/log/router"))
        directory.mkdir(parents=True, exist_ok=True)
        log.addHandler(logging.StreamHandler(sys.stdout))
        log.addHandler(RotatingFileHandler(directory / f"{service}.log", maxBytes=2_000_000,
                                          backupCount=2, encoding="utf-8"))
    return log


def event(log, name, **fields):
    log.info(json.dumps({"timestamp": datetime.now(timezone.utc).isoformat(),
                         "service": log.name, "event": name, **fields}, default=str))
