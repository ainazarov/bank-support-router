"""Publish ticket envelopes to Kafka and remember acknowledged HTTP retries."""

from concurrent.futures import Future, TimeoutError
from contextlib import closing
from datetime import datetime, timezone
from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
import sqlite3
from threading import Event, Thread
from uuid import UUID, uuid4

from confluent_kafka import KafkaException, Producer

from app.common import BROKER, TOPIC


class SubmissionConflict(Exception):
    pass


class IntakeUnavailable(Exception):
    pass


def ledger_path():
    return Path(os.getenv("DEMO_JOB_DIR", "/var/lib/router-jobs")) / "ticket-receipts.sqlite3"


@lru_cache(maxsize=1)
def initialize(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path, timeout=5)) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS receipts (
            key TEXT PRIMARY KEY, digest TEXT NOT NULL, id TEXT NOT NULL,
            submitted_at TEXT NOT NULL, accepted_at TEXT
        )""")
        db.execute("CREATE INDEX IF NOT EXISTS receipts_id_idx ON receipts(id)")


def ledger():
    path = ledger_path()
    initialize(path)
    return sqlite3.connect(path, timeout=5, isolation_level=None)


def digest(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def receipt_times(keys):
    if not keys:
        return {}
    placeholders = ",".join("?" for _ in keys)
    with closing(ledger()) as db:
        rows = db.execute(f"SELECT key, accepted_at FROM receipts WHERE accepted_at IS NOT NULL AND key IN ({placeholders})",
                          [str(key) for key in keys])
        return {UUID(key): accepted_at for key, accepted_at in rows}


def acknowledged_keys(keys):
    return set(receipt_times(keys))


def acknowledged_tickets(keys):
    """Match a batch's retry keys to the UUIDs originally sent to Kafka."""
    if not keys:
        return {}
    placeholders = ",".join("?" for _ in keys)
    with closing(ledger()) as db:
        rows = db.execute(f"SELECT key, id FROM receipts WHERE accepted_at IS NOT NULL AND key IN ({placeholders})",
                          [str(key) for key in keys])
        return {UUID(key): UUID(ticket_id) for key, ticket_id in rows}


def accepted_at_for_id(ticket_id):
    with closing(ledger()) as db:
        row = db.execute("SELECT accepted_at FROM receipts WHERE id=?", (str(ticket_id),)).fetchone()
        return row[0] if row else None


class TicketPublisher:
    def __init__(self):
        self.producer = Producer({"bootstrap.servers": BROKER, "enable.idempotence": True, "acks": "all",
                                  "message.timeout.ms": 4500, "client.id": "dispatch-api"})
        self.stop = Event()
        self.thread = Thread(target=self._poll, name="ticket-deliveries", daemon=True)
        self.thread.start()

    def _poll(self):
        while not self.stop.is_set():
            self.producer.poll(0.1)

    def close(self):
        self.stop.set()
        self.thread.join()
        self.producer.flush(6)

    def submit(self, text, key=None):
        ticket_id = str(uuid4())
        submitted_at = datetime.now(timezone.utc).isoformat()
        if key is not None:
            fingerprint = digest(text)
            with closing(ledger()) as db:
                db.execute("INSERT INTO receipts(key,digest,id,submitted_at) VALUES (?,?,?,?) ON CONFLICT(key) DO NOTHING",
                           (str(key), fingerprint, ticket_id, submitted_at))
                previous, ticket_id, submitted_at, accepted_at = db.execute(
                    "SELECT digest,id,submitted_at,accepted_at FROM receipts WHERE key=?", (str(key),)).fetchone()
            if previous != fingerprint:
                raise SubmissionConflict("This Idempotency-Key was already used for a different ticket.")
            if accepted_at is not None:
                return {"id": ticket_id, "accepted_at": accepted_at}

        accepted_at = self.publish(ticket_id, text, submitted_at, key, intake_version=3)
        if key is not None:
            # Several identical retries may already be in Kafka. Keep the first confirmed receipt.
            with closing(ledger()) as db:
                accepted_at = db.execute("""UPDATE receipts SET accepted_at=COALESCE(accepted_at,?)
                                            WHERE key=? RETURNING accepted_at""", (accepted_at, str(key))).fetchone()[0]
        return {"id": ticket_id, "accepted_at": accepted_at}

    def publish(self, ticket_id, text, submitted_at, key, intake_version):
        payload = {"id": str(ticket_id), "text": text, "submitted_at": submitted_at,
                   "intake_version": intake_version, "idempotency_key": str(key) if key is not None else None}
        delivery = Future()

        def acknowledged(error, message):
            if error is not None:
                delivery.set_exception(IntakeUnavailable(str(error)))
            else:
                delivery.set_result(datetime.now(timezone.utc).isoformat())

        try:
            self.producer.produce(TOPIC, key=str(ticket_id), value=json.dumps(payload).encode(),
                                  on_delivery=acknowledged)
            return delivery.result(timeout=6)
        except (KafkaException, TimeoutError, BufferError) as error:
            raise IntakeUnavailable("Kafka delivery was not confirmed.") from error
