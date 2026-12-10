"""Store each new full Kafka envelope once before committing the writer offset."""

import os
import signal
from threading import Event

from app.common import logger
from app.heartbeat import Heartbeat
from app.ticket_stream import WRITER_GROUP, consume


def store(db, ticket):
    if ticket.text is None:
        # Legacy UUID-only notifications refer to rows already in PostgreSQL.
        return
    row = db.execute("""
        INSERT INTO tickets(id, text, created_at, idempotency_key, intake_version, published_at, broker_timestamp, stored_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, clock_timestamp())
        ON CONFLICT DO NOTHING RETURNING id
    """, (ticket.id, ticket.text, ticket.submitted_at, ticket.idempotency_key,
          ticket.intake_version, ticket.broker_timestamp, ticket.broker_timestamp)).fetchone()
    if row:
        return {"name": "ticket_stored", "ticket_id": ticket.id}


def main():
    log = logger("ticket-writer")
    heartbeat = Heartbeat(os.getenv("LOG_DIR", "/var/log/router"), "ticket-writer")
    stop = Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    try:
        consume(WRITER_GROUP, store, lambda ready: heartbeat.report(ready=ready), stop, log)
    finally:
        heartbeat.report(ready=False)


if __name__ == "__main__":
    main()
