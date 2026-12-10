"""Classify full Kafka envelopes and save each prediction under the API's ticket ID."""

from datetime import datetime, timezone
import os
import signal
from threading import Event

from psycopg.types.json import Jsonb

from app.common import event, logger
from app.heartbeat import Heartbeat
from app.live_model import LiveModel
from app.taxonomy import ROUTING, validate_taxonomy
from app.ticket_stream import ROUTER_GROUP, consume


def route(db, ticket, router):
    read_at = datetime.now(timezone.utc)
    if db.execute("SELECT 1 FROM ticket_predictions WHERE ticket_id=%s", (ticket.id,)).fetchone():
        return
    text = ticket.text
    if text is None:
        # UUID-only notifications were published by the retired database outbox.
        original = db.execute("SELECT text FROM tickets WHERE id=%s", (ticket.id,)).fetchone()
        if original is None:
            return {"name": "legacy_ticket_missing", "ticket_id": ticket.id}
        text = original["text"]
    try:
        prediction = router.predict(text)
        team = ROUTING[prediction["intent"]]
    except (ValueError, KeyError) as error:
        saved = db.execute("""INSERT INTO ticket_predictions(ticket_id, status, consumed_at, processed_at)
                              VALUES (%s, 'failed', %s, clock_timestamp())
                              ON CONFLICT (ticket_id) DO NOTHING""", (ticket.id, read_at))
        if saved.rowcount:
            return {"name": "routing_failed", "ticket_id": ticket.id, "error": type(error).__name__}
        return None

    saved = db.execute("""
        INSERT INTO ticket_predictions(ticket_id, status, consumed_at, processed_at,
                                       intent, queue, score, alternatives, model_version)
        VALUES (%s, 'processed', %s, clock_timestamp(), %s, %s, %s, %s, %s)
        ON CONFLICT (ticket_id) DO NOTHING
    """, (ticket.id, read_at, prediction["intent"], team, prediction["confidence"],
          Jsonb(prediction["alternatives"]), prediction["model_version"]))
    if not saved.rowcount:
        return None
    return {"name": "ticket_routed", "ticket_id": ticket.id, "queue": team,
            "intent": prediction["intent"], "model_version": prediction["model_version"]}


def main():
    log = logger("worker")
    validate_taxonomy()
    models = LiveModel(log)
    heartbeat = Heartbeat(os.getenv("LOG_DIR", "/var/log/router"), "worker")
    stop = Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    models.start()
    try:
        event(log, "worker_ready", model_version=models.current.model_version)
        consume(ROUTER_GROUP, lambda db, ticket: route(db, ticket, models.current),
                lambda ready: heartbeat.report(ready=ready, model=models.status), stop, log)
    finally:
        heartbeat.report(ready=False, model=models.status)
        models.close()


if __name__ == "__main__":
    main()
