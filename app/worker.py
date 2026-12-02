"""At-least-once consumption. Commit Kafka offsets only after the DB transaction."""

import signal
from uuid import UUID

from confluent_kafka import Consumer, KafkaError
from psycopg.types.json import Jsonb

from app.common import BROKER, TOPIC, connect, event, logger
from app.taxonomy import ROUTING, validate_taxonomy
from model.predictor import IntentRouter


def route(db, router, ticket_id, log):
    with db.transaction():
        ticket = db.execute("SELECT text FROM tickets WHERE id=%s AND status='queued' FOR UPDATE",
                            (ticket_id,)).fetchone()
        if ticket is None:
            return
        try:
            result = router.predict(ticket["text"])
            queue = ROUTING[result["intent"]]
        except (ValueError, KeyError) as exc:
            db.execute("UPDATE tickets SET status='failed', processed_at=now() WHERE id=%s",
                       (ticket_id,))
            event(log, "routing_failed", ticket_id=ticket_id, error=type(exc).__name__)
            return
        db.execute("""
            UPDATE tickets SET status='processed', processed_at=now(), intent=%s, queue=%s,
                score=%s, alternatives=%s, model_version=%s WHERE id=%s
        """, (result["intent"], queue, result["confidence"], Jsonb(result["alternatives"]),
              result["model_version"], ticket_id))
    event(log, "ticket_routed", ticket_id=ticket_id, queue=queue, intent=result["intent"],
          model_version=result["model_version"])


def main():
    log = logger("worker")
    validate_taxonomy()
    router = IntentRouter()
    consumer = Consumer({"bootstrap.servers": BROKER, "group.id": "bank-router-v1",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    consumer.subscribe([TOPIC])
    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        with connect() as db:
            db.autocommit = True
            event(log, "worker_ready")
            while not stopping:
                message = consumer.poll(0.5)
                if message is None:
                    continue
                if message.error():
                    if message.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise RuntimeError(str(message.error()))
                try:
                    ticket_id = UUID(message.value().decode())
                except (ValueError, AttributeError):
                    event(log, "invalid_event", offset=message.offset())
                else:
                    route(db, router, ticket_id, log)
                consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
