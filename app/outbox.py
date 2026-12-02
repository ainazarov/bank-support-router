"""Publish durable pending tickets. Duplicate deliveries are safe in the worker."""

from confluent_kafka import Producer

from app.common import BROKER, TOPIC, connect, event


def publish_pending(producer):
    with connect() as db:
        rows = db.execute("""
            SELECT id FROM tickets WHERE published_at IS NULL AND status = 'queued'
            ORDER BY created_at LIMIT 100 FOR UPDATE SKIP LOCKED
        """).fetchall()
        if not rows:
            return 0
        delivered = []

        def delivery(error, message):
            if error is None:
                delivered.append(message.key().decode())

        for row in rows:
            key = str(row["id"])
            producer.produce(TOPIC, key=key, value=key, on_delivery=delivery)
        producer.flush(6)
        if delivered:
            db.execute("UPDATE tickets SET published_at = now() WHERE id = ANY(%s::uuid[])",
                       (delivered,))
        if len(delivered) != len(rows):
            raise RuntimeError("Kafka batch was not fully acknowledged")
        return len(rows)


def dispatch(stop, log):
    producer = Producer({"bootstrap.servers": BROKER, "enable.idempotence": True,
                         "message.timeout.ms": 4500, "client.id": "ticket-intake"})
    while not stop.is_set():
        try:
            count = publish_pending(producer)
            if count:
                event(log, "requests_published", count=count)
            else:
                stop.wait(0.25)
        except Exception as exc:
            event(log, "publish_retry", error=type(exc).__name__)
            stop.wait(2)
