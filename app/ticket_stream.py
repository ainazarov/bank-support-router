"""Each consumer group commits its own offset after its SQL transaction."""

from dataclasses import dataclass
from datetime import datetime, timezone
import json
from uuid import UUID

from confluent_kafka import Consumer, KafkaError, KafkaException
import psycopg

from app.common import BROKER, TOPIC, connect, event

WRITER_GROUP = "bank-ticket-writer-v1"
ROUTER_GROUP = "bank-ticket-router-v1"


@dataclass
class Delivery:
    id: UUID
    text: str | None = None
    submitted_at: datetime | None = None
    broker_timestamp: datetime | None = None
    idempotency_key: UUID | None = None
    intake_version: int = 2


def decode(message):
    value = message.value()
    if not value:
        raise ValueError("Empty Kafka record")
    if not value.lstrip().startswith(b"{"):
        return Delivery(UUID(value.decode()))
    payload = json.loads(value)
    identifier = UUID(payload["id"])
    if message.key() is not None and UUID(message.key().decode()) != identifier:
        raise ValueError("Kafka key differs from the ticket ID")
    text = payload["text"]
    submitted = datetime.fromisoformat(payload["submitted_at"])
    if (not isinstance(text, str) or len(text) > 3000 or len(text.strip()) < 3
            or "\x00" in text or submitted.tzinfo is None):
        raise ValueError("Invalid ticket envelope")
    kind, milliseconds = message.timestamp()
    broker_time = datetime.fromtimestamp(milliseconds / 1000, timezone.utc) if kind and milliseconds >= 0 else None
    key = payload.get("idempotency_key")
    version = payload.get("intake_version", 2)
    if type(version) is not int or version not in (1, 2, 3):
        raise ValueError("Unknown ticket intake version")
    return Delivery(identifier, text, submitted, broker_time, UUID(key) if key is not None else None, version)


def consume(group, handle, heartbeat, stop, log):
    while not stop.is_set():
        try:
            consume_session(group, handle, heartbeat, stop, log)
        except (psycopg.OperationalError, psycopg.InterfaceError, KafkaException) as error:
            heartbeat(False)
            event(log, "consumer_retry", group=group, error=type(error).__name__)
            stop.wait(1)


def consume_session(group, handle, heartbeat, stop, log):
    consumer = Consumer({"bootstrap.servers": BROKER, "group.id": group, "enable.auto.commit": False,
                         "enable.auto.offset.store": False, "auto.offset.reset": "earliest"})
    consumer.subscribe([TOPIC])
    db = None
    try:
        while not stop.is_set():
            if db is None:
                db = connect()
                db.autocommit = True
            heartbeat(True)
            message = consumer.poll(0.5)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(message.error())
            try:
                delivery = decode(message)
            except (ValueError, TypeError, KeyError, AttributeError):
                event(log, "invalid_event", partition=message.partition(), offset=message.offset())
            else:
                with db.transaction():
                    audit = handle(db, delivery)
                if audit:
                    event(log, **audit)
            for partition in consumer.commit(message=message, asynchronous=False):
                if partition.error:
                    raise KafkaException(partition.error)
    finally:
        if db is not None:
            db.close()
        consumer.close()
