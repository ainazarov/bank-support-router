"""The broker acknowledgement determines when the caller can see a ticket receipt."""

from concurrent.futures import ThreadPoolExecutor
import json
import os
from queue import Queue
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from uuid import uuid4

from app.intake import IntakeUnavailable, SubmissionConflict, TicketPublisher, acknowledged_keys


class ControlledBroker:
    def __init__(self):
        self.sent = Queue()

    def produce(self, topic, *, key, value, on_delivery):
        self.sent.put((key, json.loads(value), on_delivery))

    def poll(self, timeout):
        from time import sleep
        sleep(timeout)

    def flush(self, timeout):
        return 0


class IntakeTest(unittest.TestCase):
    def test_receipt_waits_for_broker_and_failed_attempt_reuses_id(self):
        directory = self.enterContext(TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, DEMO_JOB_DIR=directory))
        broker = ControlledBroker()
        self.enterContext(patch("app.intake.Producer", return_value=broker))
        publisher = TicketPublisher()
        self.addCleanup(publisher.close)
        key = uuid4()
        text = "My card is missing"
        with ThreadPoolExecutor(max_workers=1) as pool:
            first = pool.submit(publisher.submit, text, key)
            ticket_id, payload, acknowledge = broker.sent.get(timeout=2)
            self.assertEqual(payload["id"], ticket_id)
            self.assertEqual(payload["text"], text)
            self.assertFalse(first.done())
            self.assertEqual(acknowledged_keys([key]), set())
            acknowledge("broker unavailable", None)
            with self.assertRaises(IntakeUnavailable):
                first.result(timeout=2)

            retry = pool.submit(publisher.submit, text, key)
            retry_id, retry_payload, acknowledge = broker.sent.get(timeout=2)
            self.assertEqual((retry_id, retry_payload), (ticket_id, payload))
            acknowledge(None, None)
            receipt = retry.result(timeout=2)
        self.assertEqual(receipt["id"], ticket_id)
        self.assertTrue(receipt["accepted_at"])
        self.assertEqual(acknowledged_keys([key]), {key})
        self.assertEqual(publisher.submit(text, key), receipt)
        with self.assertRaises(SubmissionConflict):
            publisher.submit("A different message", key)
        self.assertTrue(broker.sent.empty())
