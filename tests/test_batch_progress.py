"""Verify the selection limit and ticket scope of the batch progress display."""

from contextlib import nullcontext
import os
import unittest
from unittest.mock import patch
from uuid import uuid4

from pydantic import ValidationError

from app.common import connect
from app.demo_batch import BatchSelection, batch_progress


class BatchProgressTest(unittest.TestCase):
    def test_selection_bounds_and_unique_keys(self):
        keys = [uuid4() for _ in range(101)]
        self.assertEqual(len(BatchSelection(keys=keys[:100]).keys), 100)
        for invalid in ([], keys, [keys[0], keys[0]], ["invalid"]):
            with self.subTest(size=len(invalid)), self.assertRaises(ValidationError):
                BatchSelection(keys=invalid)

    @unittest.skipUnless(os.environ.get("DATABASE_URL"), "Requires PostgreSQL with the Dispatch schema")
    def test_progress_distinguishes_independent_consumers_and_counts_each_key_once(self):
        acknowledged, raw_only, predicted_only, complete, failed, unrelated = [uuid4() for _ in range(6)]
        keys = [acknowledged, raw_only, predicted_only, complete, failed]
        ids = {key: uuid4() for key in [*keys, unrelated]}
        with connect() as db:
            db.execute("CREATE TEMP TABLE tickets (LIKE public.tickets INCLUDING DEFAULTS)")
            db.execute("CREATE TEMP TABLE ticket_predictions (LIKE public.ticket_predictions INCLUDING DEFAULTS)")
            with db.cursor() as cur:
                cur.executemany("""
                    INSERT INTO tickets(id, idempotency_key, text, stored_at)
                    VALUES (%s, %s, 'Demo text', now())
                """, [(ids[key], key) for key in (raw_only, complete, failed, unrelated)])
                cur.executemany("""
                    INSERT INTO ticket_predictions(ticket_id, status, consumed_at, processed_at)
                    VALUES (%s, %s, now(), now())
                """, [(ids[key], "failed" if key == failed else "processed")
                      for key in (predicted_only, complete, failed, unrelated)])
            with patch("app.demo_batch.connect", return_value=nullcontext(db)), \
                    patch("app.demo_batch.acknowledged_tickets", return_value={
                        key: ids[key] for key in (acknowledged, predicted_only, complete)}):
                progress = batch_progress(BatchSelection(keys=keys))
            rows = {r["key"]: r for r in progress.pop("tickets")}
            self.assertEqual(set(rows), {raw_only, predicted_only, complete, failed})
            self.assertEqual(rows[predicted_only]["id"], ids[predicted_only])
            self.assertFalse(rows[predicted_only]["raw_saved"])
            self.assertEqual(rows[raw_only]["status"], "queued")
            self.assertEqual(set(progress.pop("acknowledged_keys")), set(keys))
            self.assertEqual(progress, {"storage_available": True, "saved": 3, "published": 5,
                                        "consumed": 3, "routed": 2, "joined": 2, "failed": 1})
