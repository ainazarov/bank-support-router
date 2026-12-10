import copy
import os
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from unittest.mock import patch

from app.live_model import LiveModel
from model.predictor import IntentRouter


class LiveModelTest(unittest.TestCase):
    def test_inference_during_reload_rejection_and_rollback(self):
        store = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, MODEL_STORE=store))
        events = self.enterContext(patch("app.live_model.event"))
        models = LiveModel(log=None)
        old = models.current
        candidate = copy.copy(old)
        candidate.model_version = "test-candidate"
        started, release = Event(), Event()

        def load(artifact):
            if artifact.read() != b"candidate":
                raise ValueError("Damaged artifact")
            started.set()
            if not release.wait(timeout=10):
                raise TimeoutError("Candidate load was never released")
            return candidate

        self.enterContext(patch("app.live_model.IntentRouter", side_effect=load, spec=IntentRouter))
        active = Path(store) / "active.joblib"
        active.write_bytes(b"candidate")
        ticket = "My debit card has not arrived."
        with ThreadPoolExecutor(max_workers=1) as watcher:
            # Run one watcher iteration and determine exactly when the candidate can finish loading.
            refresh = watcher.submit(models._refresh)
            try:
                self.assertTrue(started.wait(timeout=10))
                self.assertIs(models.current, old)
                self.assertEqual(models.current.predict(ticket)["model_version"], old.model_version)
            finally:
                release.set()
            refresh.result(timeout=10)
        self.assertEqual(models.current.predict(ticket)["model_version"], candidate.model_version)
        self.assertEqual(old.predict(ticket)["model_version"], old.model_version)

        replacement = active.with_suffix(".tmp")
        replacement.write_bytes(b"damaged")
        replacement.replace(active)
        models._refresh()
        models._refresh()
        self.assertIs(models.current, candidate)
        rejected = [call for call in events.call_args_list if call.args[1] == "model_rejected"]
        self.assertEqual(len(rejected), 1)

        active.unlink()
        models._refresh()
        self.assertIs(models.current, old)
