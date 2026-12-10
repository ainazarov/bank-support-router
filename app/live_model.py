"""Watch the operator-published classifier while serving the last validated model."""

import os
from pathlib import Path
from threading import Event, Thread

import numpy as np

from app.common import event
from app.taxonomy import ROUTING
from model.predictor import ARTIFACTS, IntentRouter


def validate_model(router):
    if not isinstance(router.model_version, str) or not router.model_version.strip():
        raise ValueError("The model must have a nonempty model_version")
    classes = list(router.pipeline.classes_)
    if len(classes) != len(ROUTING) or set(classes) != set(ROUTING):
        raise ValueError("Classifier labels differ from the service's routing policy")

    probe = "My debit card has not arrived."
    scores = np.asarray(router.pipeline.predict_proba([probe]))
    if (scores.shape != (1, len(classes)) or not np.isfinite(scores).all()
            or (scores < 0).any() or (scores > 1).any()
            or not np.isclose(scores.sum(), 1.0, atol=1e-5)):
        raise ValueError("Invalid classifier probability distribution")
    prediction = router.predict(probe)
    reported = [(prediction["intent"], prediction["confidence"])]
    reported.extend((item["intent"], item["score"]) for item in prediction["alternatives"])
    expected = scores[0].argsort(kind="stable")[-3:][::-1]
    if ([intent for intent, _ in reported] != [classes[i] for i in expected]
            or not np.allclose([score for _, score in reported], scores[0, expected])):
        raise ValueError("Invalid ranked predictions")


class LiveModel:
    def __init__(self, log):
        self.log = log
        self.path = Path(os.getenv("MODEL_STORE", "/var/lib/router-models")) / "active.joblib"
        self.stopped = Event()
        self.thread = Thread(target=self._watch, name="model-reload", daemon=True)
        self.last_revision = None
        event(log, "model_loading", source="bundled")
        self.bundled = IntentRouter()
        validate_model(self.bundled)
        self.bundled_bytes = (ARTIFACTS / "router.joblib").stat().st_size
        self._activate(self.bundled, "bundled", self.bundled_bytes)
        # Finish checking a persisted promotion before the consumer takes its first ticket.
        self._refresh()

    def _activate(self, model, source, artifact_bytes):
        self.current = model
        status = {"version": model.model_version, "source": source, "artifact_bytes": artifact_bytes}
        training = getattr(model, "training", None)
        if isinstance(training, dict):
            status["training"] = {k: training.get(k) for k in ("train_examples", "test_examples")}
        self.status = status
        event(self.log, "model_activated", source=source, model_version=model.model_version)

    def _revision(self):
        try:
            stat = self.path.stat()
        except FileNotFoundError:
            return None
        return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)

    def _refresh(self):
        try:
            revision = self._revision()
        except OSError as error:
            revision = ("unreadable", error.errno)
            if self.last_revision != revision:
                self.last_revision = revision
                event(self.log, "model_rejected", source="active", reason=str(error))
            return
        if revision == self.last_revision:
            return
        self.last_revision = revision
        if revision is None:
            if self.current is not self.bundled:
                self._activate(self.bundled, "bundled", self.bundled_bytes)
            return

        event(self.log, "model_loading", source="active", previous_version=self.current.model_version)
        candidate = None
        try:
            with self.path.open("rb") as artifact:
                artifact_bytes = os.fstat(artifact.fileno()).st_size
                candidate = IntentRouter(artifact)
            validate_model(candidate)
            # A newer atomic replacement may already be waiting for the next poll.
            if self._revision() == revision:
                self._activate(candidate, "active", artifact_bytes)
        except Exception as error:
            event(self.log, "model_rejected", source="active", reason=str(error),
                  model_version=getattr(candidate, "model_version", None))

    def _watch(self):
        while not self.stopped.wait(0.25):
            self._refresh()

    def start(self):
        self.thread.start()

    def close(self):
        self.stopped.set()
        self.thread.join(timeout=5)
