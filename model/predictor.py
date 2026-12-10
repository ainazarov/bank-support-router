"""Load the bundled CPU classifier for inference."""

from pathlib import Path

ARTIFACTS = Path(__file__).resolve().parent / "artifacts"


class IntentRouter:
    def __init__(self, artifact_path=None):
        import joblib

        bundle = joblib.load(artifact_path or ARTIFACTS / "router.joblib")
        self.pipeline = bundle["pipeline"]
        self.model_version = bundle["model_version"]
        self.training = bundle.get("training")

    def predict(self, text):
        if not isinstance(text, str) or not text.strip():
            raise ValueError("Ticket text must be a non-empty string")
        probabilities = self.pipeline.predict_proba([text])[0]
        first, second, third = probabilities.argsort(kind="stable")[-3:][::-1]
        classes = self.pipeline.classes_
        return {
            "intent": str(classes[first]),
            "confidence": float(probabilities[first]),
            "model_version": self.model_version,
            "alternatives": [
                {"intent": str(classes[i]), "score": float(probabilities[i])}
                for i in (second, third)
            ],
        }
