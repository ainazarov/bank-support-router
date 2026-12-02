"""Train and evaluate on the original Banking77 split. Run python -m model.train."""

import csv
import hashlib
import json
from collections import Counter
from pathlib import Path

import joblib
import numpy as np
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, f1_score
from sklearn.pipeline import FeatureUnion, Pipeline
from threadpoolctl import threadpool_limits

from .predictor import ARTIFACTS, IntentRouter

DATA = Path(__file__).resolve().parent / "data"
SPLITS = {
    "train": "b06e26ac675513959a63135f11b94ea7786ed02da65db93a5650d8838cbc664b",
    "test": "d12d6e3bc4c3103966ae786dc435913c0c563dfa328f5a3646d0e62cfeeb474d",
}


def load_split(name):
    path = DATA / f"{name}.csv"
    if hashlib.sha256(path.read_bytes()).hexdigest() != SPLITS[name]:
        raise ValueError(f"The {name} file differs from the official Banking77 split")
    with path.open(encoding="utf-8", newline="") as source:
        rows = list(csv.DictReader(source))
    return [r["text"] for r in rows], np.array([r["category"] for r in rows])


def build_model():
    options = dict(min_df=2, sublinear_tf=True, dtype=np.float32)
    features = FeatureUnion([
        ("words", TfidfVectorizer(ngram_range=(1, 2), **options)),
        ("characters", TfidfVectorizer(analyzer="char_wb", ngram_range=(3, 4), **options)),
    ])
    classifier = LogisticRegression(C=12, solver="saga", random_state=42, max_iter=250, tol=0.002)
    return Pipeline([("features", features), ("classifier", classifier)])


def write_json(filename, records):
    (ARTIFACTS / filename).write_text(
        json.dumps(records, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )


def normalize_for_overlap(text):
    return " ".join(text.lower().split())


def main():
    train_texts, train_labels = load_split("train")
    test_texts, test_labels = load_split("test")
    pipeline = build_model()
    with threadpool_limits(limits=1):
        pipeline.fit(train_texts, train_labels)
        probabilities = pipeline.predict_proba(test_texts)
    classes = pipeline.classes_
    top_three = classes[np.argsort(probabilities, axis=1, kind="stable")[:, -3:][:, ::-1]]
    predictions = top_three[:, 0]
    correct = predictions == test_labels
    majority = Counter(train_labels).most_common(1)[0][0]
    baseline = np.full_like(test_labels, majority)
    train_keys = {normalize_for_overlap(text) for text in train_texts}
    novel = np.array([normalize_for_overlap(text) not in train_keys for text in test_texts])
    metrics = {
        "model_version": "banking77-tfidf-lr-v1",
        "train_examples": len(train_texts),
        "test_examples": len(test_texts),
        "intents": len(classes),
        "accuracy": float(correct.mean()),
        "macro_f1": float(f1_score(test_labels, predictions, average="macro")),
        "top_3_accuracy": float((top_three == test_labels[:, None]).any(axis=1).mean()),
        "majority_intent": str(majority),
        "majority_accuracy": float(accuracy_score(test_labels, baseline)),
        "majority_macro_f1": float(f1_score(test_labels, baseline, average="macro")),
        "test_texts_also_in_training": int((~novel).sum()),
        "accuracy_excluding_overlaps": float(correct[novel].mean()),
        "macro_f1_excluding_overlaps": float(f1_score(test_labels[novel], predictions[novel], average="macro")),
    }
    ARTIFACTS.mkdir(exist_ok=True)
    model_path = ARTIFACTS / "router.joblib"
    joblib.dump({"model_version": metrics["model_version"], "pipeline": pipeline}, model_path, compress=3)
    write_json("metrics.json", metrics)
    write_json("intents.json", classes.tolist())
    router = IntentRouter(model_path)
    # Ten fixed, equally spaced test rows sample different intent blocks in the source CSV.
    examples = []
    for i in range(0, len(test_texts), len(test_texts) // 10):
        prediction = router.predict(test_texts[i])
        examples.append({
            "text": test_texts[i],
            "expected_intent": str(test_labels[i]),
            "predicted_intent": prediction["intent"],
            "confidence": prediction["confidence"],
        })
    write_json("demo.json", examples)
    print(json.dumps(metrics, indent=2))


if __name__ == "__main__":
    main()
