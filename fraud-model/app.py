import collections
import json
import logging
import os
import threading
import time
from datetime import datetime, timezone

import joblib
import pandas as pd
from flask import Flask, jsonify, request
from prometheus_client import Counter, Gauge, Histogram
from prometheus_flask_exporter import PrometheusMetrics

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger(__name__)

_BASE = os.path.dirname(os.path.abspath(__file__))
_MODEL_PATH = os.path.join(_BASE, "model.pkl")
_FEATURES_PATH = os.path.join(_BASE, "feature_columns.json")

if not os.path.exists(_MODEL_PATH):
    raise FileNotFoundError(
        f"model.pkl not found at {_MODEL_PATH}. "
        "Run train.py first to generate the model artefact."
    )

if not os.path.exists(_FEATURES_PATH):
    raise FileNotFoundError(
        f"feature_columns.json not found at {_FEATURES_PATH}. "
        "Run train.py first to generate the feature list."
    )

log.info("Loading model from %s …", _MODEL_PATH)
_MODEL = joblib.load(_MODEL_PATH)

with open(_FEATURES_PATH) as fh:
    _FEATURE_COLUMNS: list[str] = json.load(fh)

log.info("Model loaded. Features (%d): %s", len(_FEATURE_COLUMNS), _FEATURE_COLUMNS)


_METRICS_LOCK = threading.Lock()
_START_TIME = time.monotonic()
MODEL_VERSION = "random_forest_v1"
_LATENCY_BUFFER_SIZE = 1000

_metrics = {
    "total_predictions": 0,
    "total_flagged": 0,
    "_latency_mean": 0.0,
    "_latency_buf": collections.deque(maxlen=_LATENCY_BUFFER_SIZE),
}


def _update_metrics(is_fraud: int, latency_ms: float) -> None:
    with _METRICS_LOCK:
        _metrics["total_predictions"] += 1
        _metrics["total_flagged"] += is_fraud

        n = _metrics["total_predictions"]
        prev_mean = _metrics["_latency_mean"]
        _metrics["_latency_mean"] = prev_mean + (latency_ms - prev_mean) / n

        _metrics["_latency_buf"].append(latency_ms)


def _snapshot() -> dict:
    with _METRICS_LOCK:
        n = _metrics["total_predictions"]
        flagged = _metrics["total_flagged"]
        avg_lat = _metrics["_latency_mean"]
        buf = list(_metrics["_latency_buf"])

    fraud_rate = round(flagged / n * 100, 2) if n else 0.0
    avg_lat_rounded = round(avg_lat, 2)

    if buf:
        buf_sorted = sorted(buf)
        
        idx = max(int(len(buf_sorted) * 0.99) - 1, 0)
        p99 = round(buf_sorted[idx], 2)
    else:
        p99 = 0.0

    return {
        "total_predictions": n,
        "total_flagged": flagged,
        "fraud_rate_pct": fraud_rate,
        "avg_latency_ms": avg_lat_rounded,
        "p99_latency_ms": p99,
        "uptime_seconds": round(time.monotonic() - _START_TIME, 2),
        "model_version": MODEL_VERSION,
    }



app = Flask(__name__)

metrics = PrometheusMetrics(app)

fraud_predictions_total = Counter(
    "fraud_predictions",
    "Total number of predictions made, labelled by outcome",
    ["result"],
)
prediction_latency_ms = Histogram(
    "prediction_latency_ms",
    "Model inference latency in milliseconds",
    buckets=[10, 25, 50, 100, 250, 500],
)
fraud_rate_gauge = Gauge(
    "fraud_rate_gauge",
    "Current fraud rate as a percentage of all predictions",
)


@app.get("/health")
def health():
    return jsonify({"status": "ok", "model_loaded": True})


@app.post("/predict")
def predict():
    body = request.get_json(silent=True)
    if body is None:
        return jsonify({"error": "Request body must be JSON."}), 400

    
    missing = [col for col in _FEATURE_COLUMNS if col not in body]
    if missing:
        return (
            jsonify(
                {
                    "error": "Missing required feature(s).",
                    "missing_features": missing,
                    "required_features": _FEATURE_COLUMNS,
                }
            ),
            400,
        )

    transaction_id = body.get("transaction_id", "unknown")

    
    try:
        row = pd.DataFrame([{col: float(body[col]) for col in _FEATURE_COLUMNS}])
    except (TypeError, ValueError) as exc:
        return jsonify({"error": f"Feature value could not be cast to float: {exc}"}), 400

    t0 = time.perf_counter()
    fraud_probability = float(_MODEL.predict_proba(row)[0, 1])
    is_fraud = int(_MODEL.predict(row)[0])
    latency_ms = (time.perf_counter() - t0) * 1_000

    _update_metrics(is_fraud, latency_ms)

    
    fraud_predictions_total.labels(result="fraud" if is_fraud else "legit").inc()
    prediction_latency_ms.observe(latency_ms)
    fraud_rate_gauge.set(_snapshot()["fraud_rate_pct"])

    log.info(
        "prediction | ts=%s txn_id=%s fraud_prob=%.4f is_fraud=%d latency_ms=%.2f",
        datetime.now(timezone.utc).isoformat(),
        transaction_id,
        fraud_probability,
        is_fraud,
        latency_ms,
    )

    return jsonify(
        {
            "transaction_id": transaction_id,
            "is_fraud": is_fraud,
            "fraud_probability": round(fraud_probability, 6),
            "latency_ms": round(latency_ms, 3),
        }
    )


@app.get("/stats")
def stats():
    """Human-readable JSON stats. Prometheus scraping uses GET /metrics instead."""
    return jsonify(_snapshot())



if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5001, threaded=True)
