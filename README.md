# Fraud Detection Engine

A real-time, end-to-end fraud detection pipeline built with Apache Kafka, Apache Spark Structured Streaming, Redis, scikit-learn, Flask, Prometheus, and Grafana — all orchestrated with Docker Compose.

## Architecture

```
┌──────────────────────┐
│  transaction-        │  ~10 txns/sec + fraud burst every 30 s
│  producer            │
└──────────┬───────────┘
           │ JSON over Kafka topic "transactions"
           ▼
┌──────────────────────┐
│  Kafka + Zookeeper   │  Confluent Platform 7.5, port 9092
└──────────┬───────────┘
           │ Structured Streaming, 200 ms micro-batches
           ▼
┌──────────────────────┐   POST /predict    ┌──────────────────────┐
│  spark-processor     │──────────────────►│  fraud-model         │◄── GET /metrics
│  (PySpark 3.5)       │◄──────────────────│  (Flask, port 5001)  │        │
└──────────┬───────────┘  fraud_probability └──────────────────────┘        │
           │                                                                 │
           │ ZADD flagged_transactions   INCRBY total_processed              ▼
           │ ZADD/ZCOUNT vel:{card_id}   HSET avg:{card_id}       ┌──────────────────────┐
           ▼                                                       │  Prometheus          │  port 9090
┌──────────────────────┐                                           └──────────┬───────────┘
│  Redis 7             │  port 6379                                           │
└──────────┬───────────┘                                                      ▼
           │ ZREVRANGE / GET                                       ┌──────────────────────┐
           ▼                                                       │  Grafana             │  port 3000
┌──────────────────────┐                                           └──────────────────────┘
│  dashboard           │  Flask, port 5002 — auto-refreshes every 2 s
└──────────────────────┘
```

## Services

| Service | Image / Build | Port | Description |
|---|---|---|---|
| **zookeeper** | `confluentinc/cp-zookeeper:7.5.0` | — | Kafka coordinator, internal only |
| **kafka** | `confluentinc/cp-kafka:7.5.0` | `9092` | Message broker; `transactions` topic auto-created; health-checked |
| **redis** | `redis:7-alpine` | `6379` | Feature store + alert sink; health-checked |
| **fraud-model** | `./fraud-model` | `5001` | Trains `RandomForestClassifier` on startup if no `model.pkl` exists, then serves `POST /predict`, `GET /health`, `GET /stats`, and `GET /metrics` (Prometheus scrape endpoint) |
| **spark-processor** | `./spark-processor` | — | PySpark Structured Streaming — enriches with Redis velocity features, scores via fraud-model, writes flagged alerts to Redis |
| **transaction-producer** | `./transaction-producer` | — | Publishes ~10 synthetic transactions/sec; injects an 8-txn fraud burst every 30 s |
| **dashboard** | `./dashboard` | `5002` | Dark-mode Flask UI showing live flagged transactions, auto-refreshing every 2 s |
| **prometheus** | `prom/prometheus:latest` | `9090` | Scrapes `fraud-model:5001/metrics` every 5 s; stores time-series data |
| **grafana** | `grafana/grafana:latest` | `3000` | Auto-provisioned dashboard with 5 panels; opens without login |

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) ≥ 24
- [Docker Compose](https://docs.docker.com/compose/) v2

## Quick Start

```bash
docker compose up --build
```

On first run `fraud-model` trains the classifier automatically (~2 s) before starting the API. The stack is fully live when you see:

```
fraud-model          | [entrypoint] Training complete.
fraud-model          | [entrypoint] Starting Flask API …
spark-processor      | [SPARK] Streaming started. Waiting for transactions …
transaction-producer | [PRODUCER] Connected to Kafka at kafka:29092
```

| URL | What you get |
|---|---|
| http://localhost:5002 | Live fraud alert dashboard (auto-refresh) |
| http://localhost:3000 | Grafana — fraud dashboard auto-loaded, no login needed |
| http://localhost:9090 | Prometheus query UI |
| http://localhost:5001/metrics | Raw Prometheus scrape output |
| http://localhost:5001/stats | JSON stats snapshot |

To stop and remove containers:

```bash
docker compose down
```

## Watching the Pipeline

**Stream Spark scoring output:**
```bash
docker compose logs -f spark-processor
```
```
[SPARK] txn_id=3f2a1b... card=card_GMDY0392 amount=129.96 fraud_prob=0.0300 [OK]
[SPARK] txn_id=9c7d4e... card=card_SLKI5357 amount=3842.50 fraud_prob=0.9800 [FLAGGED]
[SPARK] batch=14 processed=3 flagged=1 ts=2026-04-16T21:00:00+00:00
```

**Watch a fraud burst from the producer:**
```bash
docker compose logs -f transaction-producer
```
```
[PRODUCER] *** FRAUD BURST — card=card_SLKI5357 merchant=merch_VB239 (8 txns over 5s) ***
```

## Grafana Dashboard

Open **http://localhost:3000** — the "Fraud Detection Engine" dashboard is auto-loaded with five panels:

| Panel | Type | PromQL |
|---|---|---|
| Transaction Throughput | Time series | `sum(rate(fraud_predictions_total[1m])) by (result)` |
| Fraud Rate % Over Time | Time series | `fraud_rate_gauge` |
| Prediction Latency p99 | Time series | `histogram_quantile(0.99, sum(rate(prediction_latency_ms_bucket[1m])) by (le))` |
| Total Fraud Predictions | Stat | `fraud_predictions_total{result="fraud"}` |
| Total Legit Predictions | Stat | `fraud_predictions_total{result="legit"}` |

## Redis Queries

**Top 10 flagged transactions, highest probability first:**
```bash
docker exec -it redis redis-cli ZREVRANGE flagged_transactions 0 9 WITHSCORES
```

**Total transactions processed by Spark:**
```bash
docker exec -it redis redis-cli GET total_processed
```

**Velocity counter for a specific card:**
```bash
docker exec -it redis redis-cli ZCOUNT vel:card_GMDY0392 -inf +inf
```

**Total flagged count:**
```bash
docker exec -it redis redis-cli ZCARD flagged_transactions
```

## fraud-model API

**Score a transaction:**
```bash
curl -s -X POST http://localhost:5001/predict \
  -H "Content-Type: application/json" \
  -d '{
    "transaction_id": "test-001",
    "amount": 3800,
    "hour_of_day": 3,
    "txn_velocity_1min": 7,
    "txn_velocity_10min": 20,
    "merchant_risk_score": 0.88,
    "amount_vs_avg_ratio": 6.5,
    "is_international": 1
  }'
```
```json
{
  "transaction_id": "test-001",
  "is_fraud": 1,
  "fraud_probability": 0.87,
  "latency_ms": 38.4
}
```

**JSON stats snapshot (`/stats`):**
```bash
curl -s http://localhost:5001/stats | python3 -m json.tool
```
```json
{
  "total_predictions": 1482,
  "total_flagged": 94,
  "fraud_rate_pct": 6.34,
  "avg_latency_ms": 34.21,
  "p99_latency_ms": 61.08,
  "uptime_seconds": 312.4,
  "model_version": "random_forest_v1"
}
```

**Prometheus scrape endpoint (`/metrics`):**
```bash
curl -s http://localhost:5001/metrics | grep fraud
```
```
fraud_predictions_total{result="fraud"} 94.0
fraud_predictions_total{result="legit"} 1388.0
fraud_rate_gauge 6.34
prediction_latency_ms_bucket{le="10.0"} 0.0
prediction_latency_ms_bucket{le="25.0"} 312.0
...
```

## Feature Engineering

Three complementary sources are combined at scoring time inside `spark-processor`:

- **Transaction velocity (Redis sorted sets)** — Every transaction is recorded in `vel:{card_id}` as a ZSET member scored by Unix timestamp. `ZCOUNT` with time-bounded ranges gives 1-minute and 10-minute counts in O(log n). Entries older than 10 minutes are expired immediately after each write with `ZREMRANGEBYSCORE`.

- **Amount-vs-average ratio (Redis hash + EMA)** — Each card maintains an exponential moving average (α = 0.1) of historical transaction amounts in `avg:{card_id}`. The current amount divided by the EMA gives `amount_vs_avg_ratio` — a card that normally charges $80 suddenly charging $4,000 gets a ratio of ~50, a strong fraud signal.

- **Stable merchant risk scores (producer-seeded)** — Each of the 50 synthetic merchants is assigned a stable `merchant_risk_score` in [0, 1] at producer startup (seeded, deterministic). This simulates real-world merchant risk tiers and is embedded in the Kafka message so no lookup is needed at scoring time.

## Model Details

| Property | Value |
|---|---|
| Algorithm | `RandomForestClassifier` (scikit-learn) |
| Trees | 100 |
| Class weighting | `balanced` (handles 2% fraud rate) |
| Train / test split | 80 / 20, stratified |
| Training data | 50,000 synthetic transactions |
| Fraud rate | 2% (1,000 fraud rows) |
| Test performance | Precision ~95%, Recall ~55%, F1 ~0.70 on fraud class |
| Top features | `amount_vs_avg_ratio`, `amount`, `merchant_risk_score` |

Data generation uses overlapping Normal distributions (not uniform ranges) with two independent Gaussian noise passes, so no single feature cleanly separates the classes and the model must learn their combination.

## Project Structure

```
fraud-detection-engine/
├── docker-compose.yml
├── prometheus.yml                          # Scrape config: fraud-model every 5 s
├── transaction-producer/
│   ├── producer.py                         # Kafka producer — 200-card pool, fraud bursts
│   ├── requirements.txt
│   └── Dockerfile
├── fraud-model/
│   ├── entrypoint.sh                       # Trains model.pkl if absent, then starts Flask
│   ├── app.py                              # /predict, /health, /stats, /metrics (Prometheus)
│   ├── train.py                            # Overlapping Gaussian data gen, RandomForest, 80/20 split
│   ├── model.pkl                           # Serialised classifier (generated at container start)
│   ├── feature_columns.json                # Ordered feature list shared between train and serve
│   ├── requirements.txt
│   └── Dockerfile
├── spark-processor/
│   ├── processor.py                        # Structured Streaming — enrich → score → flag → Redis
│   ├── requirements.txt
│   └── Dockerfile                          # Bakes Kafka connector JARs via wget at build time
├── dashboard/
│   ├── app.py                              # Dark-mode Flask dashboard, 2 s auto-refresh
│   ├── requirements.txt
│   └── Dockerfile
├── grafana/
│   └── provisioning/
│       ├── datasources/prometheus.yml      # Auto-provisions Prometheus datasource
│       └── dashboards/
│           ├── dashboard.yml               # Tells Grafana where to find JSON dashboards
│           └── fraud_dashboard.json        # 5-panel dashboard, auto-loaded on startup
└── README.md
```

## Rebuilding a Single Service

```bash
docker compose up --build fraud-model
```

## Troubleshooting

| Symptom | Fix |
|---|---|
| `spark-processor` exits on startup | Kafka still initialising — it retries automatically once healthy (up to 60 s) |
| `fraud-model` retrains on every restart | Mount `./fraud-model:/app` as a volume so `model.pkl` persists across restarts |
| Redis connection refused from host | Check `lsof -i :6379` for port conflicts |
| Producer `NoBrokersAvailable` loop | Normal — producer retries up to 30 times (60 s total) |
| Dashboard shows "No flagged transactions yet" | Wait for the first fraud burst (~30 s after the producer connects) |
| Grafana shows "No data" | Prometheus needs ~10 s to scrape; also confirm fraud-model is healthy at `localhost:5001/metrics` |
| Port 3000 already in use | Stop any local Grafana instance: `brew services stop grafana` |
