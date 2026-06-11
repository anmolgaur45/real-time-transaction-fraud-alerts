# Real-Time Fraud Detection System

A streaming fraud detection pipeline built on Apache Kafka (KRaft), Spark Structured Streaming, XGBoost, and Streamlit. Everything runs in Docker Compose with no external dependencies, and the detection logic is covered by a unit test suite that runs in CI.

---

## 1. Problem Understanding

### Why real-time and not batch

Digital payment fraud has a very short window where intervention is actually useful. A fraudulent transaction caught the next morning during a batch run is almost always past the point where anything can be done, because settlement has already occurred. The goal is detection before settlement, which means the detection pipeline has to operate at transaction speed, not report speed.

Three fraud patterns make batch processing particularly ineffective:

- A credential-stuffing bot can drain an account in under 60 seconds through rapid consecutive purchases
- Location-based fraud (card used in two cities simultaneously) is only detectable by correlating events that are minutes apart, not hours
- Unusual-hour transactions look completely normal in isolation but stand out immediately in a time-aware stream

### Batch vs. stream

| | Batch | Stream |
|---|---|---|
| Latency | Hours to days | Seconds |
| Fraud window | Post-settlement | Pre-settlement |
| Per-user state | Full dataset in memory | Rolling windows with watermarks |
| Infrastructure complexity | Low | High |

### Why Kafka + Spark Structured Streaming

Kafka gives you a durable, ordered, replay-able event log with partition-level ordering guarantees. Keying by `user_id` means all transactions for a given user land on the same partition in order, which is necessary for correct windowed aggregations per user.

Spark Structured Streaming provides a declarative API over infinite streams, built-in support for tumbling and sliding windows, exactly-once semantics through checkpointing, and straightforward horizontal scaling by adding workers.

---

## 2. System Architecture

```mermaid
flowchart LR
    GEN["Transaction Generator<br/>20 txn/s, 500 users<br/>4 fraud patterns"]
    KAFKA["Kafka 3.9 (KRaft)<br/>transactions: 3 partitions<br/>keyed by user_id"]
    SPARK["Spark Structured Streaming<br/>5 concurrent queries"]
    ALERTS["fraud-alerts topic"]
    METRICS["txn-metrics topic"]
    LOGS["JSON fraud logs<br/>(dated files)"]
    DASH["Streamlit Dashboard<br/>:8501"]

    GEN -->|produce| KAFKA
    KAFKA -->|consume| SPARK
    SPARK -->|alerts| ALERTS
    SPARK -->|per-batch stats| METRICS
    SPARK -->|persist| LOGS
    ALERTS --> DASH
    METRICS --> DASH
```

The five concurrent Spark streaming queries:

| # | Query | What it demonstrates | Sink |
|---|---|---|---|
| 1 | High-value filter (amount > ₹10,000) | Event filtering | Console |
| 2 | Per-user running aggregation (count, sum, avg) | Aggregations | Console |
| 3 | 5-minute tumbling window per user | Tumbling windowing | Console |
| 4 | 10-minute window sliding every 2 minutes | Sliding windowing | Console |
| 5 | Fraud detection (7 rules + XGBoost) | Rules + ML scoring | Kafka (`fraud-alerts`, `txn-metrics`) + JSON files |

All five are visible as separate named queries in the Spark UI at `http://localhost:8080`.

---

## 3. Tech Stack

| Layer | Technology | Image |
|---|---|---|
| Message Broker | Apache Kafka 3.9.0 (KRaft, no Zookeeper) | `apache/kafka:3.9.0` |
| Stream Processing | PySpark 3.5.3 Structured Streaming | `fraud-spark:latest` (custom) |
| ML Model | XGBoost classifier with SHAP attribution | Inside Spark image |
| Data Generator | Python Kafka producer | `python:3.11-slim` |
| Dashboard | Streamlit + Plotly | `python:3.11-slim` |
| Fraud Logs | JSON files on shared Docker volume | -- |
| Orchestration | Docker Compose v2 | -- |
| Tests / CI | pytest + ruff, GitHub Actions | -- |

---

## 4. Project Structure

```
fraud-detection-system/
├── docker-compose.yml              # All 7 services, configured via .env
├── .env                            # Tunable settings (rates, thresholds, worker sizing)
├── .github/workflows/ci.yml        # Lint + unit tests on every push
│
├── data_generator/
│   ├── transaction_producer.py     # Kafka producer: 20 txn/s, SIGTERM-safe shutdown
│   └── fraud_scenarios.py          # 4 fraud patterns (rapid_fire emits real bursts)
│
├── stream_processor/
│   ├── Dockerfile                  # Spark 3.5.3 + Kafka JARs + Python deps
│   ├── spark_streaming_job.py      # 5 streaming queries
│   ├── feature_engineering.py      # Pure-Python feature module (unit-tested)
│   ├── fraud_rules.py              # 7 rule-based detectors (unit-tested)
│   ├── fraud_ml_model.py           # XGBoost loader + scorer
│   └── window_analytics.py         # Tumbling + sliding window definitions
│
├── ml_model/
│   ├── train_model.py              # Training script; writes docs/model_evaluation.md
│   └── model.pkl                   # Trained XGBoost model
│
├── dashboard/
│   ├── app.py                      # Streamlit entry point (consumes 2 Kafka topics)
│   └── components/                 # Alerts panel, KPI cards, charts
│
├── tests/                          # 54 unit tests (rules, features, scenarios, training)
│
├── docs/
│   ├── setup_guide.md
│   ├── demo_walkthrough.md
│   ├── model_evaluation.md         # Generated on each training run
│   └── images/                     # Dashboard and Spark UI screenshots
│
├── scripts/
│   ├── start.ps1                   # One-command startup (Windows PowerShell)
│   └── start.sh                    # One-command startup (bash / WSL)
│
└── output/                         # Runtime artifacts (gitignored)
    ├── checkpoints/                # Spark checkpoint state
    └── fraud_logs/                 # Dated JSON fraud logs
```

---

## 5. Setup (Windows + Docker Desktop)

### Prerequisites

1. Docker Desktop (latest), WSL 2 backend enabled
2. At least 12 GB RAM and 4 CPUs allocated in Docker Desktop settings
3. Ports 9092, 8080, and 8501 must be free:
   ```powershell
   netstat -ano | findstr ":9092 :8080 :8501"
   ```

### One-command startup

```powershell
# Windows PowerShell
.\scripts\start.ps1
```

```bash
# bash / WSL
./scripts/start.sh
```

The script builds the images, trains the model if `ml_model/model.pkl` is missing, starts all services, and waits until the dashboard responds.

### Manual startup

```bash
docker compose build
docker compose up -d
docker compose ps        # all services Up, kafka healthy
```

### Verify it works

| URL / Command | What you should see |
|---|---|
| `http://localhost:8080` | Spark UI with 1 application, 5 named streaming queries |
| `http://localhost:8501` | Dashboard with live metrics and fraud alerts |
| `docker compose logs -f generator` | Transactions produced at 20/s, occasional rapid-fire bursts |
| `docker compose logs -f spark-submit` | Per-batch log lines with txn/alert/invalid counts |
| `output/fraud_logs/` | Dated JSON files appearing as batches complete |

### Configuration

All tunables live in `.env` and are passed through `docker-compose.yml`:

| Variable | Default | Meaning |
|---|---|---|
| `TXN_RATE` | 20 | Transactions per second |
| `FRAUD_RATE` | 0.03 | Probability a scenario pick is fraud |
| `FRAUD_SCORE_THRESHOLD` | 0.40 | Alert when combined score ≥ this |
| `VELOCITY_THRESHOLD` | 10 | Max txns per user in 2 minutes |
| `AMOUNT_MULTIPLIER` | 3 | Amount rule fires above N × baseline |
| `HIGH_VALUE_THRESHOLD` | 10000 | High-value filter cutoff (₹) |
| `SPARK_WORKER_MEMORY` / `SPARK_WORKER_CORES` | 4G / 2 | Worker sizing |

Change a value, then `docker compose up -d` again to apply.

---

## 6. Components

### Transaction Generator

Produces 20 transactions per second to the `transactions` Kafka topic, using `user_id` as the partition key so all events for a given user land on the same partition in order.

There are 500 simulated users, each with a seeded home city and average transaction amount, so anomalies are detected relative to each user's own baseline. A user transacts every ~25 seconds on average (~5 transactions per 2-minute window), which keeps normal traffic clearly below the velocity threshold.

**Transaction schema:**
```json
{
  "transaction_id": "uuid",
  "user_id": "user_042",
  "amount": 2340.50,
  "location": "Mumbai",
  "timestamp": "2026-06-11T14:22:00.000Z",
  "merchant_id": "merch_017",
  "transaction_type": "purchase",
  "card_type": "credit",
  "is_fraud_scenario": false,
  "fraud_type": null
}
```

Fraud is injected at 3% of scenario picks (`FRAUD_RATE`). The four patterns:

| Pattern | Scenario | Typical severity (observed) |
|---|---|---|
| `unusual_hour` | Transaction at 2-3 AM IST | LOW / MEDIUM |
| `high_value` | Amount > 10x the user's average | MEDIUM / HIGH |
| `rapid_fire` | Burst of 8-12 back-to-back transactions | MEDIUM / HIGH |
| `location_hop` | User appears in a different city | HIGH |

Two details that make the signals realistic:

- `rapid_fire` emits an actual burst (8-12 transactions ~0.3 s apart), so the velocity rule has something real to catch. Because of bursts, the effective fraud share of transactions is ~4-5%.
- Fraud transactions use one of the 5 flagged high-risk merchants ~55% of the time versus ~10% for normal traffic, so the `merchant_risk` feature carries genuine signal. The high-risk merchant set (`merch_046`-`merch_050`) is defined identically in `data_generator/fraud_scenarios.py` and `stream_processor/feature_engineering.py`, and a unit test asserts they stay in sync.

### Stream Processor

The Spark job runs five concurrent queries (table in section 2). Fraud detection reads 10-second micro-batches; malformed records are not silently dropped but counted and reported through the `txn-metrics` topic.

**Filtering:**
```python
high_value_txns = transactions.filter(col("amount") > 10000)
```

**Tumbling window (5-minute, non-overlapping):**
```python
transactions.withWatermark("timestamp", "10 seconds") \
    .groupBy(window(col("timestamp"), "5 minutes"), col("user_id")) \
    .agg(count("*"), sum("amount"))
```

**Sliding window (10-minute, slides every 2 minutes):**
```python
transactions.withWatermark("timestamp", "10 seconds") \
    .groupBy(window(col("timestamp"), "10 minutes", "2 minutes"), col("user_id")) \
    .agg(count("*"), collect_list("location"))
```

### Fraud Detection

Detection is split into a rule layer and an ML layer. The final score combines both:

```
fraud_score = 0.6 * rule_score + 0.4 * ml_score
```

An alert is generated when `fraud_score >= 0.40`.

**Rule layer** (`fraud_rules.py`, each rule unit-tested):

| Rule | Trigger condition | Score |
|---|---|---|
| Velocity | More than 10 txns for this user in the trailing 2-minute event-time window | +0.40 |
| Amount | Transaction > 3x this user's baseline average | +0.30 |
| Location | Transaction is not in the user's home city | +0.30 |
| Travel speed | Consecutive locations require > 800 km/h to reach | +0.35 |
| Off hours | Transaction between midnight and 5 AM IST | +0.20 |
| New merchant | First-ever transaction at this merchant for this user | +0.10 |
| Merchant risk | Merchant is in the high-risk flagged set | +0.10 |

The velocity window is anchored at each transaction's own event timestamp, not at processing time. This matters for fault tolerance: when the job restarts and replays a Kafka backlog from its checkpoint, every replayed transaction still sees only its true 2-minute neighbourhood, so recovery does not produce a wave of false velocity alerts.

**ML layer (XGBoost):**

A binary classifier over 9 features computed in `feature_engineering.py` (a pure-Python module shared with the unit tests):

| Feature | Description |
|---|---|
| `amount` | Transaction amount in INR |
| `hour_of_day` | 0-23 IST |
| `txn_count` | Transactions for this user in the trailing 2-minute window |
| `time_since_last` | Seconds since this user's previous transaction (capped at 9999) |
| `travel_speed` | km/h required to reach current city from last city (capped at 3000) |
| `is_new_merchant` | 1 if this is the user's first transaction at this merchant |
| `merchant_risk` | 1 if merchant is in the high-risk set |
| `distinct_locs` | 1 if transaction is in user's home city, 2 if away |
| `amount_ratio` | amount / user's baseline average (capped at 100) |

Training data: 15,000 normal transactions + 1,000 samples per fraud type, with distributions matched to the live generator (verified by unit tests). Each training run writes a classification report and feature importances to [docs/model_evaluation.md](docs/model_evaluation.md).

The `distinct_locs` feature is intentionally binary (1 = home city, 2 = away). A rolling city count would let a location_hop fraud city persist in the window and inflate scores for every normal transaction that follows; the binary home-city check avoids that false-positive cascade.

Top contributing features are extracted per-alert using SHAP values and included in the payload as `ml_top_reasons`.

**Alert severity:** HIGH ≥ 0.70, MEDIUM 0.55-0.70, LOW 0.40-0.55.

**Alert payload:**
```json
{
  "transaction_id": "txn_abc123",
  "user_id": "user_011",
  "amount": 3204.13,
  "location": "Kolkata",
  "merchant_id": "merch_042",
  "timestamp": "2026-06-11T19:42:13Z",
  "fraud_score": 0.618,
  "rule_score": 0.30,
  "ml_score": 0.997,
  "severity": "MEDIUM",
  "fraud_reasons": ["Transaction outside user's home city"],
  "ml_top_reasons": ["distinct_locs", "travel_speed"],
  "detection_method": "RULE+ML",
  "is_fraud_scenario": true,
  "fraud_type": "location_hop",
  "detected_at": "2026-06-11T19:42:23Z"
}
```

### Pipeline Metrics

Every micro-batch, the Spark job publishes one stats record to the `txn-metrics` topic:

```json
{
  "batch_id": 42,
  "ts": "2026-06-11T19:42:23.512Z",
  "txn_count": 198,
  "invalid_count": 0,
  "high_value_count": 3,
  "alert_count": 7,
  "total_amount": 612043.18,
  "processing_ms": 184
}
```

This gives the dashboard true denominators (real fraud rate = alerts / transactions), throughput, processing latency, and data-quality accounting (`invalid_count` of schema-rejected records), instead of estimates.

### Dashboard

Streamlit app at `http://localhost:8501`, consuming both `fraud-alerts` and `txn-metrics`, auto-refreshing every 2 seconds.

- KPI rows: transactions processed, throughput, high-value count, invalid records, alerts, true fraud rate, average score, median detection latency, severity breakdown
- Live alert feed with severity colour coding, expandable score breakdowns (rule reasons + SHAP factors), recommended actions, and per-user alert history
- Charts: pipeline throughput, alerts per minute by severity, alerts by city, detection method split, score distribution, fraud type breakdown, top users

---

## 7. Testing & CI

54 unit tests cover the components where correctness matters most:

| Test file | Covers |
|---|---|
| `test_fraud_rules.py` | Every rule's boundary conditions, score cap |
| `test_feature_engineering.py` | Haversine distances, travel speed, velocity window anchoring, cold start, eviction, caps |
| `test_fraud_scenarios.py` | Scenario invariants, fraud-rate statistics, generator/detector constant consistency |
| `test_train_model.py` | Training data shapes, per-pattern signal ranges, feature-name alignment |

```bash
pip install -r ml_model/requirements.txt -r requirements-dev.txt
pytest
ruff check .
```

GitHub Actions (`.github/workflows/ci.yml`) runs lint + tests on every push.

---

## 8. Scalability and Fault Tolerance

### Kafka partitioning

The `transactions` topic has 3 partitions keyed by `user_id`; Spark reads all 3 in parallel. To scale throughput:

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --alter --topic transactions --partitions 9
```

KRaft mode removes Zookeeper from the architecture entirely.

### Spark checkpointing

Each of the five queries has its own checkpoint directory under `output/checkpoints/`. If `spark-submit` crashes, restarting resumes from the last committed Kafka offsets with no data loss. Because the velocity rule is event-time anchored, replaying the downtime backlog does not cause false alerts.

### Adding workers

```bash
docker compose up -d --scale spark-worker=2
```

### Restart policies

All services use `restart: on-failure`. For surviving host reboots, change to `restart: always`.

### Production readiness and scaling path

The fraud-scoring stage intentionally runs on the Spark driver via `foreachBatch`: per-user rolling state and the XGBoost model live in one process, which is simple, testable, and more than fast enough at demo scale (~200 txns per 10-second batch scores in well under a second). The honest limits and the path beyond them:

1. **Driver-side state** is the first bottleneck at higher volume. The migration path is Spark's `applyInPandasWithState`, which shards per-user state across executors; `feature_engineering.py` is already a pure module with injectable state, so the scoring logic moves without rewriting.
2. **Seeded user profiles** (`user_profiles.json`) simulate a feature-store lookup. In production this becomes a real feature store or a Redis/keyed-state lookup.
3. **Kafka replication factor** is 1 for the single-broker demo; production would run ≥ 3 brokers with replication factor 3.
4. **Model rollout**: model.pkl is loaded at job start; production would version models and hot-swap via a model registry.

---

## 9. Useful Commands

```bash
# Follow per-batch fraud detection output
docker compose logs -f spark-submit

# Raise the fraud rate for a demo burst (edit .env or override inline)
FRAUD_RATE=0.2 docker compose up -d generator

# Retrain the model (writes model.pkl + docs/model_evaluation.md)
docker run --rm -v "$(pwd)/ml_model:/app/ml_model" -v "$(pwd)/docs:/app/docs" \
  fraud-spark:latest python3 /app/ml_model/train_model.py

# Send a malformed record and watch invalid_count tick up on the dashboard
docker exec -it kafka bash -c \
  'echo "not json" | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic transactions'

# Describe topic partition layout
docker exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 --describe --topic transactions

# View a fraud log batch
cat output/fraud_logs/$(date +%Y-%m-%d)/batch-000010.json | python -m json.tool

# Stop everything / full reset
docker compose down
docker compose down && rm -rf output/
```

---

## 10. Rubric Mapping

| Criterion | Implementation |
|---|---|
| Problem Understanding (5) | Section 1: batch vs stream comparison, why Kafka and Spark Structured Streaming |
| Data Ingestion (8) | `transaction_producer.py`: 20 txn/s, 500 users, 4 fraud patterns with real bursts, partition keying by user |
| Stream Processing (10) | 5 concurrent queries: filtering, per-user aggregation, tumbling window, sliding window, fraud scoring |
| Fraud Logic (8) | 7 unit-tested rules with event-time velocity; XGBoost with SHAP attribution; combined scoring |
| Real-Time Output (7) | Dashboard with true pipeline metrics from `txn-metrics` + alert feed + 7 charts; dated JSON fraud logs |
| Implementation (5) | Docker Compose, pinned versions, `.env`-driven config, 54 unit tests, CI, clean module separation |
| Scalability (4) | 3 Kafka partitions, per-query checkpointing, replay-safe velocity rule, `--scale spark-worker=N`, documented scaling path |
| Documentation & Demo (3) | This README, setup guide, demo walkthrough, generated model evaluation report, screenshots |

---

## 11. Screenshots

![Dashboard](docs/images/dashboard.png)

![Spark UI streaming queries](docs/images/spark_ui.png)
