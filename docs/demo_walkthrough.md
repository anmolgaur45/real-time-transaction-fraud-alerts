# Demo Walkthrough

Step-by-step script for presenting the Real-Time Fraud Detection System.

---

## Step 1 — Start the System

```powershell
.\scripts\start.ps1     # or: docker compose up -d
```

Wait ~30 seconds for all services to become healthy:

```bash
docker compose ps
# Expected: all containers Up (kafka shows "healthy", kafka-init exited 0)
```

---

## Step 2 — Show Kafka Topics Being Created

```bash
docker compose logs kafka-init
```

Expected output:
```
Creating Kafka topics...
Created topic transactions.
Created topic fraud-alerts.
Created topic txn-metrics.
Topics created:
fraud-alerts
transactions
txn-metrics
```

**Talking point:** `transactions` has 3 partitions keyed by `user_id` for parallel processing. `txn-metrics` carries per-batch pipeline stats to the dashboard. KRaft mode, no Zookeeper.

---

## Step 3 — Show the Generator Producing

```bash
docker compose logs -f generator
```

Expected output (live):
```
[INFO] Sent 5500 transactions so far
[INFO] Rapid-fire burst: 10 txns for user_213
```

**Talking point:** 20 transactions/second across 500 users in 15 Indian cities. 3% of picks are fraud scenarios; rapid-fire emits genuine bursts of 8-12 transactions.

---

## Step 4 — Open Spark UI

Navigate to **http://localhost:8080**, click the running application, open the **Structured Streaming** tab.

Show the 5 named queries:
- `high-value-filter` (event filtering)
- `user-aggregation` (per-user aggregation)
- `tumbling-window` (5-min fixed windows)
- `sliding-window` (10-min/2-min overlapping windows)
- `fraud-detection` (rules + ML via foreachBatch)

**Talking point:** filtering, aggregation, both window types, and fraud scoring all running concurrently against the same Kafka stream.

---

## Step 5 — Open the Dashboard

Navigate to **http://localhost:8501**

Show:
- **Pipeline row**: transactions processed, throughput, high-value count, invalid records (all true counts from the `txn-metrics` topic, not estimates)
- **Fraud row**: alerts in last 5 min, true fraud rate, average score, median detection latency
- **Live alert feed**: severity colour coding; expand an alert to show rule reasons, SHAP factors, recommended action, and the user's alert history
- **Charts**: throughput, alerts per minute by severity, by city, score distribution, fraud type breakdown

---

## Step 6 — Trigger a Fraud Burst

Edit `.env`: set `FRAUD_RATE=0.2`, then:

```bash
docker compose up -d generator
```

Watch the dashboard. Within 10-15 seconds the alert count spikes, HIGH-severity location-hop alerts appear, and the fraud rate climbs.

**Talking point:** detection latency from transaction to dashboard alert is ~10 seconds, one Spark micro-batch interval. Reset `FRAUD_RATE=0.03` afterwards.

---

## Step 7 — Data Quality Accounting

Send a malformed record and watch the pipeline count it instead of silently dropping it:

```bash
docker exec -it kafka bash -c \
  'echo "not json" | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic transactions'
```

The "Invalid Records" metric on the dashboard ticks up within one batch.

---

## Step 8 — Show Fraud Log Files

```bash
ls output/fraud_logs/$(date +%Y-%m-%d)/
cat output/fraud_logs/$(date +%Y-%m-%d)/batch-000010.json | python -m json.tool | head -25
```

**Talking point:** every alert is persisted to dated JSON files, an audit trail for compliance.

---

## Step 9 — Fault Tolerance (Checkpointing)

```bash
docker compose stop spark-submit
# generator keeps producing into Kafka...
docker compose start spark-submit
docker compose logs -f spark-submit
```

**Talking points:**
- Processing resumes from the last committed Kafka offsets, no data loss.
- The velocity rule is anchored at event time, so replaying the downtime backlog does NOT cause a wave of false velocity alerts. Each replayed transaction sees only its true 2-minute neighbourhood.

---

## Step 10 — Partitioning and Scaling

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic transactions

docker compose up -d --scale spark-worker=2
# Spark UI -> Workers now shows 2
```

**Talking point:** partitions keyed by `user_id` preserve per-user ordering; workers scale with one command.

---

## Step 11 — Tests and CI (optional close)

```bash
pytest   # 54 unit tests over rules, features, scenarios, training data
```

**Talking point:** the detection logic is a pure-Python module shared between Spark and the test suite; CI runs lint + tests on every push.

---

## Reset After Demo

```bash
docker compose down
rm -rf output/checkpoints output/fraud_logs
```
