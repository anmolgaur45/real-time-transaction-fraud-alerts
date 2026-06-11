"""
Main Spark Structured Streaming job.

Five concurrent streaming queries:
  1. High-value filter (amount > 10,000)       -> console sink (append)
  2. Per-user running aggregation              -> console sink (update)
  3. Tumbling window (5 min)                   -> console sink (update)
  4. Sliding window (10 min / 2 min)           -> console sink (update)
  5. Fraud detection (rules + ML)              -> foreachBatch
       -> Kafka fraud-alerts topic (alerts)
       -> Kafka txn-metrics topic (per-batch pipeline stats)
       -> dated JSON fraud log files

Fraud scoring runs on the driver via foreachBatch: per-user rolling state and
the XGBoost model stay in one process, which is simple and correct at demo
scale. The README documents the migration path to distributed stateful
processing (applyInPandasWithState) for production volumes.
"""
from __future__ import annotations

import logging
import os
import sys

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, from_json, count, sum as _sum, avg
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    BooleanType, TimestampType,
)

from window_analytics import tumbling_window_aggregation, sliding_window_aggregation
from fraud_ml_model import FraudMLModel

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
)
log = logging.getLogger(__name__)

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:29092")
KAFKA_TOPIC_TRANSACTIONS = os.getenv("KAFKA_TOPIC_TRANSACTIONS", "transactions")
KAFKA_TOPIC_ALERTS = os.getenv("KAFKA_TOPIC_ALERTS", "fraud-alerts")
KAFKA_TOPIC_METRICS = os.getenv("KAFKA_TOPIC_METRICS", "txn-metrics")
CHECKPOINT_BASE = os.getenv("CHECKPOINT_DIR", "/app/output/checkpoints")
OUTPUT_DIR = os.getenv("OUTPUT_DIR", "/app/output/fraud_logs")
FRAUD_THRESHOLD = float(os.getenv("FRAUD_SCORE_THRESHOLD", "0.40"))
HIGH_VALUE_THRESHOLD = float(os.getenv("HIGH_VALUE_THRESHOLD", "10000"))

TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("location", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("merchant_id", StringType(), True),
    StructField("transaction_type", StringType(), True),
    StructField("card_type", StringType(), True),
    StructField("is_fraud_scenario", BooleanType(), True),
    StructField("fraud_type", StringType(), True),
])


def create_spark_session() -> SparkSession:
    spark_master = os.getenv("SPARK_MASTER", "spark://spark-master:7077")
    jar_dir = "/app/jars"
    jars = ",".join([
        f"{jar_dir}/spark-sql-kafka-0-10_2.12-3.5.3.jar",
        f"{jar_dir}/kafka-clients-3.5.1.jar",
        f"{jar_dir}/spark-token-provider-kafka-0-10_2.12-3.5.3.jar",
        f"{jar_dir}/commons-pool2-2.11.1.jar",
    ])
    return (
        SparkSession.builder
        .appName("RealTimeFraudDetection")
        .master(spark_master)
        .config("spark.jars", jars)
        .config("spark.sql.shuffle.partitions", "3")
        .config("spark.driver.memory", "1g")
        .config("spark.executor.memory", "2g")
        .getOrCreate()
    )


def read_kafka_stream(spark: SparkSession) -> DataFrame:
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC_TRANSACTIONS)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )


def parse_transactions(raw_df: DataFrame) -> DataFrame:
    """Parse Kafka JSON and tag each row with is_valid instead of silently
    dropping malformed records, so the pipeline can account for them."""
    parsed = raw_df.select(
        from_json(col("value").cast("string"), TRANSACTION_SCHEMA).alias("data")
    ).select("data.*")

    return (
        parsed
        .withColumn(
            "is_valid",
            col("transaction_id").isNotNull()
            & col("user_id").isNotNull()
            & col("amount").isNotNull()
            & (col("amount") > 0),
        )
        .withColumn("timestamp", col("timestamp").cast(TimestampType()))
    )


def make_fraud_batch_processor(ml_model: FraudMLModel):
    """
    Returns a foreachBatch function.

    Closure captures serialisable primitives (model bytes) plus a
    UserStateStore that persists rolling per-user state across batches
    on the driver.
    """
    import io
    import joblib as _joblib

    from feature_engineering import UserStateStore, STATE_WINDOW, FEATURE_NAMES

    # Serialise ML model for safe cross-process transport
    _buf = io.BytesIO()
    _joblib.dump(ml_model._model, _buf)
    _model_bytes = _buf.getvalue()

    # Per-user baselines written by the generator at startup
    _profiles: dict = {}
    try:
        import json as _json
        with open("/app/output/user_profiles.json") as _f:
            _profiles = _json.load(_f)
        log.info("Loaded %d user profiles from user_profiles.json", len(_profiles))
    except Exception as _exc:
        log.warning("No user_profiles.json (%s), falling back to rolling averages", _exc)

    _store = UserStateStore(profiles=_profiles)

    def process_batch(batch_df: DataFrame, batch_id: int):
        import io
        import json
        import os
        import sys
        import time
        import numpy as np
        import joblib
        from datetime import datetime, timezone

        sys.path.insert(0, "/app/stream_processor")
        from fraud_rules import apply_rules as _apply_rules
        from feature_engineering import compute_features

        if batch_df.isEmpty():
            return

        t_start = time.monotonic()

        _cache = process_batch.__dict__
        if "model" not in _cache:
            _cache["model"] = joblib.load(io.BytesIO(_model_bytes))
        model = _cache["model"]

        rows = batch_df.collect()
        valid_rows = [r for r in rows if r["is_valid"]]
        invalid_count = len(rows) - len(valid_rows)
        high_value_count = sum(1 for r in valid_rows if (r["amount"] or 0) > HIGH_VALUE_THRESHOLD)
        total_amount = sum((r["amount"] or 0.0) for r in valid_rows)

        now_utc = datetime.now(timezone.utc)

        # Snapshot merchants BEFORE recording so new-merchant is vs. history
        known_merchants = _store.snapshot_known_merchants()

        for row in valid_rows:
            ts = row["timestamp"] or now_utc
            _store.record(
                row["user_id"], ts, row["amount"] or 0.0,
                row["location"] or "", row["merchant_id"] or "",
            )
        _store.evict(now_utc - STATE_WINDOW)

        fraud_records = []
        for row in valid_rows:
            feats = compute_features(
                {
                    "user_id": row["user_id"],
                    "amount": row["amount"],
                    "location": row["location"],
                    "merchant_id": row["merchant_id"],
                    "timestamp": row["timestamp"],
                },
                _store, now_utc, known_merchants,
            )

            rule_score, reasons = _apply_rules(feats.rule_ctx)

            x = np.array([feats.vector], dtype=np.float32)
            try:
                ml_score = float(model.predict_proba(x)[0][1])
            except Exception:
                ml_score = 0.0

            fraud_score = round(0.6 * rule_score + 0.4 * ml_score, 4)
            if fraud_score < FRAUD_THRESHOLD:
                continue

            # SHAP top-3 feature contributors (best-effort, alerts only)
            ml_top_reasons: list[str] = []
            try:
                if "shap_explainer" not in _cache:
                    import shap
                    _cache["shap_explainer"] = shap.TreeExplainer(model)
                sv = _cache["shap_explainer"].shap_values(x)
                if isinstance(sv, list):
                    sv = sv[1][0]        # older SHAP API: list[class0, class1]
                elif sv.ndim == 3:
                    sv = sv[0, :, 1]     # newer SHAP API: (samples, features, classes)
                else:
                    sv = sv[0]
                top3 = sorted(range(len(sv)), key=lambda i: abs(sv[i]), reverse=True)[:3]
                ml_top_reasons = [FEATURE_NAMES[i] for i in top3]
            except Exception:
                pass

            if rule_score > 0 and ml_score > 0:
                method = "RULE+ML"
            elif rule_score > 0:
                method = "RULE"
            elif ml_score > 0.5:
                method = "ML"
            else:
                method = "COMBINED"

            if fraud_score >= 0.70:
                severity = "HIGH"
            elif fraud_score >= 0.55:
                severity = "MEDIUM"
            else:
                severity = "LOW"

            fraud_records.append({
                "transaction_id": row["transaction_id"],
                "user_id": row["user_id"],
                "amount": row["amount"] or 0.0,
                "location": row["location"] or "",
                "merchant_id": row["merchant_id"] or "",
                "timestamp": str(row["timestamp"]),
                "fraud_score": fraud_score,
                "rule_score": round(rule_score, 4),
                "ml_score": round(ml_score, 4),
                "severity": severity,
                "fraud_reasons": reasons,
                "ml_top_reasons": ml_top_reasons,
                "detection_method": method,
                "detected_at": now_utc.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
                "is_fraud_scenario": bool(row["is_fraud_scenario"]) if row["is_fraud_scenario"] is not None else False,
                "fraud_type": row["fraud_type"] or "",
            })

        processing_ms = int((time.monotonic() - t_start) * 1000)
        log.info(
            "Batch %d: %d txns (%d invalid, %d high-value) -> %d fraud alerts in %d ms",
            batch_id, len(rows), invalid_count, high_value_count,
            len(fraud_records), processing_ms,
        )

        # ── Publish to Kafka: alerts + per-batch pipeline metrics ──────────────
        def _get_producer():
            if "producer" not in _cache:
                from kafka import KafkaProducer
                _cache["producer"] = KafkaProducer(
                    bootstrap_servers=KAFKA_BROKER,
                    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                    key_serializer=lambda k: k.encode("utf-8"),
                )
            return _cache["producer"]

        try:
            producer = _get_producer()
            for rec in fraud_records:
                producer.send(KAFKA_TOPIC_ALERTS, key=rec["user_id"], value=rec)
            producer.send(KAFKA_TOPIC_METRICS, key="metrics", value={
                "batch_id": batch_id,
                "ts": now_utc.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
                "txn_count": len(valid_rows),
                "invalid_count": invalid_count,
                "high_value_count": high_value_count,
                "alert_count": len(fraud_records),
                "total_amount": round(total_amount, 2),
                "processing_ms": processing_ms,
            })
            producer.flush()
        except Exception as exc:
            log.warning("Kafka write failed: %s", exc)
            _cache.pop("producer", None)

        # ── Persist fraud logs to dated JSON files ─────────────────────────────
        if fraud_records:
            try:
                date_str = now_utc.strftime("%Y-%m-%d")
                log_dir = os.path.join(OUTPUT_DIR, date_str)
                os.makedirs(log_dir, exist_ok=True)
                log_file = os.path.join(log_dir, f"batch-{batch_id:06d}.json")
                with open(log_file, "w") as fh:
                    for rec in fraud_records:
                        fh.write(json.dumps(rec) + "\n")
            except Exception as exc:
                log.warning("File write failed: %s", exc)

    return process_batch


def _console_sink(df: DataFrame, name: str, mode: str, trigger_s: int, num_rows: int = 5):
    return (
        df.writeStream
        .queryName(name)
        .format("console")
        .option("truncate", "false")
        .option("numRows", str(num_rows))
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/{name}")
        .outputMode(mode)
        .trigger(processingTime=f"{trigger_s} seconds")
        .start()
    )


def main():
    log.info("Initialising Spark session...")
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    log.info("Loading ML model...")
    ml_model = FraudMLModel("/app/ml_model/model.pkl")

    log.info("Reading from Kafka topic '%s'...", KAFKA_TOPIC_TRANSACTIONS)
    raw_df = read_kafka_stream(spark)
    parsed = parse_transactions(raw_df)
    transactions = parsed.filter(col("is_valid")).drop("is_valid")

    # ── Query 1: Event filtering (high-value transactions) ─────────────────────
    high_value_txns = transactions.filter(col("amount") > HIGH_VALUE_THRESHOLD).select(
        "transaction_id", "user_id", "amount", "location", "timestamp"
    )
    _console_sink(high_value_txns, "high-value-filter", "append", 30)
    log.info("Query 1 started: high-value filter (> %.0f) -> console", HIGH_VALUE_THRESHOLD)

    # ── Query 2: Per-user running aggregation ──────────────────────────────────
    user_agg = (
        transactions
        .withWatermark("timestamp", "10 seconds")
        .groupBy("user_id")
        .agg(
            count("*").alias("txn_count"),
            _sum("amount").alias("total_amount"),
            avg("amount").alias("avg_amount"),
        )
    )
    _console_sink(user_agg, "user-aggregation", "update", 60)
    log.info("Query 2 started: per-user aggregation -> console")

    # ── Queries 3 + 4: Tumbling and sliding windows ────────────────────────────
    _console_sink(tumbling_window_aggregation(transactions), "tumbling-window", "update", 60)
    log.info("Query 3 started: 5-min tumbling window -> console")

    _console_sink(sliding_window_aggregation(transactions), "sliding-window", "update", 60)
    log.info("Query 4 started: 10-min/2-min sliding window -> console")

    # ── Query 5: Fraud detection via foreachBatch ──────────────────────────────
    process_batch = make_fraud_batch_processor(ml_model)
    (
        parsed.writeStream
        .queryName("fraud-detection")
        .foreachBatch(process_batch)
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/fraud-main")
        .trigger(processingTime="10 seconds")
        .start()
    )
    log.info("Query 5 started: fraud detection -> Kafka + JSON logs")

    log.info("All 5 streaming queries running. Awaiting termination...")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
