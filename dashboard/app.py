from __future__ import annotations

import json
import logging
import os
import sys
import time
from datetime import datetime, timezone, timedelta

import streamlit as st
from kafka import KafkaConsumer, TopicPartition
from kafka.errors import NoBrokersAvailable

sys.path.insert(0, "/app/dashboard")
from components.alerts_panel import render_alerts_panel
from components.metrics_panel import render_metrics_panel
from components.charts import render_charts

logging.basicConfig(level=logging.WARNING, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:29092")
KAFKA_TOPIC_ALERTS = os.getenv("KAFKA_TOPIC_ALERTS", "fraud-alerts")
KAFKA_TOPIC_METRICS = os.getenv("KAFKA_TOPIC_METRICS", "txn-metrics")
MAX_ALERTS_STORED = 10000
MAX_METRICS_STORED = 2000
POLL_INTERVAL_S = 2
BUFFER_LOOKBACK_MIN = 10

st.set_page_config(
    page_title="Real-Time Fraud Detection Dashboard",
    page_icon="🔍",
    layout="wide",
    initial_sidebar_state="expanded",
)


def _init_session_state() -> None:
    defaults = {
        "alerts": [],
        "metrics": [],
        "total_received": 0,
        "total_txns": 0,
        "total_invalid": 0,
        "total_high_value": 0,
        "start_time": time.time(),
    }
    for key, value in defaults.items():
        st.session_state.setdefault(key, value)


def get_or_create_consumer() -> KafkaConsumer | None:
    """Create one KafkaConsumer per session, assigned to both the alerts and
    metrics topics and seeked back BUFFER_LOOKBACK_MIN minutes."""
    if "kafka_consumer" not in st.session_state:
        _init_session_state()
        try:
            consumer = KafkaConsumer(
                bootstrap_servers=KAFKA_BROKER,
                auto_offset_reset="latest",
                enable_auto_commit=False,
                group_id=None,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                request_timeout_ms=5000,
                session_timeout_ms=10000,
            )
            partitions = [
                TopicPartition(KAFKA_TOPIC_ALERTS, 0),
                TopicPartition(KAFKA_TOPIC_METRICS, 0),
            ]
            consumer.assign(partitions)
            lookback_ms = int(
                (datetime.now(timezone.utc) - timedelta(minutes=BUFFER_LOOKBACK_MIN)).timestamp() * 1000
            )
            offsets = consumer.offsets_for_times({tp: lookback_ms for tp in partitions})
            for tp in partitions:
                if offsets.get(tp) is not None:
                    consumer.seek(tp, offsets[tp].offset)
                else:
                    consumer.seek_to_end(tp)
            st.session_state.kafka_consumer = consumer
            log.warning(
                "Kafka consumer ready for topics '%s', '%s'",
                KAFKA_TOPIC_ALERTS, KAFKA_TOPIC_METRICS,
            )
        except NoBrokersAvailable:
            st.session_state.kafka_consumer = None
    return st.session_state.kafka_consumer


def poll_kafka(consumer: KafkaConsumer) -> None:
    """Poll both topics and route records into session state."""
    try:
        records = consumer.poll(timeout_ms=200, max_records=500)
        for tp, partition_records in records.items():
            for record in partition_records:
                if tp.topic == KAFKA_TOPIC_METRICS:
                    _ingest_metric(record.value)
                else:
                    _ingest_alert(record.value)
        if len(st.session_state.alerts) > MAX_ALERTS_STORED:
            st.session_state.alerts = st.session_state.alerts[-MAX_ALERTS_STORED:]
        if len(st.session_state.metrics) > MAX_METRICS_STORED:
            st.session_state.metrics = st.session_state.metrics[-MAX_METRICS_STORED:]
    except Exception as exc:
        log.warning("Kafka poll error: %s", exc)


def _ingest_alert(alert: dict) -> None:
    st.session_state.total_received += 1
    cutoff = datetime.now(timezone.utc) - timedelta(minutes=BUFFER_LOOKBACK_MIN)
    try:
        ts = datetime.fromisoformat(alert.get("detected_at", "").replace("Z", "+00:00"))
        if ts < cutoff:
            return
    except Exception:
        pass
    st.session_state.alerts.append(alert)


def _ingest_metric(metric: dict) -> None:
    st.session_state.metrics.append(metric)
    st.session_state.total_txns += int(metric.get("txn_count", 0))
    st.session_state.total_invalid += int(metric.get("invalid_count", 0))
    st.session_state.total_high_value += int(metric.get("high_value_count", 0))


def _within_minutes(ts_str: str, minutes: int) -> bool:
    try:
        ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
        return ts >= datetime.now(timezone.utc) - timedelta(minutes=minutes)
    except Exception:
        return True


def _score_to_severity(score: float) -> str:
    if score >= 0.70:
        return "HIGH"
    if score >= 0.55:
        return "MEDIUM"
    return "LOW"


def main():
    consumer = get_or_create_consumer()
    _init_session_state()

    if consumer is not None:
        poll_kafka(consumer)

    alerts: list[dict] = st.session_state.alerts
    metrics: list[dict] = st.session_state.metrics
    total_alerts = st.session_state.total_received

    st.title("Real-Time Fraud Detection Dashboard")
    st.caption(
        f"Last refreshed: {datetime.now(timezone.utc).strftime('%H:%M:%S UTC')} "
        f"· Kafka: `{KAFKA_BROKER}` · Topics: `{KAFKA_TOPIC_ALERTS}`, `{KAFKA_TOPIC_METRICS}`"
    )

    # ── Pre-compute metrics ────────────────────────────────────────────────────
    alerts_5min = [a for a in alerts if _within_minutes(a.get("detected_at") or a.get("timestamp", ""), 5)]
    metrics_5min = [m for m in metrics if _within_minutes(m.get("ts", ""), 5)]
    metrics_1min = [m for m in metrics if _within_minutes(m.get("ts", ""), 1)]

    txns_5min = sum(int(m.get("txn_count", 0)) for m in metrics_5min)
    alerts_from_metrics_5min = sum(int(m.get("alert_count", 0)) for m in metrics_5min)
    # True fraud rate: pipeline alert count over pipeline transaction count
    fraud_rate = (alerts_from_metrics_5min / txns_5min * 100) if txns_5min else 0.0
    throughput = sum(int(m.get("txn_count", 0)) for m in metrics_1min) / 60.0

    # Detection latency: txn timestamp -> detected_at (median, seconds)
    latencies = []
    for a in alerts:
        try:
            ts_str = a["timestamp"].replace("Z", "+00:00").replace(" ", "T")
            ts = datetime.fromisoformat(ts_str)
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            det = datetime.fromisoformat(a["detected_at"].replace("Z", "+00:00"))
            diff = (det - ts).total_seconds()
            if 0 <= diff <= 300:
                latencies.append(diff)
        except Exception:
            pass
    median_latency = sorted(latencies)[len(latencies) // 2] if latencies else 0.0

    high_c = sum(1 for a in alerts if float(a.get("fraud_score", 0)) >= 0.70)
    med_c = sum(1 for a in alerts if 0.55 <= float(a.get("fraud_score", 0)) < 0.70)
    low_c = sum(1 for a in alerts if float(a.get("fraud_score", 0)) < 0.55)
    avg_score = (
        sum(float(a.get("fraud_score", 0)) for a in alerts) / len(alerts)
        if alerts else 0.0
    )

    # ── Sidebar ────────────────────────────────────────────────────────────────
    with st.sidebar:
        st.header("System Status")
        kafka_ok = consumer is not None
        st.markdown(f"**Kafka:** {'✅ Connected' if kafka_ok else '❌ Unavailable'}")
        st.markdown(f"**Alerts in buffer:** {len(alerts)}")
        st.markdown(f"**Batches observed:** {len(metrics)}")
        st.divider()

        st.markdown("**Controls**")
        auto_refresh = st.checkbox("Auto-refresh (every 2s)", value=True)
        st.divider()

        st.markdown("**Filters**")
        severity_filter = st.multiselect(
            "Severity",
            ["HIGH", "MEDIUM", "LOW"],
            default=["HIGH", "MEDIUM", "LOW"],
        )
        method_filter = st.multiselect(
            "Detection method",
            ["RULE", "ML", "RULE+ML", "COMBINED"],
            default=["RULE", "ML", "RULE+ML", "COMBINED"],
        )
        st.divider()
        st.markdown(f"🔴 HIGH: **{high_c}** · 🟠 MED: **{med_c}** · 🟡 LOW: **{low_c}**")

    if not kafka_ok:
        st.error("Cannot connect to Kafka broker. Check that all containers are running.")
        if auto_refresh:
            time.sleep(POLL_INTERVAL_S)
            st.rerun()
        return

    filtered_alerts = [
        a for a in alerts
        if _score_to_severity(float(a.get("fraud_score", 0))) in severity_filter
        and a.get("detection_method", "RULE") in method_filter
    ]

    # ── Metrics ────────────────────────────────────────────────────────────────
    render_metrics_panel(
        total_txns=st.session_state.total_txns,
        throughput=throughput,
        high_value_count=st.session_state.total_high_value,
        invalid_count=st.session_state.total_invalid,
        alerts_last_5min=len(alerts_5min),
        fraud_rate=fraud_rate,
        avg_fraud_score=avg_score,
        median_latency_s=median_latency,
        high_count=high_c,
        med_count=med_c,
        low_count=low_c,
        total_alerts=total_alerts,
    )

    st.divider()

    render_alerts_panel(filtered_alerts, all_alerts=alerts)

    st.divider()

    render_charts(alerts, metrics)

    if auto_refresh:
        time.sleep(POLL_INTERVAL_S)
        st.rerun()


if __name__ == "__main__":
    main()
