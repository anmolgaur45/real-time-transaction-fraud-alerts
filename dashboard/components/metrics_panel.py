from __future__ import annotations

import streamlit as st


def render_metrics_panel(
    total_txns: int,
    throughput: float,
    high_value_count: int,
    invalid_count: int,
    alerts_last_5min: int,
    fraud_rate: float,
    avg_fraud_score: float,
    median_latency_s: float,
    high_count: int,
    med_count: int,
    low_count: int,
    total_alerts: int,
):
    st.subheader("Key Metrics")

    # Row 1 — Pipeline (true counts from the txn-metrics Kafka topic)
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Transactions Processed", f"{total_txns:,}",
              help="Sum of valid transactions across all Spark micro-batches observed")
    c2.metric("Throughput", f"{throughput:.1f} txn/s",
              help="Transactions per second over the last minute")
    c3.metric("High-Value Txns", f"{high_value_count:,}",
              help="Transactions above the high-value filter threshold (₹10,000)")
    c4.metric("Invalid Records", f"{invalid_count:,}",
              help="Malformed records rejected by schema validation")

    # Row 2 — Fraud detection
    c5, c6, c7, c8 = st.columns(4)
    c5.metric("Alerts (Last 5 min)", alerts_last_5min)
    c6.metric("Fraud Rate", f"{fraud_rate:.2f}%",
              help="Alerts ÷ transactions over the last 5 minutes (true pipeline counts)")
    c7.metric("Avg Fraud Score", f"{avg_fraud_score:.3f}")
    c8.metric("Detection Latency", f"{median_latency_s:.1f}s",
              help="Median time from transaction timestamp to alert (seconds)")

    # Row 3 — Severity breakdown + totals
    c9, c10, c11, c12 = st.columns(4)
    c9.metric("HIGH Severity", high_count, help="Fraud score ≥ 0.70")
    c10.metric("MEDIUM Severity", med_count, help="Fraud score 0.55–0.70")
    c11.metric("LOW Severity", low_count, help="Fraud score < 0.55")
    c12.metric("Total Alerts Received", f"{total_alerts:,}")
