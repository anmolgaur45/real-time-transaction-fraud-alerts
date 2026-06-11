from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime

import pandas as pd
import plotly.express as px
import streamlit as st


def _severity_label(score: float) -> str:
    if score >= 0.70:
        return "HIGH"
    if score >= 0.55:
        return "MEDIUM"
    return "LOW"


def _render_throughput_chart(metrics: list[dict]):
    """Transactions vs alerts per minute, from true per-batch pipeline stats."""
    st.markdown("**Pipeline Throughput (Transactions vs Alerts per Minute)**")
    per_min: dict[str, dict[str, int]] = defaultdict(lambda: {"Transactions": 0, "Alerts": 0})
    for m in metrics:
        try:
            dt = datetime.fromisoformat(m.get("ts", "").replace("Z", "+00:00"))
            bucket = dt.strftime("%H:%M")
        except Exception:
            continue
        per_min[bucket]["Transactions"] += int(m.get("txn_count", 0))
        per_min[bucket]["Alerts"] += int(m.get("alert_count", 0))

    rows = [
        {"Minute": minute, "Series": series, "Count": count}
        for minute, counts in sorted(per_min.items())
        for series, count in counts.items()
    ]
    if not rows:
        return
    df = pd.DataFrame(rows)
    fig = px.line(
        df, x="Minute", y="Count", color="Series", markers=True,
        color_discrete_map={"Transactions": "#6699ff", "Alerts": "#ff4444"},
    )
    fig.update_layout(margin=dict(l=0, r=0, t=20, b=0), height=260)
    st.plotly_chart(fig, use_container_width=True)


def render_charts(all_alerts: list[dict], metrics: list[dict] | None = None):
    st.subheader("Analytics")

    if metrics:
        _render_throughput_chart(metrics)

    if not all_alerts:
        st.info("Waiting for data…")
        return

    # ── Row 1: Time-series (stacked by severity) + Geographic breakdown ────────
    col1, col2 = st.columns(2)

    with col1:
        st.markdown("**Alerts per Minute (by Severity)**")
        sev_by_min: dict[str, dict[str, int]] = defaultdict(lambda: {"HIGH": 0, "MEDIUM": 0, "LOW": 0})
        for a in all_alerts:
            ts_str = a.get("detected_at") or a.get("timestamp", "")
            try:
                dt = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
                bucket = dt.strftime("%H:%M")
            except Exception:
                continue
            sev = _severity_label(float(a.get("fraud_score", 0)))
            sev_by_min[bucket][sev] += 1

        if sev_by_min:
            rows = [
                {"Minute": minute, "Severity": sev, "Count": count}
                for minute, counts in sorted(sev_by_min.items())
                for sev, count in counts.items()
                if count > 0
            ]
            if rows:
                df = pd.DataFrame(rows)
                fig = px.bar(
                    df, x="Minute", y="Count", color="Severity", barmode="stack",
                    color_discrete_map={"HIGH": "#ff4444", "MEDIUM": "#ff8800", "LOW": "#ffcc00"},
                )
                fig.update_layout(margin=dict(l=0, r=0, t=20, b=0), height=260, showlegend=True)
                st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.markdown("**Alerts by City (Top 10)**")
        city_counts = Counter(a.get("location", "Unknown") for a in all_alerts if a.get("location"))
        top_cities = city_counts.most_common(10)
        if top_cities:
            city_df = pd.DataFrame(top_cities, columns=["City", "Alerts"])
            city_df = city_df.sort_values("Alerts")
            fig2 = px.bar(
                city_df, x="Alerts", y="City", orientation="h",
                color="Alerts", color_continuous_scale="Reds",
            )
            fig2.update_layout(
                margin=dict(l=0, r=0, t=20, b=0), height=260,
                coloraxis_showscale=False,
            )
            st.plotly_chart(fig2, use_container_width=True)

    # ── Row 2: Detection method donut + Score distribution histogram ───────────
    col3, col4 = st.columns(2)

    with col3:
        st.markdown("**Detection Method Breakdown**")
        method_counts = Counter(a.get("detection_method", "UNKNOWN") for a in all_alerts)
        if method_counts:
            method_df = pd.DataFrame(method_counts.items(), columns=["Method", "Count"])
            fig3 = px.pie(
                method_df, names="Method", values="Count", hole=0.5,
                color_discrete_sequence=px.colors.qualitative.Set2,
            )
            fig3.update_layout(margin=dict(l=0, r=0, t=20, b=0), height=260)
            st.plotly_chart(fig3, use_container_width=True)

    with col4:
        st.markdown("**Fraud Score Distribution**")
        scores = [float(a.get("fraud_score", 0)) for a in all_alerts]
        if scores:
            fig4 = px.histogram(
                x=scores, nbins=25,
                labels={"x": "Fraud Score", "y": "Count"},
                color_discrete_sequence=["#6699ff"],
            )
            fig4.add_vline(x=0.55, line_dash="dash", line_color="#ff8800",
                           annotation_text="MEDIUM", annotation_position="top right")
            fig4.add_vline(x=0.70, line_dash="dash", line_color="#ff4444",
                           annotation_text="HIGH", annotation_position="top right")
            fig4.update_layout(margin=dict(l=0, r=0, t=20, b=0), height=260, showlegend=False)
            st.plotly_chart(fig4, use_container_width=True)

    # ── Row 3: Fraud type breakdown + Top-10 users by alert count ─────────────
    col5, col6 = st.columns(2)

    with col5:
        st.markdown("**Fraud Type Breakdown (Ground Truth)**")
        type_counts: Counter = Counter()
        for a in all_alerts:
            ft = a.get("fraud_type") or ""
            if ft:
                type_counts[ft.replace("_", " ").title()] += 1
            else:
                reasons = a.get("fraud_reasons", [])
                if isinstance(reasons, str):
                    try:
                        import json
                        reasons = json.loads(reasons)
                    except Exception:
                        reasons = [reasons]
                for r in reasons:
                    if "rapid" in r.lower() or "velocity" in r.lower():
                        type_counts["Rapid Fire"] += 1
                    elif "₹" in r or "amount" in r.lower():
                        type_counts["High Amount"] += 1
                    elif "travel" in r.lower() or "city" in r.lower() or "km/h" in r.lower():
                        type_counts["Location Hop"] += 1
                    elif "midnight" in r.lower() or "AM" in r:
                        type_counts["Unusual Hour"] += 1
                    else:
                        type_counts["Other"] += 1

        if type_counts:
            bar_df = pd.DataFrame(type_counts.items(), columns=["Type", "Count"])
            fig5 = px.bar(
                bar_df.sort_values("Count", ascending=True),
                x="Count", y="Type", orientation="h",
                color="Type", color_discrete_sequence=px.colors.qualitative.Pastel,
            )
            fig5.update_layout(showlegend=False, margin=dict(l=0, r=0, t=20, b=0), height=260)
            st.plotly_chart(fig5, use_container_width=True)

    with col6:
        st.markdown("**Top 10 Users by Alert Count**")
        user_counts = Counter(a.get("user_id", "unknown") for a in all_alerts)
        top_users = user_counts.most_common(10)
        if top_users:
            user_df = pd.DataFrame(top_users, columns=["User ID", "Alerts"])
            user_df["Avg Score"] = [
                round(
                    sum(float(a.get("fraud_score", 0)) for a in all_alerts if a.get("user_id") == uid)
                    / max(cnt, 1),
                    3,
                )
                for uid, cnt in top_users
            ]
            st.dataframe(user_df, use_container_width=True, hide_index=True)
