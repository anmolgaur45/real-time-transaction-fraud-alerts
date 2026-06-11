from __future__ import annotations

import json

import streamlit as st


def _severity(score: float) -> tuple[str, str]:
    if score >= 0.70:
        return "HIGH", "#ff4444"
    if score >= 0.55:
        return "MEDIUM", "#ff8800"
    return "LOW", "#ffcc00"


def _recommended_action(score: float, amount: float) -> str:
    if score >= 0.70 and amount >= 50000:
        return "🚫 BLOCK — High-value, high-confidence fraud"
    if score >= 0.70:
        return "⏸️ HOLD — Flag for manual review"
    if score >= 0.55:
        return "🔐 Step-up authentication recommended"
    return "👁️ Monitor — Low confidence, log only"


def _parse_reasons(raw) -> list[str]:
    if isinstance(raw, list):
        return raw
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except Exception:
            return [raw]
    return []


def render_alerts_panel(alerts: list[dict], all_alerts: list[dict] | None = None):
    st.subheader("Live Fraud Alerts")

    if not alerts:
        st.info("No fraud alerts in current filter. Waiting for suspicious transactions…")
        return

    for alert in reversed(alerts[-50:]):
        score = float(alert.get("fraud_score", 0))
        severity, color = _severity(score)
        amount = float(alert.get("amount", 0))
        rule_score = float(alert.get("rule_score", 0))
        ml_score_val = float(alert.get("ml_score", 0))
        reasons = _parse_reasons(alert.get("fraud_reasons", []))
        ml_top = _parse_reasons(alert.get("ml_top_reasons", []))
        user_id = alert.get("user_id", "N/A")
        txn_id = alert.get("transaction_id", "N/A")

        # ── Alert card ─────────────────────────────────────────────────────────
        st.markdown(
            f"""
            <div style="
                border-left: 5px solid {color};
                padding: 8px 12px;
                margin: 6px 0;
                background: #1a1a2e;
                border-radius: 4px;
            ">
                <b style="color:{color}">[{severity}]</b>
                &nbsp;<b>{txn_id}</b>
                &nbsp;|&nbsp;User: <b>{user_id}</b>
                &nbsp;|&nbsp;Amount: <b>₹{amount:,.2f}</b>
                &nbsp;|&nbsp;Score: <b>{score:.2f}</b>
                &nbsp;|&nbsp;Method: {alert.get('detection_method', 'N/A')}<br/>
                <small style="color:#aaa">
                    📍 {alert.get('location', 'N/A')}
                    &nbsp;·&nbsp;{alert.get('detected_at', 'N/A')}
                    &nbsp;·&nbsp;{', '.join(reasons) if reasons else 'No specific rules triggered'}
                </small>
            </div>
            """,
            unsafe_allow_html=True,
        )

        # ── Expandable detail panel ────────────────────────────────────────────
        with st.expander(f"Details & Context — {txn_id}", expanded=False):
            col_a, col_b = st.columns(2)

            with col_a:
                st.markdown("**Score Breakdown**")
                rule_pct = int(rule_score * 100)
                ml_pct = int(ml_score_val * 100)
                st.markdown(
                    f"Rule score: **{rule_score:.2f}** "
                    f"{'█' * (rule_pct // 10)}{'░' * (10 - rule_pct // 10)}"
                )
                for r in reasons:
                    st.markdown(f"&nbsp;&nbsp;• {r}")
                st.markdown(
                    f"ML score: **{ml_score_val:.2f}** "
                    f"{'█' * (ml_pct // 10)}{'░' * (10 - ml_pct // 10)}"
                )
                if ml_top:
                    st.markdown(f"&nbsp;&nbsp;Top factors: `{'`, `'.join(ml_top)}`")
                st.markdown(f"**Final score: {score:.2f}**")

            with col_b:
                st.markdown("**Recommended Action**")
                st.info(_recommended_action(score, amount))

                fraud_type = alert.get("fraud_type", "")
                is_fraud = alert.get("is_fraud_scenario", False)
                if fraud_type:
                    label = fraud_type.replace("_", " ").title()
                    verdict = "✅ Correctly flagged" if is_fraud else "⚠️ False positive"
                    st.markdown(f"**Ground truth:** `{label}` ({verdict})")

            # User's 5 most recent alerts from the full buffer
            if all_alerts:
                user_history = [
                    a for a in all_alerts
                    if a.get("user_id") == user_id
                    and a.get("transaction_id") != txn_id
                ][-5:]
                if user_history:
                    st.markdown("**Recent alerts for this user**")
                    import pandas as pd
                    rows = []
                    for h in reversed(user_history):
                        h_score = float(h.get("fraud_score", 0))
                        h_sev, _ = _severity(h_score)
                        rows.append({
                            "Time": h.get("detected_at", "")[-8:],
                            "Amount": f"₹{float(h.get('amount', 0)):,.0f}",
                            "Score": f"{h_score:.2f}",
                            "Severity": h_sev,
                            "Location": h.get("location", ""),
                        })
                    st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
