"""
Rule-based fraud detection logic.

Each rule returns (score, [plain-English reason strings]).
apply_rules() accepts a context dict so adding rules never changes the call site.
Final rule score = sum of triggered rules, capped at 1.0.
"""
from __future__ import annotations
import os

VELOCITY_THRESHOLD = int(os.getenv("VELOCITY_THRESHOLD", "10"))
AMOUNT_MULTIPLIER = float(os.getenv("AMOUNT_MULTIPLIER", "3"))


def velocity_rule(txn_count: int) -> tuple[float, list[str]]:
    """Rapid-fire burst: too many transactions in the trailing 2-minute
    event-time window (anchored at the transaction's own timestamp, so
    checkpoint-replay backlogs do not trigger false positives)."""
    if txn_count > VELOCITY_THRESHOLD:
        return 0.40, [f"{txn_count} transactions in 2 minutes (limit: {VELOCITY_THRESHOLD})"]
    return 0.0, []


def amount_rule(amount: float, avg_amount: float) -> tuple[float, list[str]]:
    """Current amount is well above this user's rolling baseline."""
    if avg_amount > 0 and amount > AMOUNT_MULTIPLIER * avg_amount:
        ratio = amount / avg_amount
        return 0.30, [f"₹{amount:,.0f} is {ratio:.1f}× the usual average (₹{avg_amount:,.0f})"]
    return 0.0, []


def location_rule(distinct_locs: int) -> tuple[float, list[str]]:
    """Transaction outside the user's home city (distinct_locs=2 means away from home)."""
    if distinct_locs >= 2:
        return 0.30, ["Transaction outside user's home city"]
    return 0.0, []


def travel_speed_rule(
    travel_speed_kmh: float,
    prev_city: str = "",
    curr_city: str = "",
) -> tuple[float, list[str]]:
    """Consecutive transactions require physically impossible travel speed."""
    if travel_speed_kmh > 800:
        route = f"{prev_city} → {curr_city}" if prev_city and curr_city else "between locations"
        return 0.35, [f"Impossible travel: {travel_speed_kmh:.0f} km/h {route}"]
    return 0.0, []


def new_merchant_rule(is_new_merchant: bool, merchant_id: str = "") -> tuple[float, list[str]]:
    """First-ever transaction at this merchant for this user (post cold-start)."""
    if is_new_merchant:
        suffix = f" ({merchant_id})" if merchant_id else ""
        return 0.10, [f"First transaction at this merchant{suffix}"]
    return 0.0, []


def merchant_risk_rule(merchant_risk: float, merchant_id: str = "") -> tuple[float, list[str]]:
    """Transaction at a merchant flagged as high-risk."""
    if merchant_risk > 0:
        suffix = f" ({merchant_id})" if merchant_id else ""
        return 0.10, [f"High-risk merchant{suffix}"]
    return 0.0, []


def off_hours_rule(hour: int) -> tuple[float, list[str]]:
    """Transaction between midnight and 5 AM — statistically anomalous."""
    if 0 <= hour <= 5:
        return 0.20, [f"Transaction at {hour:02d}:xx (midnight–5 AM, unusual hours)"]
    return 0.0, []


def apply_rules(ctx: dict) -> tuple[float, list[str]]:
    """
    Evaluate all rules against a transaction context dict.

    Expected ctx keys:
        amount, avg_amount, txn_count, distinct_locs,
        travel_speed_kmh, prev_city, curr_city,
        is_new_merchant, merchant_risk, merchant_id, hour
    """
    total = 0.0
    reasons: list[str] = []

    rules = [
        velocity_rule(ctx.get("txn_count", 1)),
        amount_rule(ctx.get("amount", 0.0), ctx.get("avg_amount", 0.0)),
        location_rule(ctx.get("distinct_locs", 1)),
        travel_speed_rule(
            ctx.get("travel_speed_kmh", 0.0),
            ctx.get("prev_city", ""),
            ctx.get("curr_city", ""),
        ),
        new_merchant_rule(ctx.get("is_new_merchant", False), ctx.get("merchant_id", "")),
        merchant_risk_rule(ctx.get("merchant_risk", 0.0), ctx.get("merchant_id", "")),
        off_hours_rule(ctx.get("hour", 12)),
    ]

    for score, rule_reasons in rules:
        total += score
        reasons.extend(rule_reasons)

    return min(total, 1.0), reasons
