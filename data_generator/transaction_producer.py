import json
import logging
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone, timedelta

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

from fraud_scenarios import USERS, pick_scenario, get_user_home_city, get_user_normal_amount

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
log = logging.getLogger(__name__)

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC_TRANSACTIONS", "transactions")
TXN_RATE = int(os.getenv("TXN_RATE", "20"))
FRAUD_RATE = float(os.getenv("FRAUD_RATE", "0.03"))

RAPID_FIRE_GAP_S = 0.3  # spacing between burst transactions


def _write_user_profiles() -> None:
    """Pre-seed all user baselines and write to /app/output/user_profiles.json.

    Spark reads this file at streaming-job startup so it has per-user baselines
    from the very first transaction, simulating a feature-store lookup.
    """
    profiles = {
        uid: {
            "home_city": get_user_home_city(uid),
            "avg_amount": get_user_normal_amount(uid),
        }
        for uid in USERS
    }
    try:
        os.makedirs("/app/output", exist_ok=True)
        path = "/app/output/user_profiles.json"
        with open(path, "w") as fh:
            json.dump(profiles, fh)
        log.info("User profiles written to %s (%d users)", path, len(profiles))
    except Exception as exc:
        log.warning("Could not write user profiles: %s", exc)


def create_producer(retries: int = 10, delay: int = 5) -> KafkaProducer:
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks="all",
                retries=3,
                linger_ms=5,
            )
            log.info("Connected to Kafka broker at %s", KAFKA_BROKER)
            return producer
        except NoBrokersAvailable:
            log.warning("Kafka not ready (attempt %d/%d), retrying in %ds...", attempt, retries, delay)
            time.sleep(delay)
    raise RuntimeError(f"Could not connect to Kafka at {KAFKA_BROKER} after {retries} attempts")


def build_transaction(user_id: str, scenario: dict) -> dict:
    now = datetime.now(timezone.utc)

    override_hour = scenario.pop("_override_hour", None)
    if override_hour is not None:
        # _override_hour is IST; convert to UTC (UTC = IST - 5h30m)
        utc_minutes = override_hour * 60 - 330
        if utc_minutes < 0:
            utc_minutes += 24 * 60
            now = (now - timedelta(days=1)).replace(
                hour=utc_minutes // 60, minute=utc_minutes % 60, second=0, microsecond=0
            )
        else:
            now = now.replace(
                hour=utc_minutes // 60, minute=utc_minutes % 60, second=0, microsecond=0
            )

    return {
        "transaction_id": f"txn_{uuid.uuid4().hex}",
        "user_id": user_id,
        "amount": scenario["amount"],
        "location": scenario["location"],
        "timestamp": now.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        "merchant_id": scenario["merchant_id"],
        "transaction_type": scenario["transaction_type"],
        "card_type": scenario["card_type"],
        "is_fraud_scenario": scenario["is_fraud_scenario"],
        "fraud_type": scenario.get("fraud_type"),
    }


def _install_sigterm_handler() -> None:
    """docker stop sends SIGTERM; convert it to SystemExit so the finally
    block flushes and closes the producer cleanly."""
    def _handler(signum, frame):
        log.info("SIGTERM received, shutting down")
        sys.exit(0)
    signal.signal(signal.SIGTERM, _handler)


def main():
    log.info(
        "Starting transaction producer | rate=%d/s | fraud_rate=%.1f%% | users=%d",
        TXN_RATE, FRAUD_RATE * 100, len(USERS),
    )
    _install_sigterm_handler()
    _write_user_profiles()
    producer = create_producer()

    sleep_interval = 1.0 / TXN_RATE
    total_sent = 0

    try:
        while True:
            user_id = random.choice(USERS)
            transactions = pick_scenario(user_id, FRAUD_RATE)
            burst = len(transactions) > 1

            for scenario in transactions:
                txn = build_transaction(user_id, scenario)
                producer.send(topic=KAFKA_TOPIC, key=user_id, value=txn)
                total_sent += 1
                if total_sent % 500 == 0:
                    log.info("Sent %d transactions so far", total_sent)
                if burst:
                    time.sleep(RAPID_FIRE_GAP_S)

            if burst:
                log.info("Rapid-fire burst: %d txns for %s", len(transactions), user_id)

            time.sleep(sleep_interval)

    except (KeyboardInterrupt, SystemExit):
        log.info("Shutting down producer after %d transactions", total_sent)
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
