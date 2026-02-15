"""
FraudFlow Log Generator

Generates realistic marketplace event logs and sends them to Kafka.
Simulates normal marketplace activity (~85%) with injected fraudulent
patterns (~15%) across multiple fraud categories.
"""

import json
import hashlib
import logging
import os
import random
import sys
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable, KafkaConnectionError

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
EVENTS_PER_SECOND = int(os.getenv("EVENTS_PER_SECOND", "10000"))
TOTAL_EVENTS = int(os.getenv("TOTAL_EVENTS", "0"))  # 0 = unlimited
TOPIC = "marketplace-events"

FRAUD_RATIO = 0.15  # 15 % of traffic is fraudulent

CATEGORIES = ["electronics", "clothing", "home", "sports", "toys"]
EVENT_TYPES = ["purchase", "login", "refund", "listing", "review", "bid"]

# Fraud-type weights (must sum to 1.0)
FRAUD_WEIGHTS = {
    "fake_seller": 0.20,
    "refund_abuse": 0.20,
    "account_takeover": 0.25,
    "shill_bidding": 0.20,
    "price_manipulation": 0.15,
}

STATS_INTERVAL_SEC = 5
KAFKA_MAX_RETRIES = 10
KAFKA_RETRY_BACKOFF_SEC = 3

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
    stream=sys.stdout,
)
logger = logging.getLogger("fraudflow-generator")

# ---------------------------------------------------------------------------
# Entity pools
# ---------------------------------------------------------------------------


def _generate_ips(n: int) -> list[str]:
    """Generate *n* random but deterministic IP addresses."""
    rng = random.Random(42)
    return [
        f"{rng.randint(1, 223)}.{rng.randint(0, 255)}.{rng.randint(0, 255)}.{rng.randint(1, 254)}"
        for _ in range(n)
    ]


def _generate_fingerprints(n: int) -> list[str]:
    rng = random.Random(99)
    return [
        hashlib.sha256(f"device-{rng.randint(0, 999999)}".encode()).hexdigest()[:16]
        for _ in range(n)
    ]


# Users, sellers, items
USER_IDS = [f"user_{i:05d}" for i in range(1000)]
SELLER_IDS = [f"seller_{i:05d}" for i in range(200)]
ITEM_IDS = [f"item_{i:05d}" for i in range(500)]

# IP / device pools
IP_POOL = _generate_ips(300)
FINGERPRINT_POOL = _generate_fingerprints(400)

# Assign each user a "home" IP and device so normal traffic is consistent
USER_PROFILES: dict[str, dict] = {}
for _uid in USER_IDS:
    USER_PROFILES[_uid] = {
        "ip": random.choice(IP_POOL),
        "device": random.choice(FINGERPRINT_POOL),
    }

# Assign each seller a subset of items they sell
SELLER_ITEMS: dict[str, list[str]] = {}
_items_iter = iter(ITEM_IDS)
for _sid in SELLER_IDS:
    chunk = []
    for _ in range(len(ITEM_IDS) // len(SELLER_IDS)):
        try:
            chunk.append(next(_items_iter))
        except StopIteration:
            break
    if not chunk:
        chunk = [random.choice(ITEM_IDS)]
    SELLER_ITEMS[_sid] = chunk

# "New" sellers for fake-seller fraud (last 10 %)
NEW_SELLER_IDS = SELLER_IDS[-20:]

# Refund abusers (fixed set of users)
REFUND_ABUSER_IDS = USER_IDS[:30]

# Shill-bidding rings: groups that share IP/device
SHILL_RINGS: list[dict] = []
for _i in range(5):
    shared_ip = random.choice(IP_POOL)
    shared_device = random.choice(FINGERPRINT_POOL)
    ring_users = USER_IDS[200 + _i * 6 : 200 + (_i + 1) * 6]
    target_seller = random.choice(SELLER_IDS)
    SHILL_RINGS.append(
        {
            "users": ring_users,
            "ip": shared_ip,
            "device": shared_device,
            "seller": target_seller,
        }
    )

# Price-manipulation sellers
PRICE_MANIP_SELLERS = SELLER_IDS[50:60]

# ---------------------------------------------------------------------------
# Event builders
# ---------------------------------------------------------------------------


def _base_event(event_type: str) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "event_type": event_type,
        "user_id": None,
        "ip": None,
        "device_fingerprint": None,
        "amount": None,
        "seller_id": None,
        "item_id": None,
        "category": random.choice(CATEGORIES),
        "metadata": {},
    }


def _normal_price(category: str) -> float:
    """Return a realistic price for *category*."""
    ranges = {
        "electronics": (25.0, 2500.0),
        "clothing": (10.0, 300.0),
        "home": (15.0, 800.0),
        "sports": (20.0, 600.0),
        "toys": (5.0, 150.0),
    }
    lo, hi = ranges.get(category, (10.0, 500.0))
    return round(random.uniform(lo, hi), 2)


# ---- Normal generators ----


def generate_normal_event() -> dict:
    """Pick a random normal event type and build a realistic event."""
    event_type = random.choice(EVENT_TYPES)
    evt = _base_event(event_type)
    user_id = random.choice(USER_IDS)
    profile = USER_PROFILES[user_id]
    seller_id = random.choice(SELLER_IDS)

    evt["user_id"] = user_id
    evt["ip"] = profile["ip"]
    evt["device_fingerprint"] = profile["device"]
    evt["seller_id"] = seller_id
    evt["item_id"] = random.choice(SELLER_ITEMS[seller_id])
    evt["amount"] = _normal_price(evt["category"])

    if event_type == "login":
        evt["amount"] = 0.0
        evt["metadata"] = {"login_success": True}
    elif event_type == "listing":
        evt["amount"] = _normal_price(evt["category"])
        evt["user_id"] = seller_id  # Seller lists their own item
        evt["metadata"] = {"action": "create", "title": f"Item {evt['item_id']}"}
    elif event_type == "review":
        evt["amount"] = 0.0
        evt["metadata"] = {"rating": random.randint(3, 5), "verified_purchase": True}
    elif event_type == "bid":
        evt["metadata"] = {"bid_increment": round(random.uniform(1.0, 50.0), 2)}
    elif event_type == "refund":
        evt["metadata"] = {"reason": random.choice(["defective", "wrong_item", "changed_mind"])}

    return evt


# ---- Fraud generators ----


def _fraud_fake_seller() -> dict:
    """New seller with burst of listings or quick sales."""
    seller_id = random.choice(NEW_SELLER_IDS)
    event_type = random.choice(["listing", "purchase"])
    evt = _base_event(event_type)
    evt["seller_id"] = seller_id
    evt["item_id"] = random.choice(SELLER_ITEMS.get(seller_id, ITEM_IDS[:5]))
    evt["category"] = "electronics"  # Fraudsters favour high-value categories

    if event_type == "listing":
        evt["user_id"] = seller_id
        evt["amount"] = round(random.uniform(50.0, 500.0), 2)
        evt["metadata"] = {
            "action": "create",
            "account_age_days": random.randint(0, 3),
            "listings_today": random.randint(15, 50),
            "fraud_pattern": "fake_seller",
        }
    else:
        buyer = random.choice(USER_IDS)
        evt["user_id"] = buyer
        evt["amount"] = round(random.uniform(100.0, 800.0), 2)
        evt["metadata"] = {
            "account_age_days": random.randint(0, 3),
            "seller_total_sales": random.randint(0, 2),
            "fraud_pattern": "fake_seller",
        }

    profile = USER_PROFILES.get(evt["user_id"], {"ip": random.choice(IP_POOL), "device": random.choice(FINGERPRINT_POOL)})
    evt["ip"] = profile["ip"]
    evt["device_fingerprint"] = profile["device"]
    return evt


def _fraud_refund_abuse() -> dict:
    """User with abnormally high refund rate."""
    user_id = random.choice(REFUND_ABUSER_IDS)
    profile = USER_PROFILES[user_id]
    seller_id = random.choice(SELLER_IDS)

    evt = _base_event("refund")
    evt["user_id"] = user_id
    evt["ip"] = profile["ip"]
    evt["device_fingerprint"] = profile["device"]
    evt["seller_id"] = seller_id
    evt["item_id"] = random.choice(SELLER_ITEMS[seller_id])
    evt["amount"] = _normal_price(evt["category"])
    evt["metadata"] = {
        "reason": random.choice(["not_as_described", "never_arrived", "defective"]),
        "refund_count_30d": random.randint(8, 25),
        "purchase_count_30d": random.randint(10, 30),
        "fraud_pattern": "refund_abuse",
    }
    return evt


def _fraud_account_takeover() -> dict:
    """Login from new IP + new device followed by high-value purchase."""
    user_id = random.choice(USER_IDS)
    # Use an IP and device the user has never used
    foreign_ip = random.choice(IP_POOL)
    foreign_device = random.choice(FINGERPRINT_POOL)
    while foreign_ip == USER_PROFILES[user_id]["ip"]:
        foreign_ip = random.choice(IP_POOL)
    while foreign_device == USER_PROFILES[user_id]["device"]:
        foreign_device = random.choice(FINGERPRINT_POOL)

    # Randomly emit either the login or the purchase that follows
    event_type = random.choice(["login", "purchase"])
    seller_id = random.choice(SELLER_IDS)
    evt = _base_event(event_type)
    evt["user_id"] = user_id
    evt["ip"] = foreign_ip
    evt["device_fingerprint"] = foreign_device
    evt["seller_id"] = seller_id
    evt["item_id"] = random.choice(SELLER_ITEMS[seller_id])

    if event_type == "login":
        evt["amount"] = 0.0
        evt["metadata"] = {
            "login_success": True,
            "new_ip": True,
            "new_device": True,
            "fraud_pattern": "account_takeover",
        }
    else:
        evt["amount"] = round(random.uniform(800.0, 5000.0), 2)
        evt["metadata"] = {
            "new_ip": True,
            "new_device": True,
            "minutes_since_login": random.randint(0, 5),
            "fraud_pattern": "account_takeover",
        }
    return evt


def _fraud_shill_bidding() -> dict:
    """Multiple user_ids bidding from the same IP/device on one seller's items."""
    ring = random.choice(SHILL_RINGS)
    user_id = random.choice(ring["users"])
    seller_id = ring["seller"]

    evt = _base_event("bid")
    evt["user_id"] = user_id
    evt["ip"] = ring["ip"]
    evt["device_fingerprint"] = ring["device"]
    evt["seller_id"] = seller_id
    evt["item_id"] = random.choice(SELLER_ITEMS.get(seller_id, ITEM_IDS[:3]))
    evt["amount"] = round(random.uniform(50.0, 1200.0), 2)
    evt["metadata"] = {
        "bid_increment": round(random.uniform(5.0, 100.0), 2),
        "total_bids_on_item": random.randint(6, 30),
        "unique_bidders_same_ip": random.randint(3, 6),
        "fraud_pattern": "shill_bidding",
    }
    return evt


def _fraud_price_manipulation() -> dict:
    """Seller lists at inflated price then 'discounts' to normal price."""
    seller_id = random.choice(PRICE_MANIP_SELLERS)
    evt = _base_event("listing")
    evt["user_id"] = seller_id
    evt["seller_id"] = seller_id
    item_id = random.choice(SELLER_ITEMS.get(seller_id, ITEM_IDS[:3]))
    evt["item_id"] = item_id

    normal = _normal_price(evt["category"])
    inflated = round(normal * random.uniform(2.5, 5.0), 2)

    action = random.choice(["create", "update"])
    if action == "create":
        evt["amount"] = inflated
        evt["metadata"] = {
            "action": "create",
            "original_price": inflated,
            "fraud_pattern": "price_manipulation",
        }
    else:
        evt["amount"] = normal
        evt["metadata"] = {
            "action": "update",
            "original_price": inflated,
            "discount_pct": round((1 - normal / inflated) * 100, 1),
            "fraud_pattern": "price_manipulation",
        }

    profile = USER_PROFILES.get(seller_id, {"ip": random.choice(IP_POOL), "device": random.choice(FINGERPRINT_POOL)})
    evt["ip"] = profile["ip"]
    evt["device_fingerprint"] = profile["device"]
    return evt


# Map fraud type -> generator
_FRAUD_GENERATORS = {
    "fake_seller": _fraud_fake_seller,
    "refund_abuse": _fraud_refund_abuse,
    "account_takeover": _fraud_account_takeover,
    "shill_bidding": _fraud_shill_bidding,
    "price_manipulation": _fraud_price_manipulation,
}

_FRAUD_TYPES = list(FRAUD_WEIGHTS.keys())
_FRAUD_CUM_WEIGHTS = []
_cum = 0.0
for _ft in _FRAUD_TYPES:
    _cum += FRAUD_WEIGHTS[_ft]
    _FRAUD_CUM_WEIGHTS.append(_cum)


def generate_fraud_event() -> dict:
    """Pick a fraud type according to configured weights and generate an event."""
    fraud_type = random.choices(_FRAUD_TYPES, cum_weights=_FRAUD_CUM_WEIGHTS, k=1)[0]
    return _FRAUD_GENERATORS[fraud_type]()


def generate_event() -> dict:
    """Generate a single event -- normal or fraudulent."""
    if random.random() < FRAUD_RATIO:
        return generate_fraud_event()
    return generate_normal_event()


# ---------------------------------------------------------------------------
# Kafka helpers
# ---------------------------------------------------------------------------


def create_producer() -> KafkaProducer:
    """Create a KafkaProducer with retries on connection failure."""
    servers = KAFKA_BOOTSTRAP_SERVERS.split(",")
    for attempt in range(1, KAFKA_MAX_RETRIES + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks=1,
                retries=3,
                linger_ms=10,
                batch_size=65536,
                buffer_memory=67108864,  # 64 MB
                max_request_size=1048576,
            )
            logger.info("Connected to Kafka at %s", KAFKA_BOOTSTRAP_SERVERS)
            return producer
        except (NoBrokersAvailable, KafkaConnectionError) as exc:
            logger.warning(
                "Kafka connection attempt %d/%d failed: %s",
                attempt,
                KAFKA_MAX_RETRIES,
                exc,
            )
            if attempt < KAFKA_MAX_RETRIES:
                time.sleep(KAFKA_RETRY_BACKOFF_SEC)
            else:
                logger.error("Exhausted Kafka connection retries. Exiting.")
                raise SystemExit(1) from exc

    # Unreachable, but keeps type checkers happy
    raise RuntimeError("Failed to create Kafka producer")


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------


def run() -> None:
    logger.info(
        "FraudFlow generator starting | eps=%d | total=%s | topic=%s | brokers=%s",
        EVENTS_PER_SECOND,
        TOTAL_EVENTS if TOTAL_EVENTS > 0 else "unlimited",
        TOPIC,
        KAFKA_BOOTSTRAP_SERVERS,
    )

    producer = create_producer()

    total_sent = 0
    stats_sent = 0
    stats_start = time.monotonic()
    batch_start = time.monotonic()

    try:
        while True:
            # Determine how many events to send in this tick
            now = time.monotonic()
            elapsed_in_batch = now - batch_start
            if elapsed_in_batch >= 1.0:
                batch_start = now
                elapsed_in_batch = 0.0

            target_this_batch = EVENTS_PER_SECOND
            sent_this_batch = 0

            while sent_this_batch < target_this_batch:
                event = generate_event()
                # Use user_id as partition key for ordering guarantees
                producer.send(TOPIC, key=event["user_id"], value=event)

                sent_this_batch += 1
                total_sent += 1
                stats_sent += 1

                # Check total limit
                if 0 < TOTAL_EVENTS <= total_sent:
                    producer.flush()
                    logger.info(
                        "Reached TOTAL_EVENTS limit (%d). Shutting down.", TOTAL_EVENTS
                    )
                    return

                # Periodic stats
                stats_elapsed = now - stats_start
                if stats_elapsed >= STATS_INTERVAL_SEC:
                    eps = stats_sent / stats_elapsed if stats_elapsed > 0 else 0
                    logger.info(
                        "Stats | total_sent=%d | interval_sent=%d | eps=%.1f",
                        total_sent,
                        stats_sent,
                        eps,
                    )
                    stats_sent = 0
                    stats_start = time.monotonic()
                    now = time.monotonic()  # refresh after log

            # Sleep to pace the throughput to ~1 second per batch
            elapsed_in_batch = time.monotonic() - batch_start
            sleep_time = 1.0 - elapsed_in_batch
            if sleep_time > 0:
                time.sleep(sleep_time)
            batch_start = time.monotonic()

    except KeyboardInterrupt:
        logger.info("Interrupted. Flushing remaining messages...")
    finally:
        producer.flush(timeout=10)
        producer.close(timeout=10)
        logger.info("Producer closed. Total events sent: %d", total_sent)


if __name__ == "__main__":
    run()
