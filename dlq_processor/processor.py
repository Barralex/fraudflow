"""Dead Letter Queue processor for FraudFlow.

Consumes failed events from the ``dead-letter-queue`` Kafka topic, retries
them with exponential back-off, and persists permanently failed events to
Postgres for manual investigation.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone
from typing import Any

import psycopg2
import psycopg2.extras
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError
from prometheus_client import Counter, start_http_server

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

KAFKA_BOOTSTRAP_SERVERS: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
POSTGRES_DSN: str = os.getenv(
    "POSTGRES_DSN",
    "postgresql://fraudflow:fraudflow@postgres:5432/fraudflow",
)
METRICS_PORT: int = int(os.getenv("METRICS_PORT", "8001"))

DLQ_TOPIC: str = "dead-letter-queue"
RETRY_TOPIC: str = "marketplace-events"
CONSUMER_GROUP: str = "dlq-processors"

MAX_RETRIES: int = 3
BACKOFF_MULTIPLIER: float = 5.0  # seconds — yields 5 s, 15 s, 45 s

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("dlq_processor")

# ---------------------------------------------------------------------------
# Prometheus metrics
# ---------------------------------------------------------------------------

dlq_events_received_total = Counter(
    "dlq_events_received_total",
    "Total DLQ events consumed",
)
dlq_events_retried_total = Counter(
    "dlq_events_retried_total",
    "Total DLQ events re-sent for retry",
)
dlq_events_failed_permanently_total = Counter(
    "dlq_events_failed_permanently_total",
    "Total DLQ events that exhausted all retries",
)

# ---------------------------------------------------------------------------
# Postgres helpers
# ---------------------------------------------------------------------------

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS failed_events (
    id              BIGSERIAL PRIMARY KEY,
    event_payload   JSONB       NOT NULL,
    error_message   TEXT        NOT NULL,
    retry_count     INTEGER     NOT NULL,
    original_ts     TIMESTAMPTZ,
    failed_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"""


def _connect_postgres() -> psycopg2.extensions.connection:
    """Return a new Postgres connection, retrying up to 10 times."""
    for attempt in range(1, 11):
        try:
            conn = psycopg2.connect(POSTGRES_DSN)
            conn.autocommit = True
            return conn
        except psycopg2.OperationalError:
            wait = min(attempt * 2, 30)
            logger.warning(
                "Postgres connection attempt %d failed, retrying in %ds ...",
                attempt,
                wait,
            )
            time.sleep(wait)
    raise RuntimeError("Could not connect to Postgres after 10 attempts")


def _ensure_table(conn: psycopg2.extensions.connection) -> None:
    with conn.cursor() as cur:
        cur.execute(CREATE_TABLE_SQL)
    logger.info("Ensured failed_events table exists")


def _insert_failed_event(
    conn: psycopg2.extensions.connection,
    event_payload: dict[str, Any],
    error_message: str,
    retry_count: int,
    original_ts: str | None,
) -> None:
    sql = """
    INSERT INTO failed_events (event_payload, error_message, retry_count, original_ts)
    VALUES (%s, %s, %s, %s)
    """
    with conn.cursor() as cur:
        cur.execute(
            sql,
            (
                psycopg2.extras.Json(event_payload),
                error_message,
                retry_count,
                original_ts,
            ),
        )

# ---------------------------------------------------------------------------
# Kafka helpers
# ---------------------------------------------------------------------------


def _create_consumer() -> KafkaConsumer:
    """Create a Kafka consumer with retry logic for initial connection."""
    servers = KAFKA_BOOTSTRAP_SERVERS.split(",")
    for attempt in range(1, 11):
        try:
            consumer = KafkaConsumer(
                DLQ_TOPIC,
                bootstrap_servers=servers,
                group_id=CONSUMER_GROUP,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                consumer_timeout_ms=1000,
            )
            logger.info("Connected to Kafka consumer on topic '%s'", DLQ_TOPIC)
            return consumer
        except KafkaError:
            wait = min(attempt * 2, 30)
            logger.warning(
                "Kafka consumer connection attempt %d failed, retrying in %ds ...",
                attempt,
                wait,
            )
            time.sleep(wait)
    raise RuntimeError("Could not connect Kafka consumer after 10 attempts")


def _create_producer() -> KafkaProducer:
    """Create a Kafka producer with retry logic for initial connection."""
    servers = KAFKA_BOOTSTRAP_SERVERS.split(",")
    for attempt in range(1, 11):
        try:
            producer = KafkaProducer(
                bootstrap_servers=servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=3,
            )
            logger.info("Connected to Kafka producer")
            return producer
        except KafkaError:
            wait = min(attempt * 2, 30)
            logger.warning(
                "Kafka producer connection attempt %d failed, retrying in %ds ...",
                attempt,
                wait,
            )
            time.sleep(wait)
    raise RuntimeError("Could not connect Kafka producer after 10 attempts")

# ---------------------------------------------------------------------------
# Core processing
# ---------------------------------------------------------------------------


def _backoff_seconds(retry_count: int) -> float:
    """Exponential back-off: 5 s, 15 s, 45 s, ..."""
    return BACKOFF_MULTIPLIER * (3 ** retry_count)


def _process_message(
    message: dict[str, Any],
    producer: KafkaProducer,
    pg_conn: psycopg2.extensions.connection,
) -> None:
    """Handle a single DLQ message.

    Expected DLQ message schema::

        {
            "original_event": { ... },
            "error_message": "...",
            "retry_count": 0,
            "original_timestamp": "..."
        }
    """
    dlq_events_received_total.inc()

    original_event: dict[str, Any] = message.get("original_event", {})
    error_message: str = message.get("error_message", "unknown")
    retry_count: int = message.get("retry_count", 0)
    original_timestamp: str | None = message.get("original_timestamp")

    logger.info(
        "Received DLQ event  retry_count=%d  error=%s",
        retry_count,
        error_message,
    )

    if retry_count >= MAX_RETRIES:
        # ---- permanent failure ----
        logger.warning(
            "Event exhausted all %d retries, recording permanent failure",
            MAX_RETRIES,
        )
        try:
            _insert_failed_event(
                pg_conn,
                event_payload=original_event,
                error_message=error_message,
                retry_count=retry_count,
                original_ts=original_timestamp,
            )
        except psycopg2.Error:
            logger.exception("Failed to insert permanent failure into Postgres")
        dlq_events_failed_permanently_total.inc()
        return

    # ---- retry with exponential back-off ----
    wait = _backoff_seconds(retry_count)
    logger.info("Backing off %.1fs before retry #%d", wait, retry_count + 1)
    time.sleep(wait)

    retry_envelope: dict[str, Any] = {
        **original_event,
        "_dlq_retry_count": retry_count + 1,
        "_dlq_original_timestamp": original_timestamp
        or datetime.now(timezone.utc).isoformat(),
    }

    try:
        producer.send(RETRY_TOPIC, value=retry_envelope).get(timeout=10)
        producer.flush()
        dlq_events_retried_total.inc()
        logger.info(
            "Re-sent event to '%s'  retry_count=%d",
            RETRY_TOPIC,
            retry_count + 1,
        )
    except KafkaError:
        logger.exception("Failed to re-send event to '%s'", RETRY_TOPIC)

# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------

_running: bool = True


def _shutdown(signum: int, _frame: Any) -> None:
    global _running
    logger.info("Received signal %d, shutting down gracefully ...", signum)
    _running = False


def main() -> None:
    global _running

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    # ---- Prometheus metrics server ----
    start_http_server(METRICS_PORT)
    logger.info("Prometheus metrics server listening on :%d", METRICS_PORT)

    # ---- Postgres ----
    pg_conn = _connect_postgres()
    _ensure_table(pg_conn)

    # ---- Kafka ----
    consumer = _create_consumer()
    producer = _create_producer()

    logger.info("DLQ processor started — consuming from '%s'", DLQ_TOPIC)

    try:
        while _running:
            # poll() returns within consumer_timeout_ms so we can check _running
            for msg in consumer:
                if not _running:
                    break
                try:
                    _process_message(msg.value, producer, pg_conn)
                except Exception:
                    logger.exception("Unexpected error processing DLQ message")
    finally:
        logger.info("Closing Kafka consumer and producer ...")
        consumer.close()
        producer.close()
        pg_conn.close()
        logger.info("DLQ processor stopped")


if __name__ == "__main__":
    main()
