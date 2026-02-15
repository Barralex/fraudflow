"""FraudFlow worker -- Kafka consumer that runs all fraud detectors on every
marketplace event and persists alerts to Postgres.

Environment variables
---------------------
KAFKA_BOOTSTRAP_SERVERS : str
    Comma-separated Kafka broker addresses (default ``kafka:9092``).
POSTGRES_DSN : str
    Full connection string for the fraud database
    (default ``postgresql://fraudflow:fraudflow@postgres:5432/fraudflow``).
WORKER_ID : str
    Human-readable identifier for this worker instance.  An auto-generated
    UUID is used when not set.
METRICS_PORT : int
    TCP port on which the Prometheus metrics HTTP server listens
    (default ``8000``).
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sys
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import psycopg2
import psycopg2.extras
from kafka import KafkaConsumer, KafkaProducer
from prometheus_client import start_http_server

import metrics as m
from detectors import ALL_DETECTORS

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN",
    "postgresql://fraudflow:fraudflow@postgres:5432/fraudflow",
)
WORKER_ID = os.environ.get("WORKER_ID", f"worker-{uuid.uuid4().hex[:8]}")
METRICS_PORT = int(os.environ.get("METRICS_PORT", "8000"))

CONSUME_TOPIC = "marketplace-events"
DLQ_TOPIC = "dead-letter-queue"
CONSUMER_GROUP = "fraud-workers"
FRAUD_SCORE_THRESHOLD = 0.7

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format=f"%(asctime)s [{WORKER_ID}] %(levelname)s %(name)s - %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("fraudflow.worker")

# ---------------------------------------------------------------------------
# Globals
# ---------------------------------------------------------------------------

_shutdown_requested = False


def _handle_signal(signum: int, _frame: Any) -> None:
    global _shutdown_requested
    logger.info("Received signal %s -- initiating graceful shutdown", signum)
    _shutdown_requested = True


# ---------------------------------------------------------------------------
# Database helpers
# ---------------------------------------------------------------------------

def _connect_postgres() -> psycopg2.extensions.connection:
    """Open a connection to Postgres and ensure the alerts table exists."""
    conn = psycopg2.connect(POSTGRES_DSN)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS fraud_alerts (
                id              BIGSERIAL PRIMARY KEY,
                event_id        TEXT,
                user_id         TEXT,
                seller_id       TEXT,
                fraud_type      TEXT        NOT NULL,
                fraud_score     DOUBLE PRECISION NOT NULL,
                details         TEXT,
                event_payload   JSONB,
                worker_id       TEXT        NOT NULL,
                created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
            );
        """)
    logger.info("Postgres connection established")
    return conn


def _insert_alert(
    conn: psycopg2.extensions.connection,
    event: dict,
    result: dict,
) -> None:
    """Persist a single fraud alert row."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO fraud_alerts
                (event_id, user_id, seller_id, fraud_type,
                 fraud_score, details, event_payload, worker_id)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                event.get("event_id"),
                event.get("user_id"),
                event.get("seller_id"),
                result["fraud_type"],
                result["fraud_score"],
                result.get("details", ""),
                json.dumps(event),
                WORKER_ID,
            ),
        )


# ---------------------------------------------------------------------------
# Event processing
# ---------------------------------------------------------------------------

def _process_event(
    event: dict,
    pg_conn: psycopg2.extensions.connection,
) -> None:
    """Run every detector against *event* and persist any alerts."""
    context: dict[str, Any] = {}

    for detector in ALL_DETECTORS:
        result = detector.detect(event, context)
        fraud_score = result.get("fraud_score", 0.0)
        fraud_type = result.get("fraud_type", "unknown")

        if fraud_score >= FRAUD_SCORE_THRESHOLD:
            logger.info(
                "FRAUD DETECTED  type=%s score=%.4f details=%s event_id=%s",
                fraud_type,
                fraud_score,
                result.get("details", ""),
                event.get("event_id", "n/a"),
            )
            _insert_alert(pg_conn, event, result)
            m.fraud_detected_total.labels(fraud_type=fraud_type).inc()


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------

def main() -> None:
    global _shutdown_requested

    # Register signal handlers.
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    # Start Prometheus metrics server.
    start_http_server(METRICS_PORT)
    m.worker_info.info({
        "worker_id": WORKER_ID,
        "start_time": datetime.now(timezone.utc).isoformat(),
    })
    logger.info("Prometheus metrics server started on port %d", METRICS_PORT)

    # Connect to Postgres.
    pg_conn = _connect_postgres()

    # Build Kafka consumer.
    consumer = KafkaConsumer(
        CONSUME_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
        consumer_timeout_ms=1000,
    )
    logger.info(
        "Kafka consumer subscribed to topic=%s group=%s servers=%s",
        CONSUME_TOPIC,
        CONSUMER_GROUP,
        KAFKA_BOOTSTRAP_SERVERS,
    )

    # Build a Kafka producer for the dead-letter queue.
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    logger.info("Worker %s is running", WORKER_ID)

    while not _shutdown_requested:
        try:
            # poll() returns {TopicPartition: [ConsumerRecord, ...]}
            raw_batch = consumer.poll(timeout_ms=500)
            if not raw_batch:
                continue

            batch_size = sum(len(records) for records in raw_batch.values())
            m.events_in_batch.set(batch_size)

            for _tp, records in raw_batch.items():
                for record in records:
                    event: dict = record.value
                    event_type = event.get("event_type", "unknown")

                    with m.event_processing_duration_seconds.time():
                        try:
                            _process_event(event, pg_conn)
                            m.events_processed_total.labels(event_type=event_type).inc()
                        except Exception:
                            m.processing_errors_total.inc()
                            logger.exception(
                                "Error processing event_id=%s",
                                event.get("event_id", "n/a"),
                            )
                            _send_to_dlq(producer, event)

        except Exception:
            logger.exception("Unexpected error in consumer loop")
            time.sleep(1)

    # ---- Graceful shutdown --------------------------------------------------
    logger.info("Shutting down consumer and producer")
    consumer.close()
    producer.flush()
    producer.close()
    pg_conn.close()
    logger.info("Worker %s stopped", WORKER_ID)


# ---------------------------------------------------------------------------
# Dead-letter queue helper
# ---------------------------------------------------------------------------

def _send_to_dlq(producer: KafkaProducer, event: dict) -> None:
    """Forward a failed event to the dead-letter queue with error metadata."""
    import traceback

    dlq_payload = {
        "original_event": event,
        "error": traceback.format_exc(),
        "worker_id": WORKER_ID,
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }
    try:
        producer.send(DLQ_TOPIC, value=dlq_payload)
        logger.info(
            "Sent event_id=%s to dead-letter queue",
            event.get("event_id", "n/a"),
        )
    except Exception:
        logger.exception("Failed to send event to DLQ")


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    main()
