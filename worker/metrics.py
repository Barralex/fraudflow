"""Prometheus metrics for the FraudFlow worker."""

from prometheus_client import Counter, Gauge, Histogram, Info


events_processed_total = Counter(
    "events_processed_total",
    "Total number of events processed by this worker",
    ["event_type"],
)

fraud_detected_total = Counter(
    "fraud_detected_total",
    "Total number of fraud alerts raised",
    ["fraud_type"],
)

event_processing_duration_seconds = Histogram(
    "event_processing_duration_seconds",
    "Time spent processing a single event",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
)

processing_errors_total = Counter(
    "processing_errors_total",
    "Total number of events that failed processing",
)

events_in_batch = Gauge(
    "events_in_batch",
    "Number of events in the last consumed batch",
)

worker_info = Info(
    "worker",
    "Static information about this worker instance",
)
