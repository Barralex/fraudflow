# FraudFlow

Distributed marketplace fraud detection pipeline built with Kafka, Python, Prometheus, and Grafana.

## Architecture

```
┌─────────────┐
│ Log Generator│  Produces ~10K events/sec of simulated marketplace activity
└──────┬──────┘
       │
┌──────▼──────┐
│    KAFKA     │  12 partitions for parallel consumption
└──────┬──────┘
       │
┌──────▼──────┬──────────┬──────────┐
│  Worker 1   │ Worker 2 │ Worker N │  Scalable fraud detection consumers
└──────┬──────┴────┬─────┴────┬─────┘
       │           │          │
  ┌────▼───┐  ┌────▼────┐  ┌─▼──────────┐
  │Postgres│  │Prometheus│  │Dead Letter  │
  │        │  │ + Grafana│  │Queue (DLQ)  │
  └────────┘  └─────────┘  └─────────────┘
```

## Fraud Detectors

| Detector | What it catches |
|----------|----------------|
| **Fake Seller** | New accounts with suspicious listing/sale velocity |
| **Refund Abuse** | Users with abnormally high refund-to-purchase ratios |
| **Account Takeover** | Login from new IP + device followed by high-value purchase |
| **Shill Bidding** | Multiple users bidding on same seller's items from same IP |
| **Price Manipulation** | Inflated prices followed by fake "discounts" |

## Quick Start

```bash
# Start everything (Kafka, Postgres, workers, monitoring)
docker compose up -d

# Scale workers for more throughput
docker compose up -d --scale worker=8

# Watch logs
docker compose logs -f worker

# Stop everything
docker compose down
```

## Endpoints

| Service | URL |
|---------|-----|
| Grafana | http://localhost:3000 (admin / fraudflow) |
| Prometheus | http://localhost:9090 |
| Postgres | localhost:5432 (fraudflow / fraudflow) |
| Kafka | localhost:29092 |

## Configuration

| Env Variable | Default | Description |
|-------------|---------|-------------|
| `EVENTS_PER_SECOND` | 10000 | Generator throughput |
| `TOTAL_EVENTS` | 0 (unlimited) | Max events to generate |
| `KAFKA_BOOTSTRAP_SERVERS` | kafka:9092 | Kafka broker address |
| `POSTGRES_DSN` | postgresql://fraudflow:fraudflow@postgres:5432/fraudflow | Database connection |
| `METRICS_PORT` | 8000 | Prometheus metrics port (workers) |

## Tech Stack

- **Kafka** — Event streaming with 12 partitions
- **Python** — Workers with in-memory pattern detection
- **PostgreSQL** — Fraud alerts and failed events storage
- **Prometheus** — Metrics collection (events/sec, fraud counts, latency)
- **Grafana** — Real-time dashboards with 4 panel rows
- **Docker Compose** — Single-command deployment
