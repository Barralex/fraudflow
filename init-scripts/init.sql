CREATE TABLE IF NOT EXISTS fraud_alerts (
    id BIGSERIAL PRIMARY KEY,
    event_id TEXT,
    user_id TEXT,
    seller_id TEXT,
    fraud_type TEXT NOT NULL,
    fraud_score DOUBLE PRECISION NOT NULL,
    details TEXT,
    event_payload JSONB,
    worker_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS failed_events (
    id BIGSERIAL PRIMARY KEY,
    event_id TEXT,
    event_payload JSONB,
    error_message TEXT,
    retry_count INTEGER DEFAULT 0,
    original_ts TEXT,
    failed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_fraud_alerts_fraud_type ON fraud_alerts(fraud_type);
CREATE INDEX IF NOT EXISTS idx_fraud_alerts_user_id ON fraud_alerts(user_id);
CREATE INDEX IF NOT EXISTS idx_fraud_alerts_created_at ON fraud_alerts(created_at);
CREATE INDEX IF NOT EXISTS idx_fraud_alerts_seller_id ON fraud_alerts(seller_id);
