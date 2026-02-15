CREATE TABLE IF NOT EXISTS fraud_alerts (
    id SERIAL PRIMARY KEY,
    event_id VARCHAR(36) NOT NULL,
    event_type VARCHAR(20) NOT NULL,
    fraud_type VARCHAR(50) NOT NULL,
    fraud_score FLOAT NOT NULL,
    details TEXT,
    user_id VARCHAR(50),
    seller_id VARCHAR(50),
    ip VARCHAR(45),
    amount DECIMAL(12,2),
    raw_event JSONB,
    detected_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS failed_events (
    id SERIAL PRIMARY KEY,
    event_id VARCHAR(36),
    raw_event JSONB,
    error_message TEXT,
    retry_count INTEGER DEFAULT 0,
    failed_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_fraud_alerts_fraud_type ON fraud_alerts(fraud_type);
CREATE INDEX idx_fraud_alerts_user_id ON fraud_alerts(user_id);
CREATE INDEX idx_fraud_alerts_detected_at ON fraud_alerts(detected_at);
CREATE INDEX idx_fraud_alerts_seller_id ON fraud_alerts(seller_id);
