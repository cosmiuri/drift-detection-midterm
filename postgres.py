CREATE TABLE IF NOT EXISTS drift_state (
    source_id TEXT,
    metric TEXT,
    status TEXT,
    since TIMESTAMPTZ,
    last_event_time TIMESTAMPTZ,
    mu_fast DOUBLE PRECISION,
    mu_slow DOUBLE PRECISION,
    var_slow DOUBLE PRECISION,
    PRIMARY KEY (source_id, metric)
);

CREATE TABLE IF NOT EXISTS drift_config (
    key TEXT PRIMARY KEY,
    value JSONB
);

CREATE TABLE IF NOT EXISTS drift_event_registry (
    drift_id TEXT PRIMARY KEY,
    created_at TIMESTAMPTZ DEFAULT now()
);