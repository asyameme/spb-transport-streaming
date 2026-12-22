CREATE TABLE IF NOT EXISTS system_metrics (
    ts TIMESTAMPTZ NOT NULL DEFAULT now(),
    name TEXT NOT NULL,
    value DOUBLE PRECISION NOT NULL
);

CREATE INDEX IF NOT EXISTS system_metrics_ts_idx ON system_metrics (ts);
