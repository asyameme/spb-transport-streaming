CREATE TABLE IF NOT EXISTS route_stats (
    window_kind TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ,
    route_id TEXT NOT NULL,
    vehicles BIGINT,
    avg_speed DOUBLE PRECISION,
    PRIMARY KEY (window_kind, window_start, route_id)
);

CREATE TABLE IF NOT EXISTS alerts (
    id BIGSERIAL PRIMARY KEY,
    created_at TIMESTAMPTZ DEFAULT now(),
    kind TEXT,
    route_id TEXT,
    vehicle_id TEXT,
    details TEXT
);
