CREATE TABLE IF NOT EXISTS latest_positions (
    vehicle_id TEXT PRIMARY KEY,
    label TEXT,
    route_id TEXT,
    lat DOUBLE PRECISION,
    lon DOUBLE PRECISION,
    speed DOUBLE PRECISION,
    bearing DOUBLE PRECISION,
    ts BIGINT,
    updated_at TIMESTAMPTZ DEFAULT now()
);
