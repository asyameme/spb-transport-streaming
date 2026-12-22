CREATE TABLE IF NOT EXISTS routes (
    route_id TEXT PRIMARY KEY,
    short_name TEXT,
    long_name TEXT,
    transport_type TEXT
);

-- геометрии трасс: points = [[lat, lon], ...]; у маршрута обычно 2 шейпа (туда/обратно)
CREATE TABLE IF NOT EXISTS route_shapes (
    route_id TEXT NOT NULL,
    shape_id TEXT NOT NULL,
    points JSONB NOT NULL,
    PRIMARY KEY (route_id, shape_id)
);
