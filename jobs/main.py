import os

from pyflink.table import EnvironmentSettings, TableEnvironment

PG_URL = os.environ.get(
    "PG_URL", "jdbc:postgresql://postgres:5432/postgres"
)
PG_USER = os.environ.get("POSTGRES_USER", "postgres")
PG_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9094")

t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
t_env.get_config().set("parallelism.default", "2")
t_env.get_config().set("execution.checkpointing.interval", "30 s")

t_env.execute_sql(f"""
CREATE TABLE positions (
    vehicle_id STRING,
    label STRING,
    route_id STRING,
    lat DOUBLE,
    lon DOUBLE,
    speed DOUBLE,
    bearing DOUBLE,
    ts BIGINT,
    event_time AS TO_TIMESTAMP_LTZ(ts * 1000, 3),
    WATERMARK FOR event_time AS event_time - INTERVAL '2' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'vehicle-positions',
    'properties.bootstrap.servers' = '{KAFKA}',
    'properties.group.id' = 'processors',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
)
""")

t_env.execute_sql(f"""
CREATE VIEW clean AS
SELECT vehicle_id, route_id, lat, lon, speed, event_time
FROM positions
WHERE ts >= UNIX_TIMESTAMP() - 300
  AND lat BETWEEN 59.5 AND 60.2
  AND lon BETWEEN 29.5 AND 31.0
  AND (speed IS NULL OR speed <= 33.3)
""")

t_env.execute_sql(f"""
CREATE TABLE route_stats (
    window_kind STRING,
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    route_id STRING,
    vehicles BIGINT,
    avg_speed DOUBLE,
    PRIMARY KEY (window_kind, window_start, route_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = '{PG_URL}',
    'table-name' = 'route_stats',
    'username' = '{PG_USER}',
    'password' = '{PG_PASSWORD}'
)
""")

st = t_env.create_statement_set()

st.add_insert_sql("""
INSERT INTO route_stats
SELECT '1min', CAST(window_start AS TIMESTAMP(3)), CAST(window_end AS TIMESTAMP(3)), route_id,
       COUNT(DISTINCT vehicle_id), AVG(speed)
FROM TABLE(TUMBLE(TABLE clean, DESCRIPTOR(event_time), INTERVAL '1' MINUTES))
GROUP BY window_start, window_end, route_id
""")

st.add_insert_sql("""
INSERT INTO route_stats
SELECT '5min', CAST(window_start AS TIMESTAMP(3)), CAST(window_end AS TIMESTAMP(3)), route_id,
       COUNT(DISTINCT vehicle_id), AVG(speed)
FROM TABLE(HOP(TABLE clean, DESCRIPTOR(event_time), INTERVAL '1' MINUTES, INTERVAL '5' MINUTES))
GROUP BY window_start, window_end, route_id
""")

st.execute()
