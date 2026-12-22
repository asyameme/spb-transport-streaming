import json
import math
import os

from pyflink.common import Row, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.table import EnvironmentSettings, StreamTableEnvironment

KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9094")
PG_URL = os.environ.get("PG_URL", "jdbc:postgresql://postgres:5432/postgres")
PG_USER = os.environ.get("POSTGRES_USER", "postgres")
PG_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "")
STATIONARY_MS = int(os.environ.get("STATIONARY_MS", str(7 * 60 * 1000)))
STATIONARY_RADIUS_M = 30

alert_type = Types.ROW_NAMED(
    ["kind", "route_id", "vehicle_id", "details"],
    [Types.STRING(), Types.STRING(), Types.STRING(), Types.STRING()],
)


def distance_m(anchor_lat, anchor_lon, lat, lon):
    north = (lat - anchor_lat) * 111320
    east = (lon - anchor_lon) * 111320 * math.cos(math.radians(anchor_lat))
    return math.hypot(north, east)


def format_duration(duration_ms):
    minutes, seconds = divmod(duration_ms // 1000, 60)
    return f"{minutes} мин {seconds:02d} с"


class StationaryDetector(KeyedProcessFunction):
    """Алерт «долгая стоянка»: свежие координаты продолжают приходить,
    но машина дольше STATIONARY_MS остаётся в круге STATIONARY_RADIUS_M.
    Потерю связи (красная точка) детектирует монитор по состоянию."""

    def open(self, runtime_context):
        self.state = runtime_context.get_state(
            ValueStateDescriptor("vehicle_stationary", Types.PICKLED_BYTE_ARRAY())
        )

    def process_element(self, value, ctx):
        vehicle_id, route_id, ts_s, lat_s, lon_s = value
        try:
            ts, lat, lon = int(ts_s), float(lat_s), float(lon_s)
        except (TypeError, ValueError):
            return
        event_ms = ts * 1000

        current = self.state.value()
        if current is None:
            self.state.update({
                "anchor_lat": lat,
                "anchor_lon": lon,
                "stationary_since_ms": event_ms,
                "stationary_alerted": False,
                "last_event_ms": event_ms,
                "route_id": route_id,
            })
            return

        if event_ms <= current["last_event_ms"]:
            return

        moved = distance_m(current["anchor_lat"], current["anchor_lon"], lat, lon)
        if moved > STATIONARY_RADIUS_M or event_ms - current["last_event_ms"] >= STATIONARY_MS:
            self.state.update({
                "anchor_lat": lat,
                "anchor_lon": lon,
                "stationary_since_ms": event_ms,
                "stationary_alerted": False,
                "last_event_ms": event_ms,
                "route_id": route_id,
            })
            return

        current["last_event_ms"] = event_ms
        current["route_id"] = route_id
        stationary_duration = event_ms - current["stationary_since_ms"]
        alert = stationary_duration > STATIONARY_MS and not current["stationary_alerted"]
        if alert:
            current["stationary_alerted"] = True
        self.state.update(current)
        if alert:
            yield Row(
                "stationary",
                route_id,
                vehicle_id,
                f"На одном месте {format_duration(stationary_duration)}",
            )


def parse(raw):
    # числовые поля идут строками: типизированный BIG_INT/DOUBLE-ряд
    # портится при передаче в Python process-функцию (PyFlink 1.20)
    m = json.loads(raw)
    return Row(
        m["vehicle_id"],
        m["route_id"],
        str(m.get("ts") or ""),
        str(m.get("lat") or ""),
        str(m.get("lon") or ""),
    )


env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(2)
env.enable_checkpointing(30000)

source = (
    KafkaSource.builder()
    .set_bootstrap_servers(KAFKA)
    .set_topics("vehicle-positions")
    .set_group_id("ghosts")
    .set_starting_offsets(KafkaOffsetsInitializer.latest())
    .set_value_only_deserializer(SimpleStringSchema())
    .build()
)

row_type = Types.ROW_NAMED(
    ["vehicle_id", "route_id", "ts", "lat", "lon"],
    [Types.STRING(), Types.STRING(), Types.STRING(), Types.STRING(), Types.STRING()],
)

ds = (
    env.from_source(source, WatermarkStrategy.no_watermarks(), "positions")
    .map(parse, output_type=row_type)
    .key_by(lambda r: r[0], Types.STRING())
    .process(StationaryDetector(), output_type=alert_type)
)

st_env = StreamTableEnvironment.create(
    env, EnvironmentSettings.in_streaming_mode()
)

st_env.execute_sql(f"""
CREATE TABLE alerts_sink (
    kind STRING,
    route_id STRING,
    vehicle_id STRING,
    details STRING
) WITH (
    'connector' = 'jdbc',
    'url' = '{PG_URL}',
    'table-name' = 'alerts',
    'username' = '{PG_USER}',
    'password' = '{PG_PASSWORD}'
)
""")

st_env.from_data_stream(ds).execute_insert("alerts_sink")
