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
GHOST_MS = int(os.environ.get("GHOST_MS", "300000"))
STATIONARY_MS = 7 * 60 * 1000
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


class VehicleAlertDetector(KeyedProcessFunction):

    def open(self, runtime_context):
        self.state = runtime_context.get_state(
            ValueStateDescriptor("vehicle_alerts", Types.PICKLED_BYTE_ARRAY())
        )

    def process_element(self, value, ctx):
        vehicle_id, route_id, ts, lat, lon = value
        if ts is None or lat is None or lon is None:
            return

        event_ms = ts * 1000
        loss_at_ms = event_ms + GHOST_MS
        timers = ctx.timer_service()
        now = timers.current_processing_time()
        if event_ms > now or loss_at_ms <= now:
            return

        current = self.state.value()
        if current is not None:
            previous_ms = current["last_event_ms"]
            if event_ms <= previous_ms:
                return
            timers.delete_processing_time_timer(previous_ms + GHOST_MS)

        if (
            current is None
            or event_ms - current["last_event_ms"] >= GHOST_MS
            or distance_m(current["anchor_lat"], current["anchor_lon"], lat, lon)
            > STATIONARY_RADIUS_M
        ):
            current = {
                "anchor_lat": lat,
                "anchor_lon": lon,
                "stationary_since_ms": event_ms,
                "stationary_alerted": False,
            }

        current["last_event_ms"] = event_ms
        current["route_id"] = route_id
        stationary_duration = event_ms - current["stationary_since_ms"]
        alert_stationary = (
            stationary_duration > STATIONARY_MS and not current["stationary_alerted"]
        )
        if alert_stationary:
            current["stationary_alerted"] = True

        self.state.update(current)
        timers.register_processing_time_timer(loss_at_ms)
        if alert_stationary:
            yield Row(
                "stationary",
                route_id,
                vehicle_id,
                f"На одном месте {format_duration(stationary_duration)}",
            )

    def on_timer(self, timestamp, ctx):
        current = self.state.value()
        if current is None or timestamp != current["last_event_ms"] + GHOST_MS:
            return

        self.state.clear()
        yield Row(
            "signal_lost",
            current["route_id"],
            ctx.get_current_key(),
            f"Нет новых координат {format_duration(GHOST_MS)}",
        )


def parse(raw):
    m = json.loads(raw)
    return Row(m["vehicle_id"], m["route_id"], m.get("ts"), m.get("lat"), m.get("lon"))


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
    [Types.STRING(), Types.STRING(), Types.BIG_INT(), Types.DOUBLE(), Types.DOUBLE()],
)

ds = (
    env.from_source(source, WatermarkStrategy.no_watermarks(), "positions")
    .map(parse, output_type=row_type)
    .key_by(lambda r: r[0], Types.STRING())
    .process(VehicleAlertDetector(), output_type=alert_type)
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
