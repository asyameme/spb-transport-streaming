import time

from confluent_kafka import Consumer
import psycopg2
from psycopg2.extras import execute_values
from pydantic import ValidationError

from config import KAFKA_BOOTSTRAP, POSTGRES_DB, POSTGRES_HOST, POSTGRES_PASSWORD, POSTGRES_USER
from messages import VehicleMessage

BATCH_SIZE = 500
BATCH_FLUSH_SEC = 1.0

consumer = Consumer({
    'bootstrap.servers': KAFKA_BOOTSTRAP,
    'group.id': 'latest',
    'auto.offset.reset': 'latest',
})

conn = psycopg2.connect(
    host=POSTGRES_HOST,
    dbname=POSTGRES_DB,
    user=POSTGRES_USER,
    password=POSTGRES_PASSWORD,
)

UPSERT = """
    INSERT INTO latest_positions
        (vehicle_id, label, route_id, lat, lon, speed, bearing, ts)
    VALUES %s
    ON CONFLICT (vehicle_id) DO UPDATE SET
        label = EXCLUDED.label,
        route_id = EXCLUDED.route_id,
        lat = EXCLUDED.lat,
        lon = EXCLUDED.lon,
        speed = EXCLUDED.speed,
        bearing = EXCLUDED.bearing,
        ts = EXCLUDED.ts,
        updated_at = now()
    WHERE EXCLUDED.ts >= latest_positions.ts
"""


def save_batch(rows) -> None:
    with conn:
        with conn.cursor() as cur:
            execute_values(cur, UPSERT, rows)


consumer.subscribe(['vehicle-positions'])

saved = 0
skipped = 0

try:
    while True:
        batch = []
        freshest = 0
        deadline = time.monotonic() + BATCH_FLUSH_SEC
        while len(batch) < BATCH_SIZE:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            msg = consumer.poll(remaining)
            if msg is None:
                continue
            if msg.error():
                print(msg.error())
                continue
            try:
                vehicle = VehicleMessage.model_validate_json(msg.value())
            except ValidationError as e:
                skipped += 1
                print(f"кривое сообщение пропущено: {e.errors()[0]['msg']}")
                continue
            batch.append((
                vehicle.vehicle_id,
                vehicle.label,
                vehicle.route_id,
                vehicle.lat,
                vehicle.lon,
                vehicle.speed,
                vehicle.bearing,
                vehicle.ts,
            ))
            freshest = max(freshest, vehicle.ingested_at or vehicle.ts)
        if not batch:
            continue
        newest = {}
        for row in batch:
            key = row[0]
            if key not in newest or row[7] >= newest[key][7]:
                newest[key] = row
        save_batch(list(newest.values()))
        saved += len(batch)
        latency = time.time() - freshest
        print(f"записано {saved}, пропущено {skipped}, задержка {latency:.1f} с")
except KeyboardInterrupt:
    consumer.close()
    conn.close()
    print("остановлено")
