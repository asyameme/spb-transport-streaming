import time

from confluent_kafka import Consumer
import psycopg2

from config import POSTGRES_DB, POSTGRES_HOST, POSTGRES_PASSWORD, POSTGRES_USER
from messages import VehicleMessage

consumer = Consumer({
    'bootstrap.servers': 'localhost:9092',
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
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (vehicle_id) DO UPDATE SET
        label = EXCLUDED.label,
        route_id = EXCLUDED.route_id,
        lat = EXCLUDED.lat,
        lon = EXCLUDED.lon,
        speed = EXCLUDED.speed,
        bearing = EXCLUDED.bearing,
        ts = EXCLUDED.ts,
        updated_at = now()
"""


def save(vehicle) -> None:
    with conn:
        with conn.cursor() as cur:
            cur.execute(UPSERT, (
                vehicle.vehicle_id,
                vehicle.label,
                vehicle.route_id,
                vehicle.lat,
                vehicle.lon,
                vehicle.speed,
                vehicle.bearing,
                vehicle.ts,
            ))


consumer.subscribe(['vehicle-positions'])

saved = 0

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(msg.error())
            continue
        vehicle = VehicleMessage.model_validate_json(msg.value())
        save(vehicle)
        saved += 1
        if saved % 100 == 0:
            latency = time.time() - (vehicle.ingested_at or vehicle.ts)
            print(f"записано {saved}, задержка {latency:.1f} с")
except KeyboardInterrupt:
    consumer.close()
    conn.close()
    print("остановлено")
