import requests
from pathlib import Path
from google.transit import gtfs_realtime_pb2
import time
from config import KAFKA_BOOTSTRAP, POLL_INTERVAL_SEC
from confluent_kafka import Producer
from messages import VehicleMessage

producer = Producer({'bootstrap.servers': KAFKA_BOOTSTRAP})
CA = Path(__file__).resolve().parent / "certs" / "ca_bundle.pem"

sent = 0
skipped = 0

try:
    while True:
        try:
            response = requests.get(
                url="https://transport.orgp.spb.ru/Portal/transport/internalapi/gtfs/realtime/vehicle",
                verify=CA,
                timeout=15,
            )
        except requests.RequestException as e:
            print(f"портал недоступен ({e}); повтор через {POLL_INTERVAL_SEC} с")
            time.sleep(POLL_INTERVAL_SEC)
            continue

        feed = gtfs_realtime_pb2.FeedMessage.FromString(response.content)

        for entity in feed.entity:
            msg = VehicleMessage.from_entity(entity)
            if msg is None or not msg.is_valid():
                skipped += 1
                continue
            producer.produce(
                topic='vehicle-positions',
                key=msg.route_id.encode('utf-8'),
                value=msg.model_dump_json().encode('utf-8'),
            )
            producer.poll(0)
            sent += 1

        producer.flush()
        print(f"отправлено {sent}, пропущено {skipped}")
        time.sleep(POLL_INTERVAL_SEC)
except KeyboardInterrupt:
    producer.flush()
    print("остановлено, очередь доставлена")
