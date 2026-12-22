"""Загрузка статического GTFS-фида портала СПб в Postgres.

Скачивает feed.zip и наполняет две таблицы:
  routes        — справочник маршрутов: внутренний route_id -> номер (route_short_name)
  route_shapes  — геометрии трасс (полилинии) для отрисовки и подсветки на карте

Запуск: python -u load_static.py
Повторный запуск безопасен: таблицы перезаполняются целиком (транзакционно).
"""

import csv
import io
import json
import zipfile
from collections import defaultdict
from pathlib import Path

import psycopg2
import requests
from psycopg2.extras import execute_values

from config import POSTGRES_DB, POSTGRES_HOST, POSTGRES_PASSWORD, POSTGRES_USER

FEED_URL = "https://transport.orgp.spb.ru/Portal/transport/internalapi/gtfs/feed.zip"
CA = Path(__file__).resolve().parent / "certs" / "ca_bundle.pem"

CREATE_TABLES = """
    CREATE TABLE IF NOT EXISTS routes (
        route_id TEXT PRIMARY KEY,
        short_name TEXT,
        long_name TEXT,
        transport_type TEXT
    );
    CREATE TABLE IF NOT EXISTS route_shapes (
        route_id TEXT NOT NULL,
        shape_id TEXT NOT NULL,
        points JSONB NOT NULL,
        PRIMARY KEY (route_id, shape_id)
    );
"""


def read_table(feed: zipfile.ZipFile, name: str):
    """Читает CSV-таблицу из архива как поток dict-строк."""
    with feed.open(name) as raw:
        for row in csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8-sig")):
            yield row


def load() -> None:
    print("скачиваю feed.zip ...")
    response = requests.get(FEED_URL, verify=CA, timeout=180)
    response.raise_for_status()
    feed = zipfile.ZipFile(io.BytesIO(response.content))
    print(f"получено {len(response.content) / 1e6:.1f} МБ")

    routes = [
        (r["route_id"], r["route_short_name"], r["route_long_name"], r["transport_type"])
        for r in read_table(feed, "routes.txt")
    ]

    # route_id -> набор shape_id (обычно 1-2 на маршрут: туда и обратно)
    route_shapes = defaultdict(set)
    for r in read_table(feed, "trips.txt"):
        if r["shape_id"]:
            route_shapes[r["route_id"]].add(r["shape_id"])
    needed = {sid for sids in route_shapes.values() for sid in sids}
    print(f"маршрутов: {len(routes)}, шейпов у них: {len(needed)}")

    # shape_id -> упорядоченный список точек; читаем 37 МБ один раз, берём только нужное
    points = defaultdict(list)
    for r in read_table(feed, "shapes.txt"):
        sid = r["shape_id"]
        if sid in needed:
            points[sid].append((int(r["shape_pt_sequence"]), float(r["shape_pt_lat"]), float(r["shape_pt_lon"])))

    shapes = []
    for route_id, sids in route_shapes.items():
        for sid in sids:
            coords = [(lat, lon) for _, lat, lon in sorted(points.get(sid, []))]
            if len(coords) >= 2:
                shapes.append((route_id, sid, json.dumps(coords)))
    print(f"полилиний построено: {len(shapes)}")

    conn = psycopg2.connect(
        host=POSTGRES_HOST,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(CREATE_TABLES)
                execute_values(
                    cur,
                    "INSERT INTO routes (route_id, short_name, long_name, transport_type) VALUES %s"
                    " ON CONFLICT (route_id) DO UPDATE SET"
                    " short_name = EXCLUDED.short_name, long_name = EXCLUDED.long_name,"
                    " transport_type = EXCLUDED.transport_type",
                    routes,
                )
                cur.execute("TRUNCATE route_shapes")
                execute_values(
                    cur,
                    "INSERT INTO route_shapes (route_id, shape_id, points) VALUES %s",
                    shapes,
                )
        with conn.cursor() as cur:
            cur.execute("SELECT transport_type, count(*) FROM routes GROUP BY 1 ORDER BY 2 DESC")
            print("справочник залит, маршрутов по типам:", cur.fetchall())
    finally:
        conn.close()


if __name__ == "__main__":
    load()
