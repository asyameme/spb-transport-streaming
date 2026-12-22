import time

import psycopg2
from confluent_kafka import Consumer, TopicPartition

from config import KAFKA_BOOTSTRAP, POSTGRES_DB, POSTGRES_HOST, POSTGRES_PASSWORD, POSTGRES_USER, STALE_AFTER_SEC

TOPIC = "vehicle-positions"
GROUPS = ["latest", "processors", "ghosts"]
SAMPLE_SEC = 5
KEEP_HOURS = 2

probe = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "monitor-probe",
})
readers = {
    group: Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": group,
    })
    for group in GROUPS
}


def connect():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


def topic_state() -> tuple[list[int], dict[int, int]]:
    meta = probe.list_topics(TOPIC, timeout=5)
    parts = sorted(meta.topics[TOPIC].partitions)
    marks = {}
    for p in parts:
        _, high = probe.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=5)
        marks[p] = high
    return parts, marks


def group_lag(parts: list[int], marks: dict[int, int]) -> dict[str, float | None]:
    result = {}
    for group in GROUPS:
        lag = None
        try:
            committed = readers[group].committed(
                [TopicPartition(TOPIC, p) for p in parts], timeout=5
            )
            total = 0.0
            for tp in committed:
                if tp.offset is None or tp.offset < 0:
                    continue
                total += marks.get(tp.partition, 0) - tp.offset
            lag = total
        except Exception:
            lag = None
        result[group] = lag
    return result


def db_state() -> tuple[float | None, int]:
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT EXTRACT(EPOCH FROM (NOW() - TO_TIMESTAMP(MAX(ts)))),"
                " COUNT(*) FILTER (WHERE ts >= EXTRACT(EPOCH FROM NOW()) - 60)"
                " FROM latest_positions"
            )
            freshness, fresh = cur.fetchone()
            return (float(freshness) if freshness is not None else None), fresh
    finally:
        conn.close()


def db_pulse() -> tuple[int, float, int]:
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT"
                " (SELECT count(*) FROM latest_positions"
                "   WHERE updated_at > NOW() - interval '60 seconds'),"
                " (SELECT count(*) / 5.0 FROM route_stats"
                "   WHERE window_kind = '1min'"
                "   AND window_start > NOW() - interval '5 minutes'),"
                " (SELECT count(*) FROM alerts"
                "   WHERE created_at > NOW() - interval '60 seconds')"
            )
            positions, windows, alerts = cur.fetchone()
            return positions, float(windows), alerts
    finally:
        conn.close()


def save(rows: list[tuple[str, float]]):
    conn = connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO system_metrics (name, value) VALUES (%s, %s)", rows
                )
    finally:
        conn.close()


def db_alert_stale() -> int:
    """Красная точка -> алерт: данные старше STALE_AFTER_SEC, но не старее 30 мин;
    один алерт на эпизод (дедуп по последним 30 минутам)."""
    conn = connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO alerts (kind, route_id, vehicle_id, details)"
                    " SELECT 'signal_lost', p.route_id, p.vehicle_id,"
                    "  'Данные устарели: ' || ((EXTRACT(EPOCH FROM NOW()) - p.ts)::int / 60) || ' мин'"
                    " FROM latest_positions p"
                    " WHERE p.ts <= EXTRACT(EPOCH FROM NOW()) - %s"
                    " AND p.ts > EXTRACT(EPOCH FROM NOW()) - 1800"
                    " AND NOT EXISTS ("
                    "  SELECT 1 FROM alerts a"
                    "  WHERE a.vehicle_id = p.vehicle_id AND a.kind = 'signal_lost'"
                    "  AND a.created_at > NOW() - interval '30 minutes')"
                    " LIMIT 100",
                    (STALE_AFTER_SEC,),
                )
                return cur.rowcount
    finally:
        conn.close()


def cleanup():
    conn = connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM system_metrics WHERE ts < NOW() - (%s * interval '1 hour')",
                    (KEEP_HOURS,),
                )
    finally:
        conn.close()


def sample(prev_total: int | None, prev_at: float) -> tuple[int, float, list[tuple[str, float]]]:
    now = time.monotonic()
    parts, marks = topic_state()
    total = sum(marks.values())
    rows: list[tuple[str, float]] = []

    lags = group_lag(parts, marks)
    for group, lag in lags.items():
        if lag is not None:
            rows.append((f"lag_{group}", lag))

    dt = now - prev_at
    if prev_total is not None and dt > 0:
        rows.append(("topic_rate", (total - prev_total) / dt))

    freshness, fresh = db_state()
    if freshness is not None:
        rows.append(("e2e_latency", freshness))
    rows.append(("positions_fresh", float(fresh)))

    positions_per_min, windows_per_min, alerts_per_min = db_pulse()
    rows.append(("pulse_latest_positions", float(positions_per_min)))
    rows.append(("pulse_route_stats", windows_per_min))
    rows.append(("pulse_alerts", float(alerts_per_min)))

    fresh_alerts = db_alert_stale()
    if fresh_alerts:
        print(f"алертов о потере связи: +{fresh_alerts}", flush=True)

    summary = " ".join(f"{name}={value:.1f}" for name, value in rows)
    print(f"{summary}", flush=True)
    return total, now, rows


def main():
    prev_total = None
    prev_at = time.monotonic()
    n = 0
    while True:
        try:
            prev_total, prev_at, rows = sample(prev_total, prev_at)
            if rows:
                save(rows)
            if n % 60 == 0:
                cleanup()
        except Exception as e:
            print(f"sample failed: {e}", flush=True)
        n += 1
        time.sleep(SAMPLE_SEC)


if __name__ == "__main__":
    main()
