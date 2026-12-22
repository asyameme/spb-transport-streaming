import re
import time

import altair as alt
import folium
import pandas as pd
import psycopg2
import streamlit as st
from streamlit_folium import st_folium

from config import POSTGRES_DB, POSTGRES_HOST, POSTGRES_PASSWORD, POSTGRES_USER, STALE_AFTER_SEC

st.set_page_config(page_title="Транспорт СПб", layout="wide")

SPB_CENTER = [59.94, 30.33]
FRESH_SEC = 60
MAP_WINDOW_SEC = 30 * 60  # точки старше не рисуем: это машины, ушедшие в парк часы назад

TYPE_RU = {"bus": "автобус", "tram": "трамвай", "trolley": "троллейбус"}
ROUTE_LINE_COLOR = "#1f6feb"


LOWER_ABBR = {  # сокращения, которые в тексте пишутся строчными
    "ул.", "пр.", "пр-т", "пр-кт", "пл.", "г.", "д.", "км", "ш.", "наб.",
    "б-р", "пос.", "ст.", "пер.", "дер.", "обл.", "вл.", "корп.",
}
ORDINALS = re.compile(r"\d+-[ЙЯ]")  # 4-Й Км → 4-й км


def pretty_long_name(raw: str | None) -> str:
    """Чистит конечные из GTFS: «А.С. "КИРОВСКИЙ ЗАВОД" - МОСКОВСКИЙ ВОКЗАЛ»
    → «А.С. „Кировский завод“ — Московский вокзал»."""
    if not raw:
        return ""
    text = raw.replace(" - ", " — ")
    letters = [c for c in text if c.isalpha()]
    if letters and sum(c.isupper() for c in letters) / len(letters) > 0.7:  # КАПС из выгрузки
        def fix(word: str) -> str:
            core = word.strip("«»„“\"(),")
            if core.lower() in LOWER_ABBR:  # УЛ., Пр., КМ — из КАПСа выгрузки
                return word.replace(core, core.lower())
            if ORDINALS.fullmatch(core):  # порядковые: только последняя буква строчная
                return word[:-1] + word[-1].lower()
            if core == core.upper() and ("." in core or len(core) <= 3):
                return word  # аббревиатуры и коды: А.С., Ж.-Д., ЖК, 19Б
            for i, ch in enumerate(word):  # капитализируем первую БУКВУ (не кавычку/скобку)
                if ch.isalpha():
                    return word[:i] + ch.upper() + word[i + 1:].lower()
            return word

        text = " ".join(fix(word) for word in text.split(" "))
    out, opening = [], True  # парные кавычки вокруг внутренних названий
    for ch in text:
        if ch == '"':
            out.append("„" if opening else "“")
            opening = not opening
        else:
            out.append(ch)
    return "".join(out)


def route_label(short_name: str | None, long_name: str | None, ttype: str | None) -> str:
    """«Трамвай №52 «Сосновая Поляна — завод „Северная верфь“»»."""
    kind = TYPE_RU.get(ttype, ttype or "маршрут").capitalize()
    head = f"{kind} №{short_name}" if short_name else "маршрут"
    name = pretty_long_name(long_name)
    return f"{head} «{name}»" if name else head


def get_connection():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


def natural_key(text: str):
    """«№2» < «№10» при сортировке: числа сравниваем как числа."""
    return [int(part) if part.isdigit() else part for part in re.split(r"(\d+)", text or "")]


def fetch_route_options() -> list[tuple[str, str]]:
    """[(route_id, метка)] для маршрутов, у которых сейчас есть машины на линии."""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT DISTINCT p.route_id, r.short_name, r.long_name, r.transport_type"
                " FROM latest_positions p LEFT JOIN routes r ON r.route_id = p.route_id"
            )
            rows = cur.fetchall()
    finally:
        conn.close()
    options = []
    for route_id, short_name, long_name, ttype in rows:
        label = route_label(short_name, long_name, ttype) if short_name else f"id {route_id}"
        options.append((route_id, label))
    return sorted(options, key=lambda x: natural_key(x[1]))


@st.cache_data(ttl=3600)
def fetch_route_names() -> dict[str, str]:
    """route_id -> полная подпись маршрута (справочник статичен, кэш на час)."""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT route_id, short_name, long_name, transport_type FROM routes")
            return {
                route_id: route_label(short, long_name, ttype)
                for route_id, short, long_name, ttype in cur.fetchall()
            }
    finally:
        conn.close()


@st.cache_data(ttl=3600)
def fetch_route_shapes(route_id: str) -> list[list[list[float]]]:
    """Полилинии трассы маршрута (обычно две: туда и обратно)."""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT points FROM route_shapes WHERE route_id = %s", (route_id,))
            return [row[0] for row in cur.fetchall()]
    finally:
        conn.close()


def fetch_vehicles(route: str | None) -> list[tuple]:
    sql = (
        "SELECT vehicle_id, label, route_id, lat, lon, speed, bearing, ts"
        " FROM latest_positions WHERE ts >= EXTRACT(EPOCH FROM NOW()) - %s"
    )
    params: list = [MAP_WINDOW_SEC]
    if route is not None:
        sql += " AND route_id = %s"
        params.append(route)
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()
    finally:
        conn.close()


def point_color(age: float) -> str:
    if age <= FRESH_SEC:
        return "#2ecc71"
    if age <= STALE_AFTER_SEC:
        return "#f39c12"
    return "#e74c3c"


ESRI_ATTR = "Esri, HERE, Garmin, FAO, NOAA, USGS"
ESRI_BASE = (
    "https://server.arcgisonline.com/ArcGIS/rest/services/"
    "Canvas/World_Light_Gray_Base/MapServer/tile/{z}/{y}/{x}"
)
ESRI_LABELS = (
    "https://server.arcgisonline.com/ArcGIS/rest/services/"
    "Canvas/World_Light_Gray_Reference/MapServer/tile/{z}/{y}/{x}"
)


def base_map(fit_bounds=None) -> folium.Map:
    m = folium.Map(
        location=SPB_CENTER,
        zoom_start=11,
        tiles=ESRI_BASE,
        attr=ESRI_ATTR,
        prefer_canvas=True,
    )
    if fit_bounds:
        m.fit_bounds(fit_bounds)
    folium.TileLayer(tiles=ESRI_LABELS, attr=ESRI_ATTR, name="labels").add_to(m)
    m.get_root().html.add_child(folium.Element(
        "<style>"
        ".leaflet-control-attribution { font-size: 10px; opacity: 0.55; background: none; }"
        ".leaflet-control-attribution a[href*='leafletjs.com'] { display: none; }"
        ".leaflet-control-attribution::first-letter { color: transparent; }"
        "</style>"
    ))
    return m


@st.fragment(run_every="5s")
def metrics_panel(selected_route: str | None):
    # три счётчика считает Postgres — без выгрузки тысяч строк в Python
    sql = (
        "SELECT count(*), count(DISTINCT route_id),"
        " count(*) FILTER (WHERE ts >= EXTRACT(EPOCH FROM NOW()) - %s)"
        " FROM latest_positions WHERE ts >= EXTRACT(EPOCH FROM NOW()) - %s"
    )
    params: list = [STALE_AFTER_SEC, MAP_WINDOW_SEC]
    if selected_route is not None:
        sql += " AND route_id = %s"
        params.append(selected_route)
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            total, routes, online = cur.fetchone()
    finally:
        conn.close()

    col1, col2, col3 = st.columns(3)
    col1.metric("машин на карте", total)
    col2.metric("маршрутов", routes)
    col3.metric("онлайн", online)


@st.fragment(run_every="10s")
def map_panel(selected_route: str | None):
    rows = fetch_vehicles(selected_route)
    now = time.time()
    names = fetch_route_names()

    shapes = fetch_route_shapes(selected_route) if selected_route else []

    fg = folium.FeatureGroup(name="vehicles")
    # сначала трасса — линии лягут под маркеры машин
    for points in shapes:
        fg.add_child(
            folium.PolyLine(
                points,
                color=ROUTE_LINE_COLOR,
                weight=5,
                opacity=0.8,
                tooltip=names.get(selected_route, selected_route),
            )
        )
    for vehicle_id, label, route_id, lat, lon, speed, bearing, ts in rows:
        age = now - ts
        popup = (
            f"ТС {vehicle_id} · борт {label}<br>"
            f"маршрут {names.get(route_id, route_id)}<br>"
            f"скорость {(speed or 0) * 3.6:.0f} км/ч<br>"
            f"возраст данных {age:.0f} с"
        )
        fg.add_child(
            folium.CircleMarker(
                [lat, lon],
                radius=6,
                color=point_color(age),
                fill=True,
                fill_opacity=0.9,
                popup=folium.Popup(popup, max_width=220),
            )
        )

    bounds = None
    if shapes:
        lats = [p[0] for line in shapes for p in line]
        lons = [p[1] for line in shapes for p in line]
        bounds = [[min(lats), min(lons)], [max(lats), max(lons)]]

    with st.container(key="live_map_panel"):
        st_folium(
            base_map(fit_bounds=bounds),
            feature_group_to_add=fg,
            key="live_map",
            returned_objects=[],
            use_container_width=True,
            height=520,
        )


# Keep the map fully visible while Streamlit waits for the next update.
st.html("""
    <style>
        .st-key-live_map_panel [data-testid="stElementContainer"][data-stale="true"] {
            opacity: 1 !important;
        }
    </style>
""")
st.title("🚌 Наземный транспорт СПб — live")


@st.fragment(run_every="10s")
def alerts_panel(col):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT to_char(a.created_at AT TIME ZONE 'Europe/Moscow', 'HH24:MI:SS'),"
                " CASE a.kind WHEN 'signal_lost' THEN 'Потеря связи'"
                "             WHEN 'stationary' THEN 'Долгая стоянка' END,"
                " a.route_id, a.vehicle_id, a.details"
                " FROM alerts a"
                " WHERE a.kind IN ('signal_lost', 'stationary')"
                " AND a.created_at > now() - interval '30 minutes'"
                " ORDER BY a.created_at DESC LIMIT 20"
            )
            names = fetch_route_names()
            rows = [(t, kind, names.get(rid, rid), vid, det) for t, kind, rid, vid, det in cur.fetchall()]
    finally:
        conn.close()
    col.subheader("⚡ Алерты (последние 30 мин)")
    if not rows:
        col.caption("За последние 30 минут событий нет.")
        return

    col.dataframe(
        rows,
        use_container_width=True,
        column_config={
            "0": "время", "1": "тип", "2": "маршрут", "3": "ТС", "4": "детали",
        },
        hide_index=True,
        height=260,
    )


@st.fragment(run_every="10s")
def routes_panel(col):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT DISTINCT ON (s.route_id)"
                " s.route_id, s.vehicles,"
                " round(s.avg_speed * 3.6) AS kmh, s.window_start"
                " FROM route_stats s"
                " WHERE s.window_kind = '1min'"
                " ORDER BY s.route_id, s.window_start DESC"
            )
            names = fetch_route_names()
            rows = [
                (names.get(rid, rid), vehicles, kmh, window_start)
                for rid, vehicles, kmh, window_start in cur.fetchall()
            ]
            rows.sort(key=lambda row: natural_key(row[0]))
    finally:
        conn.close()
    col.subheader("📋 Маршруты (последняя минута)")
    col.dataframe(
        rows,
        use_container_width=True,
        column_config={
            "0": "маршрут", "1": "машин", "2": "км/ч", "3": None,
        },
        hide_index=True,
        height=260,
    )


METRIC_RU = {
    "lag_latest": "latest (карта)",
    "lag_processors": "processors (Flink SQL)",
    "lag_ghosts": "ghosts (потери связи)",
    "topic_rate": "поток в топик",
    "e2e_latency": "сквозная задержка",
    "positions_fresh": "свежих позиций",
    "pulse_latest_positions": "latest_positions",
    "pulse_route_stats": "route_stats, окон",
    "pulse_alerts": "alerts",
}


def fetch_system_latest() -> dict[str, float]:
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT DISTINCT ON (name) name, value FROM system_metrics"
                " ORDER BY name, ts DESC"
            )
            return {name: value for name, value in cur.fetchall()}
    finally:
        conn.close()


def fetch_system_history(minutes: int) -> pd.DataFrame:
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT ts, name, value FROM system_metrics"
                " WHERE ts > NOW() - (%s * interval '1 minute') ORDER BY ts",
                (minutes,),
            )
            rows = cur.fetchall()
    finally:
        conn.close()
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows, columns=["ts", "name", "value"])
    return df.pivot_table(index="ts", columns="name", values="value").ffill()


def timeline_chart(df: pd.DataFrame, height: int = 220):
    """Линейный график с зумом (колесо) и панорамой (перетаскивание)."""
    source = df.reset_index().melt("ts", var_name="metric", value_name="value")
    return (
        alt.Chart(source)
        .mark_line(clip=True)
        .encode(
            x=alt.X("ts:T", title=None),
            y=alt.Y("value:Q", title=None),
            color=alt.Color("metric:N", legend=alt.Legend(title=None)),
            tooltip=["ts:T", "metric:N", alt.Tooltip("value:Q", format=".1f")],
        )
        .interactive()
        .properties(height=height)
    )


@st.fragment(run_every="5s")
def system_metrics_panel():
    latest = fetch_system_latest()
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("поток, сообщ/с", f"{latest.get('topic_rate', 0):.0f}")
    c2.metric("лаг latest", f"{latest.get('lag_latest', 0):.0f}")
    c3.metric("лаг processors", f"{latest.get('lag_processors', 0):.0f}")
    c4.metric("сквозная задержка", f"{latest.get('e2e_latency', 0):.0f} с")


@st.fragment
def system_history_panel():
    st.button("🔄 Обновить графики", key="refresh_charts")
    st.caption("Колесо мыши — масштаб, перетаскивание — прокрутка по времени; авто-обновление выключено, чтобы зум не сбрасывался.")

    df = fetch_system_history(60)
    if df.empty:
        st.caption("Метрики ещё собираются — сервис monitor пишет замеры каждые 5 секунд.")
        return

    if "topic_rate" in df.columns:
        st.caption("Поток в топик, сообщ/с")
        st.altair_chart(timeline_chart(df[["topic_rate"]].rename(columns=METRIC_RU)), use_container_width=True)
    lag_cols = sorted(c for c in df.columns if c.startswith("lag_"))
    if lag_cols:
        st.caption("Lag consumer-групп, сообщений (меньше — лучше)")
        st.altair_chart(timeline_chart(df[lag_cols].rename(columns=METRIC_RU)), use_container_width=True)
    if "e2e_latency" in df.columns:
        st.caption("Сквозная задержка: событие → Postgres, с")
        st.altair_chart(timeline_chart(df[["e2e_latency"]].rename(columns=METRIC_RU)), use_container_width=True)
    pulse_cols = sorted(c for c in df.columns if c.startswith("pulse_"))
    if pulse_cols:
        st.caption("Пульс таблиц, записей/мин (route_stats — окон/мин, среднее за 5 мин)")
        st.altair_chart(timeline_chart(df[pulse_cols].rename(columns=METRIC_RU)), use_container_width=True)

    with st.expander("🎬 Сценарий демо масштабируемости"):
        st.markdown(
            "1. Убедись: лаг `latest` около нуля, поток базовый (один poller).\n"
            "2. **Нагрузка ×10** — ещё девять поллеров (имя сервиса в конце обязательно,\n"
            "иначе compose разбудит одноразовые flink-job и static-loader):\n"
            "\n"
            "    ```\n"
            "    docker compose up -d --scale poller=10 poller\n"
            "    ```\n"
            "\n"
            "    На графике: поток вырастет в ~10 раз, лаг `latest` поползёт вверх — один консьюмер не успевает.\n"
            "3. **Масштабируем обработку** — Kafka ребалансирует 6 партиций на четыре консьюмера:\n"
            "\n"
            "    ```\n"
            "    docker compose up -d --scale consumer=4 consumer\n"
            "    ```\n"
            "\n"
            "    Лаг на графике переламывается вниз — горизонтальное масштабирование доказано.\n"
            "4. Вернуть как было:\n"
            "\n"
            "    ```\n"
            "    docker compose up -d --scale poller=1 --scale consumer=1 poller consumer\n"
            "    ```\n"
        )
        st.caption(
            "Джобы Flink масштабируются иначе — parallelism задаётся при подаче "
            "(перезапуск из savepoint), поэтому демо делается на consumer-группе."
        )


@st.fragment(run_every="10s")
def traffic_panel(col):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "WITH latest AS ("
                "  SELECT DISTINCT ON (route_id) route_id, vehicles, avg_speed, window_start"
                "  FROM route_stats WHERE window_kind = '1min'"
                "  ORDER BY route_id, window_start DESC"
                "), baseline AS ("
                "  SELECT route_id, avg(avg_speed) AS base_speed"
                "  FROM route_stats"
                "  WHERE window_kind = '1min' AND window_start > NOW() - interval '1 hour'"
                "  GROUP BY route_id"
                ")"
                " SELECT l.route_id, l.vehicles, l.avg_speed,"
                "        l.avg_speed / b.base_speed AS idx"
                " FROM latest l JOIN baseline b ON b.route_id = l.route_id"
                " WHERE l.vehicles >= 3 AND b.base_speed > 0"
                " AND l.window_start > NOW() - interval '6 minutes'"
                " ORDER BY idx ASC LIMIT 10"
            )
            rows = cur.fetchall()
    finally:
        conn.close()
    names = fetch_route_names()
    table = [
        (
            "🔴" if idx < 0.6 else ("🟠" if idx < 0.8 else "🟢"),
            names.get(rid, rid),
            vehicles,
            round((speed or 0) * 3.6),
            f"{idx * 100:.0f}%",
        )
        for rid, vehicles, speed, idx in rows
    ]
    col.subheader("🚦 Индекс пробок — медленнее своей нормы")
    if not table:
        col.caption("Маршрутов с тремя и более машинами сейчас нет.")
        return
    col.dataframe(
        table,
        use_container_width=True,
        column_config={
            "0": None, "1": "маршрут", "2": "машин", "3": "км/ч", "4": "от нормы",
        },
        hide_index=True,
        height=280,
    )
    col.caption("Сравнение с собственной средней скоростью за час; показаны маршруты с ≥3 машинами.")


@st.fragment(run_every="10s")
def speed_panel(col):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT"
                " count(*) FILTER (WHERE speed * 3.6 < 1),"
                " count(*) FILTER (WHERE speed * 3.6 >= 1 AND speed * 3.6 < 10),"
                " count(*) FILTER (WHERE speed * 3.6 >= 10 AND speed * 3.6 < 20),"
                " count(*) FILTER (WHERE speed * 3.6 >= 20 AND speed * 3.6 < 30),"
                " count(*) FILTER (WHERE speed * 3.6 >= 30)"
                " FROM latest_positions"
                " WHERE speed IS NOT NULL AND ts >= EXTRACT(EPOCH FROM NOW()) - %s",
                (STALE_AFTER_SEC,),
            )
            counts = cur.fetchone()
    finally:
        conn.close()
    col.subheader("📊 Скорости в городе, км/ч")
    col.bar_chart(
        pd.DataFrame({"машин": list(counts)}, index=["0-1 стоит", "1-10", "10-20", "20-30", "30+"])
    )


tab_map, tab_sys = st.tabs(["🗺️ Карта", "🖥️ Система"])

with tab_map:
    options = fetch_route_options()
    choice = st.selectbox("Маршрут", ["все"] + [label for _, label in options])
    selected = None if choice == "все" else next(rid for rid, label in options if label == choice)
    metrics_panel(selected)

    col_traffic, col_speed = st.columns([3, 2])
    with col_traffic:
        traffic_panel(col_traffic)
    speed_panel(col_speed)

    map_panel(selected)

    col_alerts, col_routes = st.columns(2)
    with col_alerts:
        alerts_panel(col_alerts)
    routes_panel(col_routes)

    st.caption(
        f"🟢 свежие (<{FRESH_SEC} с) · 🟠 до {STALE_AFTER_SEC // 60} мин · 🔴 устаревшие · "
        f"точки старше {MAP_WINDOW_SEC // 60} мин не показываются (машины в парке) · "
        "синяя линия — трасса выбранного маршрута · карта обновляется каждые 10 с, метрики — каждые 5 с"
    )

with tab_sys:
    system_metrics_panel()
    system_history_panel()
