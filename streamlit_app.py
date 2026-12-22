import re
import time

import altair as alt
import folium
import pandas as pd
import psycopg2
import streamlit as st
from streamlit_folium import st_folium

from config import POSTGRES_DB, POSTGRES_HOST, POSTGRES_PASSWORD, POSTGRES_USER, STALE_AFTER_SEC

st.set_page_config(page_title="Транспорт Петербурга", layout="wide")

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


def summary(items: list[tuple[str, str]]) -> None:
    entries = "".join(f"<div><dt>{label}</dt><dd>{value}</dd></div>" for label, value in items)
    st.html(f'<dl class="transport-summary">{entries}</dl>')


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

    summary([
        ("На карте", f"{total:,}".replace(",", " ")),
        ("Маршруты", str(routes)),
        ("На связи", f"{online:,}".replace(",", " ")),
    ])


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


@st.fragment(run_every="10s")
def alerts_panel():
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
    st.subheader("Алерты за 30 минут", anchor=False)
    if not rows:
        st.caption("Событий пока нет.")
        return

    st.dataframe(
        pd.DataFrame(rows, columns=["Время", "Событие", "Маршрут", "ТС", "Детали"]),
        width="stretch",
        hide_index=True,
        height=242,
    )


@st.fragment(run_every="10s")
def routes_panel():
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "WITH last1 AS ("
                "  SELECT DISTINCT ON (route_id) route_id, vehicles, avg_speed"
                "  FROM route_stats WHERE window_kind = '1min'"
                "  ORDER BY route_id, window_start DESC"
                "), last5 AS ("
                "  SELECT DISTINCT ON (route_id) route_id, avg_speed"
                "  FROM route_stats WHERE window_kind = '5min'"
                "  ORDER BY route_id, window_start DESC"
                ")"
                " SELECT l.route_id, l.vehicles,"
                "        round(l.avg_speed * 3.6), round(f.avg_speed * 3.6)"
                " FROM last1 l LEFT JOIN last5 f ON f.route_id = l.route_id"
                " ORDER BY l.route_id"
            )
            names = fetch_route_names()
            rows = [
                (names.get(rid, rid), vehicles, kmh1, kmh5)
                for rid, vehicles, kmh1, kmh5 in cur.fetchall()
            ]
            rows.sort(key=lambda row: natural_key(row[0]))
    finally:
        conn.close()
    st.subheader("Маршруты", anchor=False)
    st.caption("Минутный срез и сглаженное среднее за 5 минут по каждому маршруту.")
    st.dataframe(
        pd.DataFrame(rows, columns=["Маршрут", "Машин", "км/ч (минута)", "км/ч (5 мин)"]),
        width="stretch",
        hide_index=True,
        height=260,
    )


METRIC_RU = {
    "lag_latest": "Карта",
    "lag_processors": "Статистика маршрутов",
    "lag_ghosts": "Алерты",
    "topic_rate": "Входящий поток",
    "e2e_latency": "Возраст данных",
    "pulse_latest_positions": "Позиции",
    "pulse_route_stats": "Окна статистики",
    "pulse_alerts": "Алерты",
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
            color=alt.Color(
                "metric:N",
                legend=alt.Legend(title=None, orient="bottom") if len(df.columns) > 1 else None,
                scale=alt.Scale(range=["#326d9c", "#be722f", "#6e658d"]),
            ),
            tooltip=[
                alt.Tooltip("ts:T", title="Время"),
                alt.Tooltip("metric:N", title="Метрика"),
                alt.Tooltip("value:Q", title="Значение", format=".1f"),
            ],
        )
        .interactive()
        .properties(height=height)
    )


@st.fragment(run_every="5s")
def system_metrics_panel():
    latest = fetch_system_latest()
    summary([
        ("Поток, сообщ/с", f"{latest['topic_rate']:.0f}" if "topic_rate" in latest else "—"),
        ("Лаг карты", f"{latest['lag_latest']:.0f}" if "lag_latest" in latest else "—"),
        ("Лаг статистики", f"{latest['lag_processors']:.0f}" if "lag_processors" in latest else "—"),
        ("Возраст последней позиции", f"{latest['e2e_latency']:.0f} с" if "e2e_latency" in latest else "—"),
    ])


@st.fragment
def system_history_panel():
    with st.container(horizontal=True, horizontal_alignment="distribute", vertical_alignment="center"):
        st.caption("Последний час · масштаб колесом, прокрутка перетаскиванием")
        st.button("Обновить графики", key="refresh_charts")

    df = fetch_system_history(60)
    if df.empty:
        st.caption("История метрик пока пуста.")
        return

    lag_cols = sorted(c for c in df.columns if c.startswith("lag_"))
    pulse_cols = sorted(c for c in df.columns if c.startswith("pulse_"))
    charts = [
        ("Входящий поток, сообщ/с", ["topic_rate"]),
        ("Лаг групп Kafka, сообщений", lag_cols),
        ("Возраст последней позиции, с", ["e2e_latency"]),
        ("Запись в базу, событий/мин", pulse_cols),
    ]
    available = [(label, cols) for label, cols in charts if cols and all(c in df for c in cols)]
    for i in range(0, len(available), 2):
        for col, (label, cols) in zip(st.columns(2, gap="medium"), available[i:i + 2]):
            with col:
                st.markdown(f"**{label}**")
                st.altair_chart(timeline_chart(df[cols].rename(columns=METRIC_RU)), width="stretch")


@st.fragment(run_every="10s")
def traffic_panel():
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
            names.get(rid, rid),
            vehicles,
            round((speed or 0) * 3.6),
            f"{idx * 100:.0f}%",
        )
        for rid, vehicles, speed, idx in rows
    ]
    st.subheader("Скорость относительно средней", anchor=False)
    if not table:
        st.caption("Пока нет маршрутов с тремя машинами и более.")
        return
    st.caption("Сравнение со средним за час. От трёх машин на маршруте.")
    st.dataframe(
        pd.DataFrame(table, columns=["Маршрут", "Машин", "км/ч", "От средней"]),
        width="stretch",
        hide_index=True,
        height=242,
    )


@st.fragment(run_every="10s")
def speed_panel():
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
    st.subheader("Скорость в городе", anchor=False)
    st.caption("Машины со свежей позицией и известной скоростью.")
    bands = ["0–1", "1–10", "10–20", "20–30", "30+"]
    chart = (
        alt.Chart(pd.DataFrame({"Диапазон": bands, "Машин": counts}))
        .mark_bar(color="#326d9c")
        .encode(
            x=alt.X("Диапазон:N", title="км/ч", sort=bands, axis=alt.Axis(labelAngle=0)),
            y=alt.Y("Машин:Q", title=None),
            tooltip=[alt.Tooltip("Диапазон:N", title="км/ч"), alt.Tooltip("Машин:Q")],
        )
        .properties(height=204)
    )
    st.altair_chart(chart, width="stretch")


st.html("""
    <style>
        [data-testid="stAppDeployButton"] { display: none; }
        .stMainBlockContainer { padding-top: 3.75rem; padding-bottom: 2rem; }
        .stMainBlockContainer h1 {
            font-size: clamp(1.75rem, 3.5vw, 2.45rem);
            letter-spacing: -0.035em;
            padding-block: 0 0.25rem;
        }
        .stMainBlockContainer h3 {
            font-size: 1.15rem;
            letter-spacing: -0.015em;
            padding-block: 0.25rem 0;
        }
        .stTabs [role="tablist"] { gap: 1.25rem; }
        .stTabs [role="tab"][aria-selected="true"] { color: inherit; font-weight: 600; }
        .stTabs [aria-selected="true"] .react-aria-SelectionIndicator { background-color: #326d9c; }

        .transport-summary {
            display: flex;
            flex-wrap: wrap;
            gap: 0.65rem clamp(1rem, 3vw, 2.75rem);
            margin: 0;
            padding: 0.125rem 0;
        }
        .transport-summary dt, .map-legend { font-size: 0.8125rem; }
        .transport-summary dt, .map-legend-label { opacity: 0.7; }
        .transport-summary dd {
            font-size: 1.4rem;
            font-weight: 600;
            line-height: 1.25;
            font-variant-numeric: tabular-nums;
            margin: 0;
        }
        .map-legend {
            display: flex;
            flex-wrap: wrap;
            gap: 0.25rem 1rem;
            align-items: center;
        }
        .map-legend-item { display: inline-flex; gap: 0.4rem; align-items: center; }
        .map-legend-item::before {
            content: "";
            width: 0.55rem;
            height: 0.55rem;
            border-radius: 50%;
            background: var(--swatch);
        }
        .map-legend-route::before { width: 0.85rem; height: 0.2rem; border-radius: 0; }

        @media (max-width: 640px) {
            .st-key-map_controls [data-testid="stHorizontalBlock"] { gap: 0.625rem; }
            .st-key-map_controls [data-testid="stColumn"] { flex: 1 1 100%; }
        }

        /* Keep the map and its counters visible while Streamlit waits for an update. */
        .st-key-live_map_panel [data-testid="stElementContainer"][data-stale="true"],
        [data-testid="stElementContainer"][data-stale="true"]:has(.transport-summary) {
            opacity: 1 !important;
        }
    </style>
""")
st.title("Транспорт Петербурга", anchor=False)
tab_map, tab_analysis, tab_system = st.tabs(["Карта", "Аналитика", "Система"])

with tab_map:
    with st.container(key="map_controls"):
        filter_col, summary_col = st.columns([5, 4], vertical_alignment="bottom")
        with filter_col:
            labels = dict(fetch_route_options())
            selected = st.selectbox(
                "Маршрут",
                [None, *labels],
                format_func=lambda route_id: "Все маршруты" if route_id is None else labels[route_id],
            )
        with summary_col:
            metrics_panel(selected)

    map_panel(selected)

    fresh_min = FRESH_SEC // 60
    stale_min = STALE_AFTER_SEC // 60
    visible_min = MAP_WINDOW_SEC // 60
    route_legend = ""
    if selected:
        route_legend = (
            f'<span class="map-legend-item map-legend-route" style="--swatch:{ROUTE_LINE_COLOR}">'
            'Трасса маршрута</span>'
        )
    st.html(f"""
        <div class="map-legend">
            <span class="map-legend-label">Возраст координат</span>
            <span class="map-legend-item" style="--swatch:{point_color(0)}">До {fresh_min} мин</span>
            <span class="map-legend-item" style="--swatch:{point_color(STALE_AFTER_SEC)}">{fresh_min}–{stale_min} мин</span>
            <span class="map-legend-item" style="--swatch:{point_color(MAP_WINDOW_SEC)}">{stale_min}–{visible_min} мин</span>
            {route_legend}
        </div>
    """)
    alerts_panel()

with tab_analysis:
    col_traffic, col_speed = st.columns([3, 2], gap="medium")
    with col_traffic:
        traffic_panel()
    with col_speed:
        speed_panel()
    routes_panel()

with tab_system:
    system_metrics_panel()
    system_history_panel()
