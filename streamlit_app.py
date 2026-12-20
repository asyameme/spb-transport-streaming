import time

import folium
import psycopg2
import streamlit as st
from streamlit_folium import st_folium

from config import POSTGRES_DB, POSTGRES_HOST, POSTGRES_PASSWORD, POSTGRES_USER, STALE_AFTER_SEC

st.set_page_config(page_title="Транспорт СПб", layout="wide")

SPB_CENTER = [59.94, 30.33]
FRESH_SEC = 60


def get_connection():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


def fetch_routes() -> list[str]:
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT DISTINCT route_id FROM latest_positions ORDER BY route_id")
            return [row[0] for row in cur.fetchall()]
    finally:
        conn.close()


def fetch_vehicles(route: str | None) -> list[tuple]:
    sql = "SELECT vehicle_id, label, route_id, lat, lon, speed, bearing, ts FROM latest_positions"
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            if route is None:
                cur.execute(sql)
            else:
                cur.execute(sql + " WHERE route_id = %s", (route,))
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


def base_map() -> folium.Map:
    m = folium.Map(
        location=SPB_CENTER,
        zoom_start=11,
        tiles=ESRI_BASE,
        attr=ESRI_ATTR,
        prefer_canvas=True,
    )
    folium.TileLayer(tiles=ESRI_LABELS, attr=ESRI_ATTR, name="labels").add_to(m)
    m.get_root().html.add_child(folium.Element(
        "<style>"
        ".leaflet-control-attribution { font-size: 10px; opacity: 0.55; background: none; }"
        ".leaflet-control-attribution a[href*='leafletjs.com'] { display: none; }"
        ".leaflet-control-attribution::first-letter { color: transparent; }"
        "</style>"
    ))
    return m


@st.fragment(run_every="3s")
def metrics_panel(selected_route: str | None):
    rows = fetch_vehicles(selected_route)
    now = time.time()

    col1, col2, col3 = st.columns(3)
    col1.metric("машин на карте", len(rows))
    col2.metric("маршрутов", len({row[2] for row in rows}))
    col3.metric("онлайн", sum(1 for row in rows if now - row[7] <= STALE_AFTER_SEC))


@st.fragment(run_every="10s")
def map_panel(selected_route: str | None):
    rows = fetch_vehicles(selected_route)
    now = time.time()

    fg = folium.FeatureGroup(name="vehicles")
    for vehicle_id, label, route_id, lat, lon, speed, bearing, ts in rows:
        age = now - ts
        popup = (
            f"ТС {vehicle_id} · борт {label}<br>"
            f"маршрут {route_id}<br>"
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

    with st.container(key="live_map_panel"):
        st_folium(
            base_map(),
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

routes = fetch_routes()
choice = st.selectbox("Маршрут", ["все"] + routes)
selected = None if choice == "все" else choice
metrics_panel(selected)
map_panel(selected)

st.caption(f"🟢 свежие (<{FRESH_SEC} с) · 🟠 до {STALE_AFTER_SEC // 60} мин · 🔴 устаревшие · карта обновляется каждые 10 с, метрики — каждые 3 с")
