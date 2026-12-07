"""Cluj-Napoca traffic serving and visualization dashboard.

Run with: streamlit run app.py

Live data is intentionally consumed through small HTTP/Redis adapters so the
frontend stays independent of the batch and streaming implementation details.
See README.md for the expected payload shape and environment variables.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from dateutil import parser
from typing import Any

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import requests
import streamlit as st

st.set_page_config(page_title="Cluj Traffic Intelligence", page_icon="🚦", layout="wide")

CITY_CENTER = (46.7712, 23.6236)
ROAD_SEGMENTS = [
    ("Calea Florești", 46.7544, 23.5581, 46.7663, 23.5760),
    ("Memorandumului", 46.7689, 23.5874, 46.7700, 23.5940),
    ("Bulevardul 21 Decembrie", 46.7711, 23.5994, 46.7733, 23.6080),
    ("Calea Turzii", 46.7581, 23.6082, 46.7692, 23.6154),
    ("Aurel Vlaicu", 46.7771, 23.6370, 46.7787, 23.6503),
    ("Fabricii", 46.7801, 23.6250, 46.7820, 23.6425),
    ("Horea", 46.7781, 23.5801, 46.7771, 23.5900),
    ("Observatorului", 46.7535, 23.5962, 46.7598, 23.6030),
    ("Mănăștur", 46.7521, 23.5701, 46.7585, 23.5807),
    ("Piața Avram Iancu", 46.7718, 23.5965, 46.7733, 23.6001),
]


def demo_data() -> tuple[pd.DataFrame, pd.DataFrame, list[dict[str, Any]]]:
    """Provide deterministic fallback data for a usable first launch."""
    now = datetime.now(timezone.utc)
    batch_rows, event_rows = [], []
    for i, (road, lat1, lon1, lat2, lon2) in enumerate(ROAD_SEGMENTS):
        rush = 1.0 if 7 <= now.astimezone().hour <= 9 or 16 <= now.astimezone().hour <= 19 else 0.65
        speed = max(8, min(55, (48 - (i * 7 % 27)) * rush))
        batch_rows.append({"road_name": road, "avg_speed_kmh": round(speed + 5, 1),
                           "avg_delay_min": round(max(0, (45 - speed) / 8), 1),
                           "observation_count": 110 + i * 19, "hour": now.hour,
                           "latitude": (lat1 + lat2) / 2, "longitude": (lon1 + lon2) / 2})
        if speed < 35:
            event_rows.append({"event_id": f"demo-{i}", "road_name": road,
                               "event_type": "congestion", "severity": "high" if speed < 22 else "medium",
                               "occurred_at": (now - timedelta(minutes=5 + i * 4)).isoformat(),
                               "latitude": (lat1 + lat2) / 2, "longitude": (lon1 + lon2) / 2,
                               "description": f"Traffic moving at {speed:.0f} km/h"})
    routes = [
        {"name": "City Centre → Mănăștur", "duration_min": 18, "distance_km": 5.2,
         "traffic_level": "Moderate", "roads": ["Memorandumului", "Calea Florești", "Mănăștur"]},
        {"name": "City Centre → Mărăști", "duration_min": 12, "distance_km": 3.8,
         "traffic_level": "Light", "roads": ["Bulevardul 21 Decembrie", "Aurel Vlaicu"]},
        {"name": "City Centre → Zorilor", "duration_min": 16, "distance_km": 4.1,
         "traffic_level": "Heavy", "roads": ["Piața Avram Iancu", "Calea Turzii", "Observatorului"]},
    ]
    return pd.DataFrame(batch_rows), pd.DataFrame(event_rows), routes


def _records(payload: Any) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        for key in ("data", "results", "events", "segments", "observations"):
            if isinstance(payload.get(key), list):
                return payload[key]
    return []


@st.cache_data(ttl=45, show_spinner=False)
def load_batch() -> pd.DataFrame:
    url = os.getenv("BATCH_API_URL", "").strip()
    if url:
        try:
            response = requests.get(url, timeout=8)
            response.raise_for_status()
            return pd.DataFrame(_records(response.json()))
        except (requests.RequestException, ValueError):
            pass
    path = os.getenv("BATCH_DATA_PATH", "").strip()
    if path and os.path.isfile(path):
        try:
            return pd.read_parquet(path) if path.lower().endswith(".parquet") else pd.read_csv(path)
        except (OSError, ValueError, ImportError):
            pass
    return pd.DataFrame()


@st.cache_data(ttl=10, show_spinner=False)
def load_events() -> pd.DataFrame:
    url = os.getenv("SPEED_API_URL", "").strip()
    if url:
        try:
            response = requests.get(url, timeout=6)
            response.raise_for_status()
            return pd.DataFrame(_records(response.json()))
        except (requests.RequestException, ValueError):
            pass
    redis_url = os.getenv("REDIS_URL", "").strip()
    if redis_url:
        try:
            import redis
            client = redis.Redis.from_url(redis_url, decode_responses=True, socket_timeout=3)
            key = os.getenv("REDIS_EVENTS_KEY", "traffic:events:recent")
            values = client.lrange(key, 0, 999)
            return pd.DataFrame([json.loads(item) for item in values])
        except Exception:
            pass
    return pd.DataFrame()


def normalise_batch(data: pd.DataFrame) -> pd.DataFrame:
    if data.empty:
        return data
    aliases = {"road": "road_name", "segment_name": "road_name", "avg_speed": "avg_speed_kmh",
               "average_speed_kmh": "avg_speed_kmh", "speed_kmh": "avg_speed_kmh",
               "delay_min": "avg_delay_min", "average_delay_min": "avg_delay_min",
               "lat": "latitude", "lon": "longitude", "lng": "longitude", "count": "observation_count"}
    data = data.rename(columns={k: v for k, v in aliases.items() if k in data and v not in data})
    for col in ("avg_speed_kmh", "avg_delay_min", "latitude", "longitude", "observation_count", "hour"):
        if col in data:
            data[col] = pd.to_numeric(data[col], errors="coerce")
    if "road_name" not in data:
        data["road_name"] = "Unnamed road segment"
    if "avg_speed_kmh" not in data:
        data["avg_speed_kmh"] = 0
    if "avg_delay_min" not in data:
        data["avg_delay_min"] = 0
    if "observation_count" not in data:
        data["observation_count"] = 0
    return data.dropna(subset=["avg_speed_kmh"])


def normalise_events(data: pd.DataFrame) -> pd.DataFrame:
    if data.empty:
        return data
    aliases = {"road": "road_name", "type": "event_type", "timestamp": "occurred_at",
               "time": "occurred_at", "lat": "latitude", "lon": "longitude", "lng": "longitude"}
    data = data.rename(columns={k: v for k, v in aliases.items() if k in data and v not in data})
    if "occurred_at" in data:
        data["occurred_at"] = pd.to_datetime(data["occurred_at"], errors="coerce", utc=True)
    if "road_name" not in data:
        data["road_name"] = "Unknown road"
    if "event_type" not in data:
        data["event_type"] = "traffic event"
    if "severity" not in data:
        data["severity"] = "medium"
    return data


def severity(speed: float) -> str:
    return "Heavy" if speed < 20 else "Moderate" if speed < 35 else "Free flowing"


st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700&family=Manrope:wght@500;600;700;800&display=swap');
.stApp 
{ 
    font-family: 'DM Sans', sans-serif; 
    }
h1,h2,h3 
{ 
    font-family: 'Manrope', sans-serif; 
    letter-spacing: -.035em; color: #14213d; 
}
[data-testid="stMetric"] 
{ 
    border: 1px solid #e8edf5; 
    padding: 18px 20px; 
    border-radius: 14px; 
    box-shadow: 0 2px 8px #18315308; 
}
[data-testid="stMetricLabel"] 
{
    color: #69768d; 
}
.eyebrow 
{ 
    color:#5971a0; 
    text-transform:uppercase; 
    letter-spacing:.12em; 
    font-size:.72rem; 
    font-weight:700; 
}
.subtle 
{ 
    color:#69768d; 
}
</style>
""", unsafe_allow_html=True)

st.sidebar.markdown("## Cluj Traffic")
st.sidebar.caption("CITY MOBILITY INTELLIGENCE")
st.sidebar.divider()
st.sidebar.markdown("### Dashboard controls")
window = st.sidebar.selectbox("Analysis window", ["Last hour", "Today", "Last 7 days"], index=0)
area = st.sidebar.selectbox("Area", ["All Cluj-Napoca", "City centre", "Mănăștur", "Mărăști", "Zorilor"])
show_events = st.sidebar.toggle("Show live incidents", value=True)
show_routes = st.sidebar.toggle("Show route recommendations", value=True)
st.sidebar.divider()
st.sidebar.caption("Batch aggregates refresh every 45 seconds. Live events refresh every 10 seconds.")
if st.sidebar.button("↻ Refresh data", width='stretch'):
    st.cache_data.clear()
    st.rerun()

batch_live, events_live = normalise_batch(load_batch()), normalise_events(load_events())
demo_batch, demo_events, demo_routes = demo_data()
using_batch_demo, using_event_demo = batch_live.empty, events_live.empty
batch = demo_batch if using_batch_demo else batch_live.copy()
events = normalise_events(demo_events if using_event_demo else events_live.copy())
if area != "All Cluj-Napoca":
    term = area.split()[0].casefold()
    batch = batch[batch.road_name.astype(str).str.casefold().str.contains(term, na=False)]
    events = events[events.road_name.astype(str).str.casefold().str.contains(term, na=False)]
    if batch.empty:
        batch = demo_batch[demo_batch.road_name.str.casefold().str.contains(term, na=False)]

st.markdown('<div class="eyebrow">URBAN MOBILITY · CLUJ-NAPOCA</div>', unsafe_allow_html=True)
st.title("Traffic intelligence")
st.markdown('<p class="subtle">A live view of road conditions, historical patterns and recommended journeys.</p>', unsafe_allow_html=True)
now_local = datetime.now().astimezone()
st.caption(f"Updated {now_local.strftime('%H:%M:%S %Z')} · {window} · {area}")

speeds = pd.to_numeric(batch.get("avg_speed_kmh", pd.Series(dtype=float)), errors="coerce").dropna()
avg_speed = float(speeds.mean()) if not speeds.empty else 0
if not events.empty and "occurred_at" in events:
    cutoff = datetime.now(timezone.utc) - timedelta(hours=1)
    fresh_events = events[events.occurred_at.isna() | (events.occurred_at >= cutoff)]
else:
    fresh_events = events
heavy_count = int((speeds < 20).sum())
avg_delay = float(pd.to_numeric(batch.get("avg_delay_min", pd.Series(dtype=float)), errors="coerce").mean() or 0)
cols = st.columns(4)
cols[0].metric("Average road speed", f"{avg_speed:.0f} km/h", "Across monitored segments")
cols[1].metric("Active incidents", len(fresh_events), "Reported in the last hour")
cols[2].metric("Heavy congestion", heavy_count, "Road segments under 20 km/h")
cols[3].metric("Typical delay", f"{avg_delay:.1f} min", "Historical average for selected area")

if using_batch_demo or using_event_demo:
    st.info("Showing demonstration data for any source that is not configured or available. Set BATCH_API_URL / BATCH_DATA_PATH and SPEED_API_URL / REDIS_URL for live data.", icon="ℹ️")
map_tab, routes_tab, patterns_tab, incidents_tab = st.tabs(["Live traffic map", "Route planner", "Historical patterns", "Incident feed"])
with map_tab:
    left, right = st.columns([1.7, 1])
    with left:
        st.subheader("Road conditions")
        st.caption("Segment speeds from the serving layer · select a row to inspect the road.")
        map_data = batch.dropna(subset=[c for c in ("latitude", "longitude") if c in batch]) if {"latitude", "longitude"}.issubset(batch.columns) else pd.DataFrame()
        if not map_data.empty:
            map_data = map_data.copy()
            map_data["status"] = map_data.avg_speed_kmh.apply(severity)
            fig = px.scatter_map(map_data, lat="latitude", lon="longitude", color="status", size="observation_count",
                                    hover_name="road_name", hover_data={"avg_speed_kmh": ":.1f", "avg_delay_min": ":.1f", "status": True},
                                    color_discrete_map={"Free flowing": "#17a673", "Moderate": "#f2a900", "Heavy": "#e44855"},
                                    zoom=12, center={"lat": CITY_CENTER[0], "lon": CITY_CENTER[1]}, height=510, size_max=20)
            fig.update_layout(mapbox_style="open-street-map", margin={"r": 0, "t": 0, "l": 0, "b": 0}, legend_title_text="Road status")
            st.plotly_chart(fig, width='stretch')
        else:
            st.warning("Road coordinates are missing from the batch response. Include latitude and longitude for map plotting.")
    with right:
        st.subheader("Segment overview")
        display = batch[[c for c in ["road_name", "avg_speed_kmh", "avg_delay_min"] if c in batch]].copy()
        if not display.empty:
            display["Status"] = display.avg_speed_kmh.apply(severity)
            display = display.rename(columns={"road_name": "Road", "avg_speed_kmh": "Speed (km/h)", "avg_delay_min": "Delay (min)"})
            st.dataframe(display.sort_values("Speed (km/h)"), hide_index=True, width='stretch', height=430,
                         column_config={"Speed (km/h)": st.column_config.NumberColumn(format="%.1f"), "Delay (min)": st.column_config.NumberColumn(format="%.1f")})
        st.caption("Status bands: free flowing ≥35 km/h · moderate 20–34 · heavy <20.")
        if show_events and not fresh_events.empty:
            st.markdown("#### Active nearby events")
            for _, event in fresh_events.head(4).iterrows():
                st.markdown(f"**{str(event.get('road_name','Road'))}** · {str(event.get('severity','medium')).title()}\n\n{str(event.get('description', event.get('event_type','Traffic event')))}")

with routes_tab:
    st.subheader("Journey recommendations")
    st.caption("Compare estimated travel time and route conditions before dispatching or planning a trip.")
    source_names = sorted(batch.road_name.astype(str).unique())
    places = ["City Centre", "Mănăștur", "Mărăști", "Zorilor", "Gheorgheni"] + source_names
    start_col, end_col, go_col = st.columns([1, 1, .45])
    origin = start_col.selectbox("Starting point", places, index=0, key="origin")
    destination = end_col.selectbox("Destination", places, index=min(1, len(places)-1), key="destination")
    go_col.markdown("<br>", unsafe_allow_html=True)
    go_col.button("Find routes", type="primary", width='stretch')
    route_payload = demo_routes
    if show_routes:
        for route in route_payload:
            st.markdown(f"### {route['name']}")
            a, b, c, d = st.columns([1, 1, 1, 2])
            a.metric("Estimated time", f"{route['duration_min']} min")
            b.metric("Distance", f"{route['distance_km']} km")
            c.metric("Traffic", route["traffic_level"])
            d.markdown("**Via**\n\n" + " → ".join(route["roads"]))
            st.divider()
    st.caption("Route estimates are demonstration recommendations. Connect a route-planning endpoint to replace them with real-time routing results.")

with patterns_tab:
    st.subheader("Historical road-state patterns")
    st.caption("Batch processing aggregates observations by hour and geographic road segment.")
    if "hour" in batch.columns and batch.hour.notna().any():
        chart = batch.groupby("hour", as_index=False).agg(speed=("avg_speed_kmh", "mean"), delay=("avg_delay_min", "mean"))
        chart = chart.sort_values("hour")
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=chart.hour, y=chart.speed, mode="lines+markers", name="Average speed", line={"color": "#3478f6", "width": 3}))
        fig.update_layout(height=350, xaxis_title="Hour of day", yaxis_title="Average speed (km/h)", template="plotly_white", margin={"l": 5, "r": 5, "t": 20, "b": 5})
        st.plotly_chart(fig, width='stretch')
        st.info("The current batch response contains one or few hourly buckets. Return a full day of hourly aggregates to reveal commute patterns.")
    else:
        st.info("Add an `hour` field (0–23) to the batch response to populate the hourly pattern chart.")
    if "avg_delay_min" in batch:
        fig = px.bar(batch.sort_values("avg_delay_min", ascending=False), x="road_name", y="avg_delay_min", color="avg_delay_min",
                     color_continuous_scale=["#18a673", "#f2a900", "#e44855"], labels={"road_name": "Road", "avg_delay_min": "Average delay (min)"})
        fig.update_layout(height=360, template="plotly_white", xaxis_tickangle=-30, coloraxis_showscale=False, margin={"l": 5, "r": 5, "t": 20, "b": 70})
        st.plotly_chart(fig, width='stretch')

with incidents_tab:
    st.subheader("Recent traffic events")
    st.caption("Events correlated with the Cluj road network, served from the speed layer.")
    if events.empty:
        st.success("No active events reported.")
    else:
        if "occurred_at" in events:
            events = events.sort_values("occurred_at", ascending=False, na_position="last")
        selected = [c for c in ["occurred_at", "road_name", "event_type", "severity", "description", "latitude", "longitude"] if c in events]
        st.dataframe(events[selected], hide_index=True, width='stretch',
                     column_config={"occurred_at": st.column_config.DatetimeColumn("Time", format="D MMM, HH:mm"),
                                    "road_name": "Road", "event_type": "Event", "severity": "Severity", "description": "Details"})
        if {"latitude", "longitude"}.issubset(events.columns):
            evmap = events.dropna(subset=["latitude", "longitude"]).copy()
            if not evmap.empty:
                fig = px.scatter_map(evmap, lat="latitude", lon="longitude", color="severity", hover_name="road_name",
                                        hover_data=[c for c in ["event_type", "description"] if c in evmap], zoom=12,
                                        center={"lat": CITY_CENTER[0], "lon": CITY_CENTER[1]}, height=360)
                fig.update_layout(mapbox_style="open-street-map", margin={"r": 0, "t": 0, "l": 0, "b": 0})
                st.plotly_chart(fig, width='stretch')

st.divider()
st.caption("Serving layer · batch aggregates + low-latency event stream · Cluj-Napoca")
