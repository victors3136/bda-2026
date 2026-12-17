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
from typing import Any

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import requests
import streamlit as st

st.set_page_config(page_title="Cluj Traffic Intelligence", page_icon="🚦", layout="wide")

CITY_CENTER = (46.7712, 23.6236)
AREA_BOUNDS = {
    "City centre": (46.765, 46.780, 23.580, 23.612),
    "Mănăștur": (46.730, 46.770, 23.530, 23.592),
    "Mărăști": (46.770, 46.792, 23.610, 23.655),
    "Zorilor": (46.740, 46.772, 23.580, 23.625),
}
DEMO_COORDINATES = [
    (46.7544, 23.5581), (46.7689, 23.5874), (46.7711, 23.6020),
    (46.7581, 23.6082), (46.7771, 23.6370), (46.7801, 23.6250),
    (46.7781, 23.5801), (46.7535, 23.5962), (46.7521, 23.5701),
    (46.7718, 23.5965),
]
DEMO_ROAD_NAMES = [
    "Calea Florești", "Memorandumului", "Bulevardul 21 Decembrie 1989",
    "Calea Turzii", "Aurel Vlaicu", "Fabricii", "Horea",
    "Observatorului", "Calea Mănăștur", "Piața Avram Iancu",
]


def demo_data() -> tuple[pd.DataFrame, pd.DataFrame]:
    """Provide deterministic fallback data for a usable first launch."""
    now = datetime.now(timezone.utc)
    batch_rows, event_rows = [], []
    for i, (latitude, longitude) in enumerate(DEMO_COORDINATES):
        rush = 1.0 if 7 <= now.astimezone().hour <= 9 or 16 <= now.astimezone().hour <= 19 else 0.65
        speed = max(8, min(55, (48 - (i * 7 % 27)) * rush))
        segment_id = f"cell_{latitude:.3f}_{longitude:.3f}"
        batch_rows.append({"segment_id": segment_id, "road_name": DEMO_ROAD_NAMES[i], "avg_speed_kmh": round(speed + 5, 1),
                           "avg_delay_min": round(max(0, (45 - speed) / 8), 2),
                           "observation_count": 110 + i * 19, "hour": now.hour,
                           "window_end": now.isoformat(),
                           "latitude": latitude, "longitude": longitude})
        if speed < 35:
            event_rows.append({"event_id": f"demo-{i}", "segment_id": segment_id, "road_name": DEMO_ROAD_NAMES[i],
                               "event_type": "congestion", "severity": "high" if speed < 22 else "medium",
                               "occurred_at": (now - timedelta(minutes=5 + i * 4)).isoformat(),
                               "latitude": latitude, "longitude": longitude,
                               "description": f"Traffic moving at {speed:.0f} km/h"})
    return pd.DataFrame(batch_rows), pd.DataFrame(event_rows)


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
    # The batch layer's Delta Lake serving API is the primary batch source.
    url = os.getenv("BATCH_API_URL", "http://localhost:8000/api/traffic/aggregates").strip()
    if url:
        try:
            response = requests.get(url, timeout=8)
            response.raise_for_status()
            data = pd.DataFrame(_records(response.json()))
            if not data.empty:
                return data
        except (requests.RequestException, ValueError):
            pass
    path = os.getenv("BATCH_DATA_PATH", "").strip()
    if path and os.path.isfile(path):
        try:
            data = pd.read_parquet(path) if path.lower().endswith(".parquet") else pd.read_csv(path)
            if not data.empty:
                return data
        except (OSError, ValueError, ImportError):
            pass
    return pd.DataFrame()


def redis_client():
    """Create a client using the same REDIS_HOST/REDIS_PORT defaults as speed-layer."""
    import redis

    url = os.getenv("REDIS_URL", "").strip()
    if url:
        return redis.Redis.from_url(url, decode_responses=True, socket_timeout=3)
    return redis.Redis(
        host=os.getenv("REDIS_HOST", "localhost"),
        port=int(os.getenv("REDIS_PORT", "6379")),
        db=int(os.getenv("REDIS_DB", "0")),
        decode_responses=True,
        socket_timeout=3,
    )


@st.cache_data(ttl=10, show_spinner=False)
def load_redis_segments() -> pd.DataFrame:
    """Load the speed-layer's latest per-segment aggregates from Redis."""
    try:
        client = redis_client()
        segment_ids = client.zrevrange("traffic:segments:updated", 0, 999)
        rows = []
        for segment_id in segment_ids:
            record = client.hgetall(f"traffic:segment:{segment_id}")
            if record:
                rows.append(record)
        return pd.DataFrame(rows)
    except Exception:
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
    try:
        client = redis_client()
        key = os.getenv("REDIS_EVENTS_KEY", "traffic:events:recent")
        values = client.lrange(key, 0, 999)
        return pd.DataFrame([json.loads(item) for item in values])
    except Exception:
        pass
    return pd.DataFrame()


def normalise_batch(data: pd.DataFrame) -> pd.DataFrame:
    if data.empty:
        return data
    aliases = {"avg_speed": "avg_speed_kmh", "average_speed_kmh": "avg_speed_kmh", "speed_kmh": "avg_speed_kmh",
               "average_delay_min": "avg_delay_min", "delay_min": "avg_delay_min",
               "vehicle_count": "observation_count",
               "lat": "latitude", "lon": "longitude", "lng": "longitude", "count": "observation_count"}
    data = data.rename(columns={k: v for k, v in aliases.items() if k in data and v not in data})
    for col in ("avg_speed_kmh", "avg_delay_min", "avg_congestion_ratio", "closed_road_events",
                "latitude", "longitude", "observation_count", "hour"):
        if col in data:
            data[col] = pd.to_numeric(data[col], errors="coerce")
    if "segment_id" not in data:
        data["segment_id"] = [f"segment_{i + 1}" for i in range(len(data))]
    else:
        data["segment_id"] = data["segment_id"].fillna(pd.Series(
            [f"segment_{i + 1}" for i in range(len(data))], index=data.index
        ))
    if "road_name" not in data:
        data["road_name"] = "Unknown road"
    if {"latitude", "longitude"}.issubset(data.columns):
        missing_coordinates = data.latitude.isna() | data.longitude.isna()
        for index in data.index[missing_coordinates]:
            segment_id = str(data.at[index, "segment_id"])
            if segment_id.startswith("cell_"):
                try:
                    _, latitude, longitude = segment_id.split("_", 2)
                    data.at[index, "latitude"] = float(latitude)
                    data.at[index, "longitude"] = float(longitude)
                except ValueError:
                    pass
    if "avg_speed_kmh" not in data:
        data["avg_speed_kmh"] = 0
    
    if "avg_delay_min" not in data:
        # Keep external batch sources usable if they only publish speed.
        speed = data["avg_speed_kmh"].where(data["avg_speed_kmh"] > 0)
        data["avg_delay_min"] = (60 / speed - 60 / 50).clip(lower=0).round(2)
    if "observation_count" not in data:
        data["observation_count"] = 0
    return data.dropna(subset=["avg_speed_kmh"])


def normalise_events(data: pd.DataFrame) -> pd.DataFrame:
    if data.empty:
        return data
    aliases = {"type": "event_type", "timestamp": "occurred_at",
               "time": "occurred_at", "lat": "latitude", "lon": "longitude", "lng": "longitude"}
    data = data.rename(columns={k: v for k, v in aliases.items() if k in data and v not in data})
    if "occurred_at" in data:
        data["occurred_at"] = pd.to_datetime(data["occurred_at"], errors="coerce", utc=True)
    if "segment_id" not in data:
        data["segment_id"] = pd.Series([None] * len(data), index=data.index, dtype="object")
    if "event_id" not in data:
        data["event_id"] = [f"event_{i + 1}" for i in range(len(data))]
    data["display_location"] = data.apply(event_location_label, axis=1)
    if "road_name" not in data:
        data["road_name"] = data["display_location"]
    else:
        road_names = data["road_name"].astype("string").str.strip()
        unknown = road_names.isna() | road_names.eq("") | road_names.str.casefold().isin(
            ["unknown", "unknown road", "unknown road segment"]
        )
        data.loc[unknown, "road_name"] = data.loc[unknown, "display_location"]
    if "event_type" not in data:
        data["event_type"] = "traffic event"
    if "severity" not in data:
        data["severity"] = "medium"
    return data


def event_location_label(event: pd.Series) -> str:
    segment_id = event.get("segment_id")
    if pd.notna(segment_id) and str(segment_id).strip():
        return str(segment_id)
    latitude, longitude = event.get("latitude"), event.get("longitude")
    if pd.notna(latitude) and pd.notna(longitude):
        return f"Location {float(latitude):.4f}, {float(longitude):.4f}"
    return str(event.get("event_id", "Traffic event"))


def filter_area(data: pd.DataFrame, area: str) -> pd.DataFrame:
    if area == "All Cluj-Napoca":
        return data
    if not {"latitude", "longitude"}.issubset(data.columns):
        return data.iloc[0:0]
    min_lat, max_lat, min_lon, max_lon = AREA_BOUNDS[area]
    latitude = pd.to_numeric(data.latitude, errors="coerce")
    longitude = pd.to_numeric(data.longitude, errors="coerce")
    return data[
        latitude.between(min_lat, max_lat)
        & longitude.between(min_lon, max_lon)
    ]


def filter_analysis_window(
    data: pd.DataFrame,
    selected_window: str,
    timestamp_columns: tuple[str, ...],
) -> tuple[pd.DataFrame, bool]:
    """Filter records by the selected period when a usable timestamp exists."""
    if data.empty:
        return data, True

    now_utc = datetime.now(timezone.utc)
    if selected_window == "Last hour":
        cutoff = now_utc - timedelta(hours=1)
    elif selected_window == "Today":
        now_local = datetime.now().astimezone()
        cutoff = now_local.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(timezone.utc)
    else:
        cutoff = now_utc - timedelta(days=7)

    timestamp_column = next((name for name in timestamp_columns if name in data.columns), None)
    if timestamp_column is None:
        return data, False

    timestamps = pd.to_datetime(data[timestamp_column], errors="coerce", utc=True)
    if not timestamps.notna().any():
        return data, False
    return data.loc[timestamps >= cutoff].copy(), True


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
st.sidebar.divider()
st.sidebar.caption("Batch aggregates refresh every 45 seconds. Live events refresh every 10 seconds.")
if st.sidebar.button("↻ Refresh data", width='stretch'):
    st.cache_data.clear()
    st.rerun()

batch_live, events_live = normalise_batch(load_batch()), normalise_events(load_events())
live_segments = normalise_batch(load_redis_segments())
demo_batch, demo_events = demo_data()
using_batch_demo, using_event_demo = batch_live.empty, events_live.empty
batch = demo_batch if using_batch_demo else batch_live.copy()
events = normalise_events(demo_events if using_event_demo else events_live.copy())
batch, batch_window_applied = filter_analysis_window(
    batch, window, ("window_end", "updated_at", "timestamp", "observed_at", "event_time", "datetime", "date")
)
events, _ = filter_analysis_window(
    events, window, ("occurred_at", "timestamp", "time", "event_time")
)
live_segments, _ = filter_analysis_window(live_segments, window, ("window_end",))
if area != "All Cluj-Napoca":
    batch = filter_area(batch, area)
    events = filter_area(events, area)
    live_segments = filter_area(live_segments, area)
# Live map and headline metrics come from the speed layer; batch is the fallback.
segments = live_segments if not live_segments.empty else batch

st.markdown('<div class="eyebrow">URBAN MOBILITY · CLUJ-NAPOCA</div>', unsafe_allow_html=True)
st.title("Traffic intelligence")
st.markdown('<p class="subtle">A live view of road conditions, historical patterns and recommended journeys.</p>', unsafe_allow_html=True)
now_local = datetime.now().astimezone()
st.caption(f"Updated {now_local.strftime('%H:%M:%S %Z')} · {window} · {area}")

speeds = pd.to_numeric(segments.get("avg_speed_kmh", pd.Series(dtype=float)), errors="coerce").dropna()
avg_speed = float(speeds.mean()) if not speeds.empty else 0
fresh_events = events
heavy_count = int((speeds < 20).sum())
delays = pd.to_numeric(batch.get("avg_delay_min", pd.Series(dtype=float)), errors="coerce")
avg_delay = float(delays.mean()) if delays.notna().any() else 0
cols = st.columns(4)
cols[0].metric("Average road speed", f"{avg_speed:.0f} km/h", "Across monitored segments")
cols[1].metric("Events in window", len(fresh_events), f"Within selected period: {window.lower()}")
cols[2].metric("Heavy congestion", heavy_count, "Road segments under 20 km/h")
cols[3].metric("Average delay", f"{avg_delay:.2f} min", "From batch-layer observations")

if using_batch_demo or using_event_demo:
    st.info("Showing demonstration data for any source that is not configured or available. Batch data comes from BATCH_API_URL (default http://localhost:8000/api/traffic/aggregates) or BATCH_DATA_PATH; live events come from SPEED_API_URL or Redis.", icon="ℹ️")
if not batch_window_applied and not batch.empty:
    st.info("The selected analysis window filters live events. Batch records have no timestamp field, so they cannot be time-filtered.")

map_tab, patterns_tab, incidents_tab = st.tabs(["Live traffic map", "Historical patterns", "Incident feed"])
with map_tab:
    left, right = st.columns([1.7, 1])
    with left:
        st.subheader("Road conditions")
        st.caption("Segment speeds from the serving layer · select a row to inspect the road.")
        map_data = segments.dropna(subset=[c for c in ("latitude", "longitude") if c in segments]) if {"latitude", "longitude"}.issubset(segments.columns) else pd.DataFrame()
        if not map_data.empty:
            map_data = map_data.copy()
            map_data["status"] = map_data.avg_speed_kmh.apply(severity)
            fig = px.scatter_map(map_data, lat="latitude", lon="longitude", color="status", size="observation_count",
                                    hover_name="road_name", hover_data={"avg_speed_kmh": ":.1f", "avg_delay_min": ":.2f", "status": True},
                                    color_discrete_map={"Free flowing": "#17a673", "Moderate": "#f2a900", "Heavy": "#e44855"},
                                    zoom=12, center={"lat": CITY_CENTER[0], "lon": CITY_CENTER[1]}, height=510, size_max=20)
            fig.update_layout(mapbox_style="open-street-map", margin={"r": 0, "t": 0, "l": 0, "b": 0}, legend_title_text="Road status")
            st.plotly_chart(fig, width='stretch')
        else:
            st.warning("Road coordinates are missing from the batch response. Include latitude and longitude for map plotting.")
    with right:
        st.subheader("Road overview")
        display = batch[[c for c in ["road_name", "avg_speed_kmh", "avg_delay_min", "observation_count"] if c in batch]].copy()
        if not display.empty:
            display["Status"] = display.avg_speed_kmh.apply(severity)
            display = display.rename(columns={"road_name": "Road", "avg_speed_kmh": "Speed (km/h)", "avg_delay_min": "Average delay (min)", "observation_count": "Observations"})
            st.dataframe(display.sort_values("Speed (km/h)"), hide_index=True, width='stretch', height=430,
                         column_config={"Speed (km/h)": st.column_config.NumberColumn(format="%.1f"), "Average delay (min)": st.column_config.NumberColumn(format="%.2f")})
        st.caption("Status bands: free flowing ≥35 km/h · moderate 20–34 · heavy <20. Delay and observation counts come from the batch-layer aggregate.")
        if show_events and not fresh_events.empty:
            st.markdown("#### Events in selected window")
            for _, event in fresh_events.head(4).iterrows():
                st.markdown(f"**{event.road_name}** · {str(event.get('severity','medium')).title()}\n\n{str(event.get('description', event.get('event_type','Traffic event')))}")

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
        selected = [c for c in ["occurred_at", "road_name", "display_location", "event_type", "severity", "description", "latitude", "longitude"] if c in events]
        st.dataframe(events[selected], hide_index=True, width='stretch',
                     column_config={"occurred_at": st.column_config.DatetimeColumn("Time", format="D MMM, HH:mm"),
                                    "road_name": "Road", "display_location": "Segment / location", "event_type": "Event", "severity": "Severity", "description": "Details"})
        if {"latitude", "longitude"}.issubset(events.columns):
            evmap = events.dropna(subset=["latitude", "longitude"]).copy()
            if not evmap.empty:
                fig = px.scatter_map(evmap, lat="latitude", lon="longitude", color="severity", hover_name="display_location",
                                        hover_data=[c for c in ["event_type", "description"] if c in evmap], zoom=12,
                                        center={"lat": CITY_CENTER[0], "lon": CITY_CENTER[1]}, height=360, size_max=20)
                fig.update_traces(marker={"size": 22})
                fig.update_layout(mapbox_style="open-street-map", margin={"r": 0, "t": 0, "l": 0, "b": 0})
                st.plotly_chart(fig, width='stretch')

st.divider()
st.caption("Serving layer · batch aggregates + low-latency event stream · Cluj-Napoca")
