# Frontend

Streamlit dashboard for city planners. It combines the speed layer's live data with the
batch layer's hourly aggregates: a road-condition map, route suggestions, historical
patterns and an incident feed.

```mermaid
flowchart LR
    R[(Redis<br/>speed layer)] --> D[Streamlit<br/>app.py]
    B[Batch serving API<br/>:8000] --> D
```

## How it works

- **Live traffic map:** speed and estimated delay per segment, coloured free flowing
  (≥ 35 km/h), moderate (20–34 km/h) or heavy (< 20 km/h).
- **Route planner:** sample journeys only (see Notes).
- **Historical patterns:** hourly speed and delay per segment from the batch layer.
- **Incident feed:** recent traffic events, with an optional map.
- Without configured sources, the dashboard shows demonstration data.
- Batch data is cached for 45 s and live data for 10 s. **Refresh data** in the sidebar
  clears both.

## Files

| File | Purpose |
|---|---|
| `app.py` | The dashboard |
| `requirements.txt` | Python packages |

## Run

```sh
python -m venv .venv
source .venv/bin/activate         # Windows: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
streamlit run app.py              # opens http://localhost:8501
```

## Configuration

Set as environment variables before starting Streamlit:

| Variable | Default | Meaning |
|---|---|---|
| `BATCH_API_URL` | none | Batch serving API, e.g. `http://localhost:8000/api/traffic/aggregates` |
| `BATCH_DATA_PATH` | none | CSV or Parquet file with aggregates, used if no batch API is set |
| `SPEED_API_URL` | none | Optional HTTP API for recent events |
| `REDIS_URL` | none | Redis URL; overrides host/port |
| `REDIS_HOST`, `REDIS_PORT`, `REDIS_DB` | `localhost`, `6379`, `0` | Redis of the speed layer |
| `REDIS_EVENTS_KEY` | `traffic:events:recent` | Redis list with recent events |

Example:

```sh
export BATCH_API_URL=http://localhost:8000/api/traffic/aggregates   # PowerShell: $env:BATCH_API_URL = "..."
streamlit run app.py
```

## Data format

From Redis (written by the [speed layer](../speed-layer/README.md#data-format)):

| Key | Used for |
|---|---|
| `traffic:segments:updated` + `traffic:segment:{segment_id}` | Live map: `average_speed_kmh`, `vehicle_count` |
| `traffic:events:recent` | Incident feed: `event_id`, `event_type`, `severity`, `occurred_at`, `latitude`, `longitude`, `description` |

From the [batch layer](../batch-layer/README.md#data-format): `segment_id`,
`avg_speed_kmh`, `observation_count`, `latitude`, `longitude` and `hour` (0–23). Common
aliases (`speed_kmh`, `lat`, `lon`, `lng`, `timestamp`, …) are also accepted.

Delay is estimated per kilometre from the average speed, with 50 km/h as free flow:
`max(0, 60 / speed_kmh - 60 / 50)` minutes.

## Notes

- The route planner uses sample journeys. Connect a routing service in `app.py` to
  replace them.
- The **Analysis window** filters events by `occurred_at` and batch rows by their first
  timestamp field. Data only goes back as far as each source keeps it (3 hours for
  recent events).
- The dashboard only reads data; it never connects to Kafka.
