# Batch layer

Stores traffic events in Delta Lake, aggregates them per road segment and hour with
Spark, and serves the result over a REST API for the dashboard.

```mermaid
flowchart LR
    P[events<br/>HTTP POST :8001] --> I[dataIngestion.py]
    I --> RAW[(Delta Lake<br/>raw_traffic_events)]
    RAW --> S[dataProces.py<br/>Spark, every 60 s]
    S --> AGG[(Delta Lake<br/>hourly_road_averages)]
    AGG --> A[servingApi.py<br/>REST :8000]
    A --> F[frontend]
```

## How it works

- **Ingestion** (`:8001`): validates incoming events and appends them to the
  `raw_traffic_events` Delta table, partitioned by date. Empty road names become
  `Unknown Road`.
- **Processing** (every 60 s): removes duplicate `event_id`s, then groups by segment and
  UTC hour. Results go to the `hourly_road_averages` Delta table and to
  `aggregates_fallback.parquet`.
- **Serving** (`:8000`): returns the aggregates, optionally filtered by hour or road name.
- All three services share the `./delta_data` folder.

Per event, before grouping:

| Value | Formula |
|---|---|
| Free-flow time (min) | `length_m / 1000 / free_flow_kmh * 60` (0 if `free_flow_kmh` is 0) |
| Actual time (min) | `length_m / 1000 / speed_kmh * 60`; closed road (`speed_kmh = 0`): free-flow time + 15 |
| Delay (min) | `max(0, actual - free_flow)` |

Per segment and hour:

| Output | Formula |
|---|---|
| `avg_speed_kmh` | average of `speed_kmh` |
| `avg_delay_min` | average of delay |
| `avg_congestion_ratio` | average of `congestion_ratio` |
| `observation_count` | number of events |
| `closed_road_events` | number of events with `speed_kmh = 0` |

## Files

| File | Purpose |
|---|---|
| `dataIngestion.py` | Ingestion API → raw Delta table |
| `dataProces.py` | Spark job → hourly aggregates |
| `servingApi.py` | Serving API for the dashboard |
| `simulator.py` | Sends test events to the ingestion API |
| `docker-compose.yaml`, `Dockerfile` | Runs the three services |
| `run_all.sh` | Starts everything locally in separate terminal tabs (Linux, paths hard-coded) |
| `requirements.txt` | Python packages |

## Run

With Docker (ports 8000 and 8001 must be free):

```sh
docker compose up --build -d          # start the three services
docker compose ps                     # check status
docker logs -f traffic-data-process   # follow Spark
docker compose down                   # stop
```

Without Docker (needs Java for Spark):

```sh
python -m venv venv
source venv/bin/activate          # Windows: .\venv\Scripts\Activate.ps1
pip install -r requirements.txt
python dataIngestion.py           # each in its own terminal
python dataProces.py
python servingApi.py
```

Test it end to end:

```sh
pip install requests
python simulator.py
```

After the first Spark cycle, open `http://localhost:8000/api/traffic/aggregates`, or
the interactive docs at `http://localhost:8000/docs`.

## Configuration

| Setting | Value |
|---|---|
| Ingestion API | `http://localhost:8001` |
| Serving API | `http://localhost:8000` |
| Storage | `./delta_data` |
| Processing interval | 60 seconds |

## Data format

Input: `POST /api/traffic/ingest` (or `POST /write`) with one event or a list of events,
in the format from [dynamic-generation](../dynamic-generation/README.md#data-format).

Output: `GET /api/traffic/aggregates`, optional `?hour=8` (0–23) and
`?road_name=Turzii` (case-insensitive match):

```json
{
  "data": [
    {
      "segment_id": "5040332043_3281734363_0",
      "road_name": "Strada Izlazului",
      "highway": "secondary",
      "latitude": 46.7554476,
      "longitude": 23.5604593,
      "hour": 6,
      "avg_speed_kmh": 13.0,
      "avg_delay_min": 0.066,
      "avg_congestion_ratio": 0.34,
      "observation_count": 1,
      "closed_road_events": 0
    }
  ]
}
```

## Notes

- Nothing forwards Kafka events to the ingestion API yet; data currently comes only
  from `simulator.py`.
- Each cycle recomputes all aggregates from the full raw table.
