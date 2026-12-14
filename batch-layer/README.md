# Cluj-Napoca Traffic Data Lake & Batch Processing

Ingestion, **Delta Lake** storage, **Apache Spark** batch processing, and REST API serving component for the Cluj-Napoca traffic monitoring system.

## Architecture & Data Flow

The system is split into 3 microservices sharing a common storage volume (`./delta_data`):

1. **Data Ingestion (`dataIngestion.py` — Port `8001`):**
   * Receives traffic events via `POST` from the data generator service.
   * Validates the JSON payload using Pydantic and appends raw events into the `raw_traffic_events` Delta table, partitioned by date (`event_date`).
2. **Batch Processing (`dataProces.py` — Apache Spark):**
   * Runs periodically (every 60 seconds) and reads raw events from `raw_traffic_events`.
   * Cleans, deduplicates, and aggregates metrics per road segment and hour into the `hourly_road_averages` Delta table and exports a backup `aggregates_fallback.parquet` file.
3. **Serving API (`servingApi.py` — Port `8000`):**
   * Exposes aggregated traffic data via `GET /api/traffic/aggregates` for the Streamlit dashboard frontend.

---

## Batch Aggregation Logic, Filtering & Formulas

The Spark batch job (`dataProces.py`) processes raw events through the following pipeline:

### 1. Deduplication & Filtering
* **Deduplication:** Drops duplicate records based on the unique `event_id` (`dropDuplicates(["event_id"])`) so retries from the producer do not skew averages.
* **Null/Zero Protection:** Only road segments with at least one recorded event are included in the output (unobserved segments are not artificially padded with zero speeds).
* **API Query Filtering (`servingApi.py`):** Consumers can filter the aggregated output dynamically using:
  * `hour` (integer `0–23`): Filters records matching the exact UTC hour extracted from `timestamp`.
  * `road_name` (string): Case-insensitive substring match on the street name.

### 2. Event-Level Calculations
Before grouping, Spark computes travel times and delay for each individual observation:

* **Free-Flow Travel Time (minutes):**
  $$T_{\text{free}} = \begin{cases} \dfrac{\text{length\_m} / 1000}{\text{free\_flow\_kmh}} \times 60 & \text{if } \text{free\_flow\_kmh} > 0 \\ 0 & \text{otherwise} \end{cases}$$

* **Actual Travel Time (minutes):**
  $$T_{\text{actual}} = \begin{cases} \dfrac{\text{length\_m} / 1000}{\text{speed\_kmh}} \times 60 & \text{if } \text{speed\_kmh} > 0 \\ T_{\text{free}} + 15.0 & \text{if } \text{speed\_kmh} = 0 \text{ (closed/blocked road penalty)} \end{cases}$$

* **Event Delay (minutes):**
  $$\text{delay\_min} = \max\left(0.0,\; T_{\text{actual}} - T_{\text{free}}\right)$$

### 3. Group-By Aggregations (`segment_id`, `hour`)
Events are grouped by `(segment_id, road_name, highway, latitude, longitude, hour)` and reduced using the following formulas (for $N$ unique events in the group):

* **Average Speed (`avg_speed_kmh`):**
  $$\text{avg\_speed\_kmh} = \frac{1}{N} \sum_{i=1}^{N} \text{speed\_kmh}_i$$

* **Average Delay (`avg_delay_min`):**
  $$\text{avg\_delay\_min} = \frac{1}{N} \sum_{i=1}^{N} \text{delay\_min}_i$$

* **Average Congestion Ratio (`avg_congestion_ratio`):**
  $$\text{avg\_congestion\_ratio} = \frac{1}{N} \sum_{i=1}^{N} \text{congestion\_ratio}_i \quad \left(\text{where } \text{congestion\_ratio}_i = \frac{\text{speed\_kmh}_i}{\text{free\_flow\_kmh}_i}\right)$$

* **Observation Count (`observation_count`):**
  $$\text{observation\_count} = N = \text{count}(\text{event\_id})$$

* **Closed Road Events (`closed_road_events`):**
  $$\text{closed\_road\_events} = \sum_{i=1}^{N} \mathbb{I}(\text{speed\_kmh}_i = 0)$$

---




## Running with Docker 

### 1. Start the services
Ensure ports `8000` and `8001` are free, then run:

```bash
docker compose up --build -d
```

### 2. Check container status and logs
```bash
# Check the status of all 3 containers
docker compose ps

# Follow Apache Spark batch processing logs in real time
docker logs -f traffic-data-process
```

### 3. Stop the services
```bash
docker compose down
```

---

## Running Locally (Without Docker)


### Startup Steps
```bash
# 1. Create and activate a virtual environment
python -m venv venv
source venv/bin/activate        # Linux / macOS
# .\venv\Scripts\Activate.ps1   # Windows PowerShell

# 2. Install dependencies
pip install -r requirements.txt

# 3. Start each service in a separate terminal:
python dataIngestion.py
python dataProces.py
python servingApi.py
```

---

## API Contracts & Data Schemas

### 1. Event Ingestion (`POST /api/traffic/ingest` or `POST /write`)
Accepts a single JSON object or a list of JSON objects on port `8001`:

```json
{
  "event_id": "car_42-29451230",
  "stream_id": "car_42",
  "segment_id": "5040332043_3281734363_0",
  "timestamp": 1767073800000,
  "latitude": 46.7554476,
  "longitude": 23.5604593,
  "speed_kmh": 13,
  "road_name": "Strada Izlazului",
  "highway": "secondary",
  "length_m": 21.7,
  "free_flow_kmh": 38,
  "congestion_ratio": 0.34
}
```

### 2. Query Aggregates (`GET /api/traffic/aggregates`)
Available on port `8000`. Supports optional query parameters `?hour=8` (`0-23` range) and `?road_name=Turzii`.

**Example Response:**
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

## End-to-End Testing

To simulate Cluj-Napoca traffic across multiple time slots and scenarios (rush hour, free-flowing traffic, road closures), run the included simulator:

```bash
pip install requests
python simulator.py
```

After the first Spark processing cycle completes, inspect the aggregated output in your browser at `http://localhost:8000/api/traffic/aggregates` or via the interactive Swagger UI at `http://localhost:8000/docs`.
