# Cluj-Napoca traffic monitoring

Semester project for the Big Data Applications course: real-time and historical traffic
monitoring for Cluj-Napoca, built as a lambda architecture. The original design is in
[Diagram.jpeg](Diagram.jpeg).

```mermaid
flowchart LR
    G[dynamic-generation<br/>simulated cars] --> K[(Kafka<br/>cluj-traffic-events)]
    K --> S[speed-layer<br/>Spark -> Redis]
    K -.->|not connected yet| B[batch-layer<br/>Delta Lake + Spark]
    S --> F[frontend<br/>Streamlit]
    B --> F
```

## Components

| Folder | What it does |
|---|---|
| [dynamic-generation](dynamic-generation/README.md) | Simulates cars on the real road network and publishes events to Kafka (AWS) |
| [speed-layer](speed-layer/README.md) | Computes 5-minute speed averages per road segment from Kafka and stores them in Redis |
| [batch-layer](batch-layer/README.md) | Stores events in Delta Lake and serves hourly averages per road segment over REST |
| [frontend](frontend/README.md) | Streamlit dashboard reading the speed and batch layers |
| [Static_Dataset_BDA.ipynb](Static_Dataset_BDA.ipynb) | Builds the road network dataset ([schema](Static_Dataset_Info.md)) |

## Run

1. Make sure the generator is running (see [dynamic-generation](dynamic-generation/README.md)).
2. Start the speed layer and the batch layer with `docker compose up -d` in their folders.
3. Start the dashboard with `streamlit run app.py` in `frontend/`.

## Configuration

Kafka is a single broker on AWS, without authentication. Get its address with
`terraform -chdir=dynamic-generation/terraform output kafka_brokers`, or ask the
dynamic-generation owner. Every Kafka consumer needs:

```dotenv
KAFKA_BROKERS=<ip>:9092
KAFKA_TOPIC=cluj-traffic-events
```

| Service | Address |
|---|---|
| Kafka | `<ip>:9092` |
| Redis (speed layer) | `localhost:6379` |
| Batch serving API | `http://localhost:8000` |
| Batch ingestion API | `http://localhost:8001` |
| Dashboard | `http://localhost:8501` |

## Data format

All layers share one event format, described in
[dynamic-generation/README.md](dynamic-generation/README.md#data-format).

## Notes

- The batch layer accepts events over HTTP (`POST /api/traffic/ingest`). Nothing forwards
  Kafka events to it yet, so it only has data from its own `simulator.py`.
- Each Kafka consumer should use its own consumer group.
# Cluj-Napoca traffic monitoring

Semester project for the Big Data Applications course: real-time and historical traffic
monitoring for Cluj-Napoca. The full architecture is in [Diagram.jpeg](Diagram.jpeg).

```mermaid
flowchart LR
    G[dynamic-generation<br/>simulated cars] --> K[(Kafka<br/>cluj-traffic-events)]
    K --> S[speed-layer<br/>Spark -> Redis]
    K -. not connected yet .-> B[batch-layer<br/>Delta Lake + Spark]
    S --> F[frontend<br/>Streamlit]
    B --> F
```

## Components

| Folder | What it does |
|---|---|
| [dynamic-generation](dynamic-generation/README.md) | Simulates cars on the real road network and publishes events to Kafka (AWS) |
| [speed-layer](speed-layer/README.md) | 5-minute speed averages per road segment, stored in Redis |
| [batch-layer](batch-layer/README.md) | Stores all events in Delta Lake, hourly averages per segment over REST |
| [frontend](frontend/README.md) | Streamlit dashboard on top of Redis and the batch API |
| [Static_Dataset_BDA.ipynb](Static_Dataset_BDA.ipynb) | Builds the road network dataset ([schema](Static_Dataset_Info.md)) |

## Connecting to Kafka

Kafka is a single broker on AWS, without authentication. Get its address from the
dynamic-generation owner, or with
`terraform -chdir=dynamic-generation/terraform output kafka_brokers`. Then set:

```dotenv
KAFKA_BROKERS=<ip>:9092
KAFKA_TOPIC=cluj-traffic-events
```

Give each consumer its own consumer group. The event format is in
[dynamic-generation/README.md](dynamic-generation/README.md#data-format).

## Ports

| Port | Service |
|---|---|
| 9092 | Kafka (AWS) |
| 6379 | Redis (speed-layer) |
| 8001 | Batch ingestion API |
| 8000 | Batch serving API |
| 8501 | Streamlit dashboard |
