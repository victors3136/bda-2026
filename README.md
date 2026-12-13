# bda-2026

Semester project for the Big Data Applications course: real-time and historical traffic
monitoring for Cluj-Napoca. The overview is in [Diagram.jpeg](Diagram.jpeg).

```mermaid
flowchart LR
    G[dynamic-generation<br/>Go Lambda, every minute] --> K[(Kafka<br/>cluj-traffic-events)]
    K --> S[speed-layer<br/>Spark -> Redis]
    K --> B[batch layer<br/>Delta Lake]
    S --> F[frontend<br/>Streamlit]
    B --> F
```

| Folder | What it does |
|---|---|
| [dynamic-generation](dynamic-generation/README.md) | Simulates cars on the real road network and publishes events to Kafka (AWS: EC2 + Lambda) |
| [speed-layer](speed-layer/README-speed-layer.md) | Reads Kafka, computes 5-minute speed averages per road segment, stores them in Redis |
| [frontend](frontend/README.md) | Streamlit dashboard reading Redis and batch results |
| [Static_Dataset_BDA.ipynb](Static_Dataset_BDA.ipynb) | Builds the static road network dataset ([schema](Static_Dataset_Info.md)) |

## Connecting to Kafka

Kafka is a single broker on AWS, without authentication. Get its address with
`terraform -chdir=dynamic-generation/terraform output kafka_brokers`, or ask the
dynamic-generation owner. Then set:

```dotenv
KAFKA_BROKERS=<ip>:9092
KAFKA_TOPIC=cluj-traffic-events
```

Use your own consumer group name for each consumer. The event format is described in
[dynamic-generation/README.md](dynamic-generation/README.md#event-format).
