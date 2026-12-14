# Speed layer

Reads traffic events from Kafka with Spark Structured Streaming, computes the average
speed per road segment over sliding windows, and keeps the latest result in Redis for
the dashboard.

```mermaid
flowchart LR
    K[(Kafka<br/>cluj-traffic-events)] --> S[Spark Structured Streaming<br/>Docker]
    S --> R[(Redis<br/>Docker)]
    R --> F[frontend]
```

## How it works

- Events are grouped into 5-minute windows that slide every minute, using the event's
  `timestamp`.
- Events more than 10 minutes late (the watermark) are dropped.
- Within a window, each car is counted once per segment (deduplicated on `segment_id` +
  `stream_id`).
- For each window and segment, Spark computes `average_speed_kmh` and `vehicle_count`
  and writes them to Redis every minute. An older window never overwrites a newer one.
- A fresh start reads only new Kafka events, not the topic history.

## Files

| File | Purpose |
|---|---|
| `spark_processor.py` | Spark job: Kafka → windowed averages → Redis |
| `docker-compose.yml` | Runs Redis and the Spark job |
| `kafka_config.py` | Reads Kafka settings from the environment |
| `models.py` | Event model |
| `check_kafka.py` | Prints a few Kafka messages to test the connection |
| `redis_writer.py` | Optional: stores raw recent events in Redis for the dashboard's incident feed |
| `requirements.txt` | Python packages for running scripts locally |

## Run

Requires Docker. In `speed-layer/`, create a `.env` file:

```dotenv
KAFKA_BROKERS=<ip>:9092
KAFKA_TOPIC=cluj-traffic-events
```

Then:

```sh
docker compose up -d                        # start Redis and Spark
docker compose logs -f spark                # follow Spark; look for "Batch N: processed"
docker compose exec redis redis-cli ping    # should print PONG
docker compose down                         # stop, keep Redis data
docker compose down -v                      # stop and delete Redis data
```

To test Kafka or fill the incident feed from your machine:

```sh
pip install kafka-python python-dotenv redis
python check_kafka.py       # prints 5 events
python redis_writer.py      # writes recent events to Redis on localhost:6379
```

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BROKERS` | required | Broker address(es), comma-separated |
| `KAFKA_TOPIC` | required | `cluj-traffic-events` |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD` | empty | Only for a SASL-protected broker; leave empty for ours |
| `REDIS_HOST`, `REDIS_PORT` | `redis`, `6379` | Set by `docker-compose.yml` |
| `SPARK_CHECKPOINT_LOCATION` | `/tmp/spark-checkpoints` | Where Spark stores its progress |

## Data format

Input: the event format in
[dynamic-generation](../dynamic-generation/README.md#data-format). Spark uses
`stream_id`, `timestamp`, `latitude`, `longitude`, `speed_kmh` and `segment_id`.

Output in Redis (both keys expire after 30 minutes without updates):

| Key | Type | Content |
|---|---|---|
| `traffic:segment:{segment_id}` | hash | `segment_id`, `average_speed_kmh`, `vehicle_count`, `window_start`, `window_end`, `window_end_ms`, `updated_at` |
| `traffic:segments:updated` | sorted set | Segment IDs, scored by `window_end_ms` |

`redis_writer.py` also writes `traffic:events:recent` (list of the newest 1,000 events as
JSON), `car:{stream_id}` hashes and the `traffic:geo` index, kept for 3 hours.

```sh
docker compose exec redis redis-cli ZREVRANGE traffic:segments:updated 0 9
docker compose exec redis redis-cli HGETALL traffic:segment:<segment_id>
```

## Notes

| Problem | Fix |
|---|---|
| `No resolvable bootstrap urls` | `KAFKA_BROKERS` is empty: put `.env` next to `docker-compose.yml` |
| Spark cannot reach Redis at `localhost` | Inside Docker, Redis is `redis`, not `localhost` |
| No Redis keys | Wait 1–2 minutes, then check `docker compose logs spark` |
| Checkpoint `Permission denied` | Point `SPARK_CHECKPOINT_LOCATION` to a writable path |

- Checkpoints live in `/tmp` inside the container, so a recreated container starts again
  from the newest events.
- `redis_writer.py` and Spark write different keys and can run at the same time.
