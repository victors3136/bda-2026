# Speed Layer --- Real-Time Traffic Processing

This folder contains the project's **Speed Layer**: it consumes live
traffic events from Kafka, processes them with Spark Structured
Streaming, and stores recent traffic aggregates in Redis for fast lookup
by the API or visualization layer.

> **Current development setup:** Docker Compose runs Redis and the Spark
> processor. Kafka is an external/shared service. You need the Kafka
> broker address and, if enabled, its SASL credentials from the team
> responsible for Kafka.

------------------------------------------------------------------------

## 1. Architecture

``` text
Traffic event producer
        |
        v
Kafka topic: cluj-traffic-events
        |
        v
Spark Structured Streaming (Docker)
        |
        |  event-time windows, deduplication, aggregation
        v
Redis (Docker for local development)
        |
        v
API / frontend / other consumers
```

-   **Kafka** is the event transport. It is not started by this Compose
    file; the broker is supplied by the Kafka team.
-   **Spark Structured Streaming** reads the Kafka topic and computes
    traffic statistics.
-   **Redis** stores the latest aggregate for each road segment, with a
    limited retention period.
-   `redis_writer.py` is the older raw-event consumer. Do **not** run it
    alongside `spark_processor.py`; the Spark job is the writer for the
    aggregate-based Speed Layer.

## 2. Folder contents

  -----------------------------------------------------------------------
  File                                Purpose
  ----------------------------------- -----------------------------------
  `spark_processor.py`                Main Spark Structured Streaming
                                      application (Kafka → aggregate →
                                      Redis).

  `kafka_config.py`                   Loads Kafka environment settings
                                      and builds Spark/Kafka
                                      authentication options.

  `redis_store.py`                    Redis connection and read/write
                                      functions for segment aggregates.

  `redis_query.py`                    Command-line helper for inspecting
                                      Redis data.

  `models.py`                         Traffic event model and basic event
                                      validation helper.

  `check_kafka.py`                    Small Kafka connectivity/consumer
                                      check.

  `docker-compose.yml`                Local Redis and Spark services
                                      (depending on the version in the
                                      branch).

  `.env.example`                      Template for local environment
                                      variables.

  `requirements.txt`                  Python dependencies for a local
                                      Python/Spark environment.
  -----------------------------------------------------------------------

## 3. Prerequisites

For the recommended Docker workflow:

1.  Docker Desktop installed and running.
2.  Git access to the project repository.
3.  Kafka bootstrap server address and topic name from the Kafka team.
4.  Kafka username/password if the cluster requires SASL/SCRAM
    authentication.
5.  Network/VPN access to the Kafka cluster, if required by the
    organization.

You do not need to install Java, Hadoop, or PySpark directly on Windows
when running the Spark service in Docker.

## 4. First-time setup

Run the following commands in PowerShell from the `speed-layer`
directory.

### 4.1 Create your local environment file

``` powershell
Copy-Item .env.example .env
notepad .env
```

Fill in the values supplied by the Kafka team:

``` dotenv
KAFKA_BROKERS=your-real-broker-host:9092
KAFKA_TOPIC=cluj-traffic-events
KAFKA_USERNAME=your-username
KAFKA_PASSWORD=your-password
```

Do not use the literal example hostname. `KAFKA_BROKERS` must be a
reachable hostname/IP and port. If there are multiple bootstrap brokers,
use the comma-separated format expected by `kafka_config.py`, for
example:

``` dotenv
KAFKA_BROKERS=broker1.example:9092,broker2.example:9092
```

For a cluster without SASL credentials, leave `KAFKA_USERNAME` and
`KAFKA_PASSWORD` empty only if the Kafka team confirms that the cluster
allows unauthenticated access.

Configure Redis according to the implementation in your branch:

-   If `redis_store.py` uses `REDIS_URL`, use `redis://redis:6379/0`
    from inside the Compose network when Redis is the Compose service
    named `redis`.
-   If your `spark_processor.py` uses `REDIS_HOST` and `REDIS_PORT`, set
    `REDIS_HOST=redis` and `REDIS_PORT=6379` for the Spark container.
-   `localhost` inside the Spark container refers to the Spark container
    itself, **not** the Redis container.

Never commit `.env`, paste credentials into issues/chat, or share
secrets in screenshots. Keep `.env` local; commit changes to
`.env.example` only when adding non-secret configuration names.

### 4.2 Check the Compose configuration

``` powershell
docker compose config
```

This should complete without errors. The service names must match the
names used in `depends_on` and in the Redis connection hostname. For the
setup described here, the Redis service is named `redis`.

### 4.3 Start Redis and Spark

``` powershell
docker compose up -d
docker compose ps
```

If you want to start only Redis first:

``` powershell
docker compose up -d redis
docker compose ps
```

Then start/recreate Spark:

``` powershell
docker compose up -d --force-recreate spark
```

**Important:** The Spark service in Compose must run the project's
`spark_processor.py`, install the Python packages it imports (at minimum
`redis` and `python-dotenv`), and include the Spark 3.5.1 Kafka
connector package:

``` text
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1
```

The connector must match the Spark version and Scala binary version. In
the team's development Compose setup, dependencies may be installed at
container startup with `pip install redis python-dotenv` before
`spark-submit`. A production image should bake these dependencies in
rather than installing them every time the container starts.

### 4.4 View logs

``` powershell
docker compose logs -f spark
```

In another PowerShell window, Redis can be checked with:

``` powershell
docker compose exec redis redis-cli ping
```

Expected response:

``` text
PONG
```

To stop following logs, press `Ctrl+C`. This stops log-following, not
necessarily the containers.

## 5. Processing behavior

The Spark job is configured for:

  ------------------------------------------------------------------------
  Setting                              Current value Meaning
  --------------------- ---------------------------- ---------------------
  Window duration                          5 minutes Events are grouped
                                                     into five-minute
                                                     event-time windows.

  Window slide                              1 minute A new overlapping
                                                     window starts every
                                                     minute.

  Watermark                               10 minutes Bounds state and
                                                     allows late events
                                                     within the watermark
                                                     period.

  Trigger interval             30 seconds by default Spark checks
                                                     for/processes
                                                     available data on
                                                     this interval.

  Redis TTL               1,800 seconds (30 minutes) Segment records
                                          by default expire after their
                                                     last update.

  Starting offsets                `latest` for a new A new query starts
                                          checkpoint with newly arriving
                                                     Kafka events, not the
                                                     full topic history.
  ------------------------------------------------------------------------

The aggregation groups by `segment_id` and event-time window, and
calculates:

-   `average_speed_kmh`: average of `speed_kmh` for the deduplicated
    events.
-   `vehicle_count`: count of deduplicated `stream_id` values.

Deduplication uses:

``` text
segment_id + stream_id + traffic_window
```

Events later than the watermark threshold may be discarded. The exact
output timing depends on event-time progress and the watermark, so a
five-minute window is not necessarily written to Redis exactly when five
wall-clock minutes have elapsed.

### Important producer requirement: stable vehicle identity

The `stream_id` used for deduplication must identify the same vehicle
consistently across its events if `vehicle_count` is intended to mean
**distinct vehicles**.

The current Go generator in the repository creates a new random
`stream_id` for each message. With that behavior, Spark cannot reliably
recognize repeated events from the same vehicle; the count is
effectively a count of distinct event IDs. The producer team should
provide a stable vehicle ID (or add a separate `vehicle_id` and update
the event schema and deduplication logic) before presenting this metric
as a true unique-vehicle count.

Every event must also include a valid, non-empty `segment_id`
representing a road-network edge. Events without it are filtered out. Do
not assume latitude/longitude will be converted automatically into a
road segment.

## 6. Kafka event format

Each Kafka message value must be JSON with the following fields:

``` json
{
  "stream_id": "vehicle-123",
  "timestamp": 1797163200000,
  "latitude": 46.7712,
  "longitude": 23.6236,
  "speed_kmh": 38.5,
  "segment_id": "road-edge-456"
}
```

  -------------------------------------------------------------------------------
  Field             Type              Required          Notes
  ----------------- ----------------- ----------------- -------------------------
  `stream_id`       string            Yes               Stable vehicle identifier
                                                        for meaningful
                                                        deduplication/counting.

  `timestamp`       integer           Yes               Unix epoch timestamp in
                                                        **milliseconds**.

  `latitude`        number            Yes in the event  Latitude.
                                      contract          

  `longitude`       number            Yes in the event  Longitude.
                                      contract          

  `speed_kmh`       number            Yes               Speed in km/h.

  `segment_id`      string            Yes               Road-network edge/segment
                                                        identifier.
  -------------------------------------------------------------------------------

The JSON field names and types must match the schema in
`spark_processor.py`. If the producer changes the schema, coordinate the
change with the Speed Layer team and update the Spark schema and
documentation together.

## 7. Redis data contract

The Speed Layer stores one Redis hash per road segment:

``` text
traffic:segment:{segment_id}
```

Example:

``` text
traffic:segment:road-edge-456
```

Hash fields:

  -----------------------------------------------------------------------
  Field                               Meaning
  ----------------------------------- -----------------------------------
  `segment_id`                        Road segment identifier.

  `window_start`                      Start of the aggregate window
                                      (ISO-8601 timestamp).

  `window_end`                        End of the aggregate window
                                      (ISO-8601 timestamp).

  `average_speed_kmh`                 Average speed for that
                                      segment/window.

  `vehicle_count`                     Count of deduplicated stream IDs
                                      for that segment/window.

  `updated_at`                        Redis write/update time as Unix
                                      epoch seconds.
  -----------------------------------------------------------------------

A sorted-set index is also maintained:

``` text
traffic:segments:updated
```

Its members are segment IDs, scored by their last update time. It
supports listing recently updated segments.

Both the segment hash and index use a default TTL of 1,800 seconds. The
hash represents the latest aggregate stored for that segment; this is
not a historical time-series store. Historical window data is not
retained as separate records by this contract.

### Query Redis

If the Redis service is running:

``` powershell
# Read one segment
docker compose exec redis redis-cli HGETALL "traffic:segment:road-edge-456"

# List recently updated segment IDs
docker compose exec redis redis-cli ZREVRANGE traffic:segments:updated 0 19
```

If the local Python dependencies are installed and the Python process
can reach Redis, the helper can also be used from the `speed-layer`
directory:

``` powershell
python redis_query.py road-edge-456
python redis_query.py
```

The second command prints up to 20 recently updated segments. When
running Python on the Windows host, configure the Redis URL/host as
`localhost:6379`; from the Spark container, use the Compose service
hostname `redis`.

## 8. Check Kafka connectivity

First verify the environment variables are present inside the Spark
container:

``` powershell
docker compose exec spark printenv KAFKA_BROKERS
docker compose exec spark printenv KAFKA_TOPIC
```

These commands should print the configured broker address and topic. If
`KAFKA_BROKERS` is blank, check that `.env` is in the same directory as
the Compose file and that the Compose file passes `${KAFKA_BROKERS}`
into the Spark service.

The repository also includes `check_kafka.py`. Its authentication
options are built by `kafka_config.py` for `kafka-python`; install the
dependencies in `requirements.txt` in a local Python environment before
running it. Run it only with the correct broker and credentials
configured.

A successful Redis ping does not prove Kafka connectivity. Kafka may
additionally require VPN access, firewall access, DNS resolution, TLS,
and SASL/SCRAM credentials.

## 9. Checkpoints and restarting

Spark Structured Streaming uses a checkpoint directory to persist query
progress and state. The configured checkpoint path must be writable by
the Spark process and must persist across normal container restarts.

-   Do not delete the checkpoint directory during normal operation.
-   Keep the same checkpoint location when restarting the same query.
-   A new/empty checkpoint combined with `startingOffsets=latest` starts
    from new events and does not backfill older Kafka messages.
-   For local troubleshooting, a temporary path under `/tmp` can avoid
    mounted-volume permission problems, but `/tmp` is not durable and
    can be lost when the container is recreated.
-   For team/shared use, configure a persistent Docker volume or another
    durable storage location and ensure the Spark container user has
    write permissions.

If the query definition or state schema changes in an incompatible way,
a fresh checkpoint may be required. Coordinate this change because it
can reset Kafka offset progress and state.

## 10. Common problems

  --------------------------------------------------------------------------------------------------------------
  Symptom                                                     Likely cause            What to check
  ----------------------------------------------------------- ----------------------- --------------------------
  `No resolvable bootstrap urls given in bootstrap.servers`   Empty/invalid broker    Check `.env`,
                                                              setting                 `KAFKA_BROKERS`,
                                                                                      `docker compose config`,
                                                                                      and `printenv` inside
                                                                                      Spark.

  `Connection refused` to `localhost:6379`                    Spark is trying to      Use `redis` as the host or
                                                              reach Redis inside its  `redis://redis:6379/0`
                                                              own container           from the Compose network.

  `ModuleNotFoundError: No module named 'redis'`              Python Redis package is Install `redis` in the
                                                              missing from Spark      Spark image/container
                                                              image                   before starting the job.

  Checkpoint `Permission denied`                              Spark user cannot write Use a writable path or fix
                                                              to checkpoint path      ownership/permissions on
                                                                                      the persistent volume.

  `SaslAuthenticationException`                               Kafka credentials or    Confirm credentials,
                                                              SASL settings are wrong mechanism, and security
                                                                                      protocol with Kafka
                                                                                      admins.

  `SSLHandshakeException`                                     TLS/certificate         Confirm Kafka TLS
                                                              configuration issue     requirements and trusted
                                                                                      CA configuration with
                                                                                      Kafka admins.

  No Redis keys appear                                        No new valid events,    Inspect Spark logs, Kafka
                                                              wrong topic, schema     topic, event JSON, and
                                                              mismatch, missing       Redis keys.
                                                              `segment_id`, or query  
                                                              not running             
  --------------------------------------------------------------------------------------------------------------

Useful commands:

``` powershell
docker compose ps
docker compose logs --tail=150 spark
docker compose logs --tail=100 redis
docker compose exec redis redis-cli ping
docker compose config
```

## 11. Stop and clean up

Stop the services without deleting Redis data:

``` powershell
docker compose down
```

Start them again:

``` powershell
docker compose up -d
```

Avoid this unless you intentionally want to erase local Redis data:

``` powershell
docker compose down -v
```

The `-v` option removes Compose-managed volumes, including the Redis
data volume and any checkpoint volume declared in the Compose file.

## 12. Team workflow and ownership

-   **Producer team:** publish JSON matching the event contract; provide
    a stable vehicle identity and valid road `segment_id`.
-   **Kafka administrators/team:** provide broker addresses, topic
    access, credentials, security protocol, and network/VPN
    requirements.
-   **Speed Layer team:** maintain the Spark schema,
    windowing/deduplication/aggregation logic, Redis key contract,
    checkpoint configuration, and this README.
-   **API/frontend team:** read the Redis contract; do not assume Redis
    contains historical windows or a complete event log.

When changing a field name, data type, window, deduplication key, Redis
key, or retention policy, coordinate with downstream consumers and
update this README in the same change.

------------------------------------------------------------------------

## Quick start checklist

-   [ ] Docker Desktop is running.
-   [ ] `.env` exists in `speed-layer/` and contains the real Kafka
    broker and topic.
-   [ ] Kafka credentials are configured if required.
-   [ ] `docker compose config` succeeds.
-   [ ] Spark container can reach the external Kafka broker.
-   [ ] Spark uses `redis` (not `localhost`) to reach the Compose Redis
    service.
-   [ ] Spark dependencies and the matching Kafka connector are
    available.
-   [ ] Checkpoint directory is writable and persistent for normal use.
-   [ ] Producer messages contain `stream_id`, millisecond `timestamp`,
    `speed_kmh`, and `segment_id`.
-   [ ] Redis responds to `PING` and receives segment hashes after valid
    events arrive.
