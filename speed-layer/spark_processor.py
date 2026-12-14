"""Speed layer: Kafka -> Spark Structured Streaming -> Redis.

Two independent streaming queries share the same Kafka source:
  1. segment aggregates: 5 min window sliding every 1 min, per road segment
     -> hash traffic:segment:{segment_id} (see redis_store.write_segments)
  2. congestion events (speed < 35 km/h)
     -> list traffic:events:recent, used by the frontend incident feed
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr, from_json, window, collect_set, struct, max as spark_max, coalesce, concat_ws
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType

import redis_store
from kafka_config import TOPIC, spark_kafka_options

WINDOW = "5 minutes"
SLIDE = "1 minute"
WINDOW_S, SLIDE_S = 300, 60
WATERMARK = os.getenv("SPARK_WATERMARK", "10 minutes")
TRIGGER = os.getenv("SPARK_TRIGGER_INTERVAL", "30 seconds")
CHECKPOINT = os.getenv("SPARK_CHECKPOINT_LOCATION", "/tmp/spark-checkpoints")

# Matches the producer in dynamic-generation (README "Event format").
SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("stream_id", StringType()),
    StructField("segment_id", StringType()),
    StructField("timestamp", LongType()),          # epoch ms
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("speed_kmh", DoubleType()),        # Double: a value like 38.5 must not parse to null
    StructField("road_name", StringType()),
    StructField("highway", StringType()),
    StructField("length_m", DoubleType()),
    StructField("free_flow_kmh", DoubleType()),
    StructField("congestion_ratio", DoubleType()),
])


def read_events(spark):
    raw = spark.readStream.format("kafka").options(**spark_kafka_options()).load()
    return (
        raw.selectExpr("CAST(value AS STRING) AS json")
        .select(from_json(col("json"), SCHEMA).alias("e"))
        .select("e.*")
        .filter(
            col("stream_id").isNotNull() & (col("stream_id") != "")
            & col("segment_id").isNotNull() & (col("segment_id") != "")
            & col("timestamp").isNotNull()
            & col("latitude").isNotNull() & col("longitude").isNotNull()
            & col("speed_kmh").isNotNull()
        )
        # Producer sets event_id; fall back to something stable if it is missing.
        .withColumn("event_id", coalesce(col("event_id"), concat_ws("-", col("stream_id"), col("timestamp"))))
        .withColumn("event_time", (col("timestamp") / 1000).cast("timestamp"))
    )


def build_segment_aggregates(events):
    """One row per (window, segment).

    Deduplication happens inside the aggregation: collect_set over
    (event_id, stream_id, speed) drops producer retries (same event_id) and
    needs only ONE stateful operator, which keeps `update` output mode legal.
    vehicle_count = distinct stream_id (cars), average = mean speed of distinct events.
    """
    agg = (
        events.withWatermark("event_time", WATERMARK)
        .groupBy(window(col("event_time"), WINDOW, SLIDE).alias("w"), col("segment_id"))
        .agg(
            collect_set(struct("event_id", "stream_id", "speed_kmh")).alias("obs"),
            # Segment-level attributes are identical for every event of a segment.
            spark_max("latitude").alias("latitude"),
            spark_max("longitude").alias("longitude"),
            spark_max("road_name").alias("road_name"),
            spark_max("highway").alias("highway"),
            spark_max("free_flow_kmh").alias("free_flow_kmh"),
        )
    )
    return agg.select(
        "segment_id", "latitude", "longitude", "road_name", "highway", "free_flow_kmh",
        (col("w.start").cast("double") * 1000).cast("long").alias("window_start_ms"),
        (col("w.end").cast("double") * 1000).cast("long").alias("window_end_ms"),
        expr("size(array_distinct(transform(obs, x -> x.stream_id)))").alias("vehicle_count"),
        expr("round(aggregate(obs, CAST(0 AS DOUBLE), (acc, x) -> acc + x.speed_kmh) / size(obs), 2)")
        .alias("average_speed_kmh"),
)


# --------------------------------------------------
# CONVERT EPOCH MILLISECONDS TO EVENT TIME
# --------------------------------------------------

events = events.withColumn(
    "event_time",
    to_timestamp(
        from_unixtime(
            (col("timestamp") / 1000).cast("long")
        )
    )
)


# --------------------------------------------------
# FIVE-MINUTE SLIDING WINDOW
# UPDATE EVERY MINUTE
# --------------------------------------------------

windowed_events = (
    events
    .withWatermark("event_time", "10 minutes")
    .withColumn(
        "traffic_window",
        window(
            col("event_time"),
            "5 minutes",
            "1 minute"
        )
    )
)

# 2. Deduplicate vehicles within each segment and window
deduplicated_events = (
    windowed_events
    .dropDuplicatesWithinWatermark([
        "traffic_window",
        "segment_id",
        "stream_id"
    ])
)

# 3. Calculate average speed and unique vehicle count
aggregated_traffic = (
    deduplicated_events
    .groupBy(
        col("traffic_window").alias("window"),
        col("segment_id")
    )
    .agg(
        spark_round(
            avg("speed_kmh"), 2
        ).alias("average_speed_kmh"),

        count("stream_id").alias("vehicle_count"),
        avg("latitude").alias("latitude"),
        avg("longitude").alias("longitude")
    )
)

# --------------------------------------------------
# WRITE PROCESSED DATA TO REDIS
# --------------------------------------------------

def write_to_redis(batch_df, batch_id):

    rows = batch_df.collect()

    if not rows:
        return

    pipeline = redis_client.pipeline()

    for row in rows:

        segment = row["segment_id"]

        start = row["window"]["start"]
        end = row["window"]["end"]

        window_start_ms = int(
            start.replace(tzinfo=timezone.utc).timestamp()
            * 1000
        )

        window_end_ms = int(
            end.replace(tzinfo=timezone.utc).timestamp()
            * 1000
        )

        key = f"traffic:segment:{segment}"

        # Don't allow an older window to overwrite
        # a newer result for the same segment.
        current = redis_client.hget(
            key,
            "window_end_ms"
        )

        if current and int(current) > window_end_ms:
            continue

        data = {
            "segment_id": segment,
            "average_speed_kmh": float(
                row["average_speed_kmh"]
            ),
            "vehicle_count": int(row["vehicle_count"]),
            "latitude": float(row["latitude"]),
            "longitude": float(row["longitude"]),
            "window_start": start.isoformat(),
            "window_end": end.isoformat(),
            "window_end_ms": window_end_ms,
            "updated_at": datetime.now(
                timezone.utc
            ).isoformat()
        }

        pipeline.hset(key, mapping=data)
        pipeline.expire(key, REDIS_TTL)

        # Index segments for easy retrieval
        pipeline.zadd(
            "traffic:segments:updated",
            {segment: window_end_ms}
        )

    pipeline.expire(
        "traffic:segments:updated",
        REDIS_TTL
    )

    pipeline.execute()

    print(
        f"Batch {batch_id}: "
        f"processed {len(rows)} segment results"
    )


def main():
    spark = (
        SparkSession.builder.appName("ClujTrafficSpeedProcessing")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    redis_client = redis_store.get_client()
    redis_client.ping()
    print("Connected to Redis")

    def write_segments(batch_df, batch_id):
        rows = [r.asDict() for r in batch_df.collect()]
        n = redis_store.write_segments(redis_client, rows, window_s=WINDOW_S, slide_s=SLIDE_S)
        print(f"[segments] batch {batch_id}: {len(rows)} window rows -> {n} segments written")

    def write_events(batch_df, batch_id):
        rows = [r.asDict() for r in batch_df.collect()]
        n = redis_store.push_events(redis_client, rows)
        print(f"[events] batch {batch_id}: {n} congestion events pushed")

    events = read_events(spark)

    (
        build_segment_aggregates(events).writeStream
        .queryName("segment_aggregates")
        .outputMode("update")
        .foreachBatch(write_segments)
        .option("checkpointLocation", f"{CHECKPOINT}/segments")
        .trigger(processingTime=TRIGGER)
        .start()
    )

    (
        events.select("event_id", "segment_id", "timestamp", "latitude", "longitude",
                      "speed_kmh", "road_name")
        .writeStream
        .queryName("congestion_events")
        .outputMode("append")
        .foreachBatch(write_events)
        .option("checkpointLocation", f"{CHECKPOINT}/events")
        .trigger(processingTime=TRIGGER)
        .start()
    )

    print("======================================")
    print(" CLUJ TRAFFIC REAL-TIME PROCESSOR")
    print(f" topic={TOPIC} window={WINDOW}/{SLIDE} watermark={WATERMARK} trigger={TRIGGER}")
    print("======================================")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
