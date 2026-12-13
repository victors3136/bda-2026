
import os
from datetime import datetime, timezone

import redis

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    when,
    lit,
    concat,
    format_string,
    round as spark_round,
    from_unixtime,
    to_timestamp,
    window,
    avg,
    count
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    DoubleType,
    IntegerType
)

from kafka_config import BROKERS, TOPIC


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

REDIS_TTL = 1800

CHECKPOINT_PATH = os.getenv(
    "SPARK_CHECKPOINT_PATH",
    "./checkpoints/speed-aggregates"
)


# --------------------------------------------------
# REDIS CONNECTION
# --------------------------------------------------

redis_client = redis.Redis(
    host=REDIS_HOST,
    port=REDIS_PORT,
    decode_responses=True
)

redis_client.ping()

print("Connected to Redis!")


# --------------------------------------------------
# SPARK SESSION
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("ClujTrafficSpeedProcessing")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# --------------------------------------------------
# KAFKA EVENT SCHEMA
# Matches your existing Go producer
# --------------------------------------------------

schema = StructType([
    StructField("stream_id", StringType(), True),
    StructField("timestamp", LongType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("speed_kmh", IntegerType(), True),
    StructField("segment_id", StringType(), True)
])


# --------------------------------------------------
# READ EVENTS FROM KAFKA
# --------------------------------------------------

kafka_options = {
    "kafka.bootstrap.servers": ",".join(BROKERS),
    "subscribe": TOPIC,
    "startingOffsets": "latest"
}

# Support the same SASL/SCRAM credentials as kafka_config.py
username = os.getenv("KAFKA_USERNAME")
password = os.getenv("KAFKA_PASSWORD")

if username and password:
    kafka_options.update({
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "SCRAM-SHA-512",
        "kafka.sasl.jaas.config": (
            'org.apache.kafka.common.security.scram.ScramLoginModule '
            'required '
            f'username="{username}" '
            f'password="{password}";'
        )
    })

kafka_stream = (
    spark.readStream
    .format("kafka")
    .options(**kafka_options)
    .load()
)


# --------------------------------------------------
# PARSE JSON EVENTS
# --------------------------------------------------

events = (
    kafka_stream
    .selectExpr("CAST(value AS STRING) AS json")
    .select(
        from_json(col("json"), schema).alias("event")
    )
    .select("event.*")
    .filter(
        col("stream_id").isNotNull()
        & col("timestamp").isNotNull()
        & col("latitude").isNotNull()
        & col("longitude").isNotNull()
        & col("speed_kmh").isNotNull()
    )
)


# --------------------------------------------------
# IDENTIFY ROAD SEGMENTS
# Uses segment_id if available.
# Otherwise uses your existing grid-cell logic.
# --------------------------------------------------

events = events.withColumn(
    "segment_id",
    when(
        col("segment_id").isNotNull()
        & (col("segment_id") != ""),
        col("segment_id")
    ).otherwise(
        concat(
            lit("cell_"),
            format_string(
                "%.3f",
                spark_round(col("latitude"), 3)
            ),
            lit("_"),
            format_string(
                "%.3f",
                spark_round(col("longitude"), 3)
            )
        )
    )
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

        count("stream_id").alias("vehicle_count")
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


# --------------------------------------------------
# START STREAMING QUERY
# --------------------------------------------------

query = (
    aggregated_traffic.writeStream
    .outputMode("update")
    .foreachBatch(write_to_redis)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="1 minute")
    .start()
)

print("======================================")
print(" CLUJ TRAFFIC REAL-TIME PROCESSOR")
print("======================================")
print(f"Kafka topic: {TOPIC}")
print("Window: 5 minutes")
print("Slide: 1 minute")
print("Storage: Redis")
print("======================================")

query.awaitTermination()