import os
import time
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, greatest, hour, lit, sum, when

RAW_PATH = "./delta_data/raw_traffic_events"
GOLD_PATH = "./delta_data/hourly_road_averages"
FALLBACK_PARQUET_PATH = "./delta_data/aggregates_fallback.parquet"


def get_spark_session() -> SparkSession:
    builder = (
        SparkSession.builder.appName("ClujTrafficBatchAggregations")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def process_batch(spark: SparkSession):
    if not os.path.exists(RAW_PATH):
        print(f"[INFO] Se așteapta primele date în {RAW_PATH}...")
        return

#reading events from deltalake
    raw_df = spark.read.format("delta").load(RAW_PATH)

    # elim dupl after event_id
    dedup_df = raw_df.dropDuplicates(["event_id"])

    # 3.compute hour 0-23 and delay
    enriched_df = (
        dedup_df.withColumn("hour", hour(col("event_timestamp")))
        .withColumn(
            "free_flow_time_min",
            when(
                col("free_flow_kmh") > 0,
                ((col("length_m") / 1000.0) / col("free_flow_kmh")) * 60.0,
            ).otherwise(0.0),
        )
        .withColumn(
            "actual_time_min",
            when(
                col("speed_kmh") > 0,
                ((col("length_m") / 1000.0) / col("speed_kmh")) * 60.0,
            ).otherwise(col("free_flow_time_min") + 15.0),  # penalty closed road (speed == 0)
        )
        .withColumn(
            "delay_min",
            greatest(lit(0.0), col("actual_time_min") - col("free_flow_time_min")),
        )
    )

    # 4. Agregam pe segment de drum și ora (coloanele cerute de Robi)
    agg_df = (
        enriched_df.groupBy(
            "segment_id",
            "road_name",
            "highway",
            "latitude",
            "longitude",
            "hour",
        )
        .agg(
            avg("speed_kmh").alias("avg_speed_kmh"),
            avg("delay_min").alias("avg_delay_min"),
            avg("congestion_ratio").alias("avg_congestion_ratio"),
            count("event_id").alias("observation_count"),
            sum(when(col("speed_kmh") == 0, 1).otherwise(0)).alias("closed_road_events"),
        )
    )

    # 5. Salvam rezultatul în Delta Lake (pentru API-ul lui Robi)
    agg_df.write.format("delta").mode("overwrite").save(GOLD_PATH)

    # 6. Exportam și fișierul Parquet de rezerva (BATCH_DATA_PATH)
    agg_df.toPandas().to_parquet(FALLBACK_PARQUET_PATH, index=False)

    print(f"[SUCCESS] Agregatele au fost actualizate în {GOLD_PATH}!")


if __name__ == "__main__":
    spark = get_spark_session()
    while True:
        try:
            process_batch(spark)
        except Exception as e:
            print(f"[ERROR] Eroare în timpul procesarii Spark: {e}")
        # Ruleaza recalcularea la fiecare 60 de secunde
        time.sleep(60)