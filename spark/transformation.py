from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, LongType
)

PRICE_SCHEMA = StructType([
    StructField("coin_id", StringType()),
    StructField("currency", StringType()),
    StructField("price", DoubleType()),
    StructField("market_cap", DoubleType()),
    StructField("volume_24h", DoubleType()),
    StructField("change_24h_pct", DoubleType()),
    StructField("last_updated_at", LongType()),
    StructField("ingested_at", StringType()),
])

def parse_kafka_stream(raw_df):
    """Parse value bytes dari Kafka → kolom terstruktur."""
    return (
        raw_df
        .select(F.from_json(
            F.col("value").cast("string"),
            PRICE_SCHEMA
        ).alias("data"))
        .select("data.*")
        .withColumn("ingested_at", F.to_timestamp("ingested_at"))
        .withColumn("event_time", F.to_timestamp(
            F.from_unixtime("last_updated_at")
        ))
        .withColumn("ingested_date", F.to_date("ingested_at"))  # untuk partitioning BigQuery
        .drop("last_updated_at")
    )

def add_features(df):
    """Feature engineering tambahan."""
    return (
        df
        .withColumn("is_volatile",
            F.when(F.abs(F.col("change_24h_pct")) > 5.0, True).otherwise(False)
        )
        .withColumn("market_cap_tier",
            F.when(F.col("market_cap") > 1e11, "large_cap")
             .when(F.col("market_cap") > 1e9, "mid_cap")
             .otherwise("small_cap")
        )
        .withColumn("price_idr", F.col("price") * 16000)
    )

def aggregate_windowed(df):
    """Agregasi rata-rata harga per coin per window 5 menit (event_time based)."""
    return (
        df
        .withWatermark("event_time", "2 minutes")
        .groupBy(
            F.window("event_time", "5 minutes"),
            F.col("coin_id"),
            F.col("currency")
        )
        .agg(
            F.avg("price").alias("avg_price"),
            F.max("price").alias("max_price"),
            F.min("price").alias("min_price"),
            F.avg("change_24h_pct").alias("avg_change_24h"),
            F.sum("volume_24h").alias("total_volume"),
            F.count("*").alias("event_count")
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "coin_id", "currency",
            "avg_price", "max_price", "min_price",
            "avg_change_24h", "total_volume", "event_count"
        )
        .withColumn("window_date", F.to_date("window_start"))  # untuk partitioning BigQuery
    )