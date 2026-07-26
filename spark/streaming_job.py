from pyspark.sql import SparkSession
from spark.transformation import parse_kafka_stream, add_features, aggregate_windowed
from config.settings import KAFKA_BROKER, GCP_PROJECT_ID, BQ_DATASET, GCS_TEMP_BUCKET

spark = SparkSession.builder \
    .appName("CryptoStreamingPipelineBQ") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
            "com.google.cloud.spark:spark-bigquery-with-dependencies_2.12:0.36.1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 1. Baca dari Kafka
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", "crypto.prices") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

# 2. Parse + Transform
parsed = parse_kafka_stream(raw_stream)
enriched = add_features(parsed)

RAW_TABLE = f"{GCP_PROJECT_ID}.{BQ_DATASET}.raw_prices"
AGG_TABLE = f"{GCP_PROJECT_ID}.{BQ_DATASET}.agg_prices"

# 3. Sink raw ke BigQuery (table: raw_prices) — pakai Direct Write, gak lewat GCS
def write_to_bq_raw(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return
    batch_df.write \
        .format("bigquery") \
        .option("table", RAW_TABLE) \
        .option("writeMethod", "direct") \
        .option("partitionField", "ingested_date") \
        .mode("append") \
        .save()
    print(f"[SPARK] Batch {batch_id}: wrote raw records to BigQuery")

raw_query = enriched.writeStream \
    .foreachBatch(write_to_bq_raw) \
    .option("checkpointLocation", "/tmp/checkpoints/raw_prices") \
    .trigger(processingTime="10 seconds") \
    .start()

# 4. Aggregasi windowed → BigQuery (table: agg_prices) — pakai Direct Write juga
agg_df = aggregate_windowed(parsed)

def write_to_bq_agg(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return
    batch_df.write \
        .format("bigquery") \
        .option("table", AGG_TABLE) \
        .option("writeMethod", "direct") \
        .option("partitionField", "window_date") \
        .mode("append") \
        .save()
    print(f"[SPARK] Batch {batch_id}: wrote aggregated records to BigQuery")

agg_query = agg_df.writeStream \
    .foreachBatch(write_to_bq_agg) \
    .option("checkpointLocation", "/tmp/checkpoints/agg_prices") \
    .trigger(processingTime="30 seconds") \
    .outputMode("update") \
    .start()

spark.streams.awaitAnyTermination()