
import os
import sys

from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Import portable de la configuration
sys.path.insert(
    0, str(Path(__file__).resolve().parents[1])
)

from config import configure_s3a, BUCKET

# Configuration Kafka
KAFKA_SERVER = os.getenv(
    "KAFKA_SERVER", "kafka:29092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC", "releves"
)

# Configuration Data Lake
bronze_path = f"s3a://{BUCKET}/bronze/releves/"

checkpoint_path = (
    f"s3a://{BUCKET}/checkpoints/bronze_kafka/"
)

spark = (
    SparkSession.builder
    .appName("SmartGrid-Kafka-To-Bronze")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    configure_s3a(spark)

    print("=" * 60)
    print("SMART GRID - BRONZE INGESTION")
    print("=" * 60)
    print("Kafka server :", KAFKA_SERVER)
    print("Kafka topic  :", KAFKA_TOPIC)
    print("Bucket       :", BUCKET)
    print("Destination  :", bronze_path)
    print("Checkpoint   :", checkpoint_path)

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    bronze_df = kafka_df.select(
        col("value").cast("string").alias("raw_json"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp")
    )

    query = (
        bronze_df.writeStream
        .format("json")
        .outputMode("append")
        .option("path", bronze_path)
        .option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .start()
    )

    query.awaitTermination()

    print("=" * 60)
    print("BRONZE_INGESTION_OK")
    print("Destination :", bronze_path)
    print("=" * 60)

finally:
    spark.stop()
