from pyspark.sql import SparkSession
from config import configure_s3a, BRONZE_PATH

spark = (
    SparkSession.builder
    .appName("SmartGrid-Kafka-Streaming")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
configure_s3a(spark)

# Lecture continue depuis Kafka
df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "releves")
    .option("startingOffsets", "latest")
    .load()
)

# Conservation des données brutes et des métadonnées Kafka
result = df.selectExpr(
    "CAST(key AS STRING) AS meter_id",
    "CAST(value AS STRING) AS raw_json",
    "topic",
    "partition",
    "offset",
    "timestamp AS kafka_timestamp"
)

# Écriture continue dans une nouvelle destination Bronze
query = (
    result.writeStream
    .format("json")
    .outputMode("append")
    .option("path", BRONZE_PATH + "releves_streaming/")
    .option("checkpointLocation", BRONZE_PATH + "checkpoints/releves_streaming/")
    .trigger(processingTime="10 seconds")
    .start()
)

print("SPARK_STREAMING_STARTED")
query.awaitTermination()
