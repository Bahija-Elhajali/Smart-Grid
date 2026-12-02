
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType
)

# 1. Configuration Kafka
KAFKA_SERVER = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"
)
KAFKA_TOPIC = "releves"

# 2. Schema des messages JSON
schema = StructType([
    StructField("meter_id", StringType(), True),
    StructField("revision", IntegerType(), True),
    StructField("quartier", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("active_power", DoubleType(), True),
    StructField("voltage", DoubleType(), True),
    StructField("intensity", DoubleType(), True),
    StructField("is_anomaly", IntegerType(), True)
])

# 3. Initialisation Spark
spark = (
    SparkSession.builder
    .appName("SmartGrid-Kafka-Streaming-Consumer")
    .master("local[*]")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
    )
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 4. Lecture du flux Kafka
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVER)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

# 5. Decodage JSON
json_df = kafka_df.select(
    from_json(
        col("value").cast("string"),
        schema
    ).alias("data")
)

# 6. Extraction et conversion des champs
measurements = (
    json_df.select("data.*")
    .withColumn(
        "timestamp",
        to_timestamp(
            col("timestamp"),
            "d/M/yyyy H:mm:ss"
        )
    )
    .filter(col("meter_id").isNotNull())
)

# 7. Affichage des mesures en temps reel
query = (
    measurements.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("numRows", 20)
    .trigger(processingTime="15 seconds")    .start()
)

print("SMARTGRID_STREAMING_STARTED")
print(f"Kafka server : {KAFKA_SERVER}")
print(f"Kafka topic  : {KAFKA_TOPIC}")

query.awaitTermination()
