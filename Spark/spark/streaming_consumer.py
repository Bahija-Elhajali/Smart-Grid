
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    BooleanType,
    TimestampType,
    IntegerType
)

# 1. Schéma des messages JSON
schema = StructType([
    StructField("meter_id", StringType(), True),
    StructField("revision", IntegerType(), True),
    StructField("quartier", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("active_power", DoubleType(), True),
    StructField("voltage", DoubleType(), True),
    StructField("intensity", DoubleType(), True),
    StructField("is_anomaly", BooleanType(), True)
])

# 2. Création de Spark
spark = (
    SparkSession.builder
    .appName("SmartGrid-Kafka-Streaming-Consumer")
    .master("local[*]")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 3. Lecture du topic Kafka
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "127.0.0.1:9092")
    .option("subscribe", "releves")
    .option("startingOffsets", "latest")
    .load()
)

# 4. Décodage des messages JSON
json_df = kafka_df.select(
    from_json(
        col("value").cast("string"),
        schema
    ).alias("data")
)

# 5. Extraction des champs
measurements = json_df.select(
    col("data.meter_id").alias("meter_id"),
    col("data.revision").alias("revision"),
    col("data.quartier").alias("quartier"),
    col("data.timestamp").alias("timestamp"),
    col("data.active_power").alias("active_power"),
    col("data.voltage").alias("voltage"),
    col("data.intensity").alias("intensity"),
    col("data.is_anomaly").alias("is_anomaly")
)

# 6. Affichage des mesures en temps réel
query = (
    measurements.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .trigger(processingTime="5 seconds")
    .start()
)

print("SMARTGRID_STREAMING_STARTED")
print("Topic Kafka : releves")

query.awaitTermination()
