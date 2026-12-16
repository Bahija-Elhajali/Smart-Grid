
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    coalesce,
    try_to_timestamp,
    lit
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    LongType
)

# ============================================================
# 1. CONFIGURATION KAFKA
# ============================================================

KAFKA_SERVER = os.getenv(
    "KAFKA_SERVER",
    os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "kafka:29092"
    )
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC", "releves"
)

STREAM_MODE = os.getenv(
    "STREAM_MODE", "continuous"
).lower()

if STREAM_MODE not in ("test", "continuous"):
    raise ValueError("STREAM_MODE invalide")

# ============================================================
# 2. SCHEMA JSON
# ============================================================

schema = StructType([
    StructField("meter_id", StringType(), True),
    StructField("revision", LongType(), True),
    StructField("quartier", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("active_power", DoubleType(), True),
    StructField("voltage", DoubleType(), True),
    StructField("intensity", DoubleType(), True),
    StructField("is_anomaly", LongType(), True)
])

# ============================================================
# 3. SESSION SPARK
# ============================================================

spark = (
    SparkSession.builder
    .appName("SmartGrid-Kafka-Streaming-Consumer")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:

    print("=" * 60)
    print("SMART GRID - SPARK STREAMING")
    print("=" * 60)

    print("KAFKA_SERVER =", KAFKA_SERVER)
    print("KAFKA_TOPIC =", KAFKA_TOPIC)
    print("STREAM_MODE =", STREAM_MODE)

    # ========================================================
    # 4. LECTURE KAFKA
    # ========================================================

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_SERVER
        )
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    # ========================================================
    # 5. DECODAGE JSON ET METADONNEES
    # ========================================================

    json_df = kafka_df.select(
        "topic",
        "partition",
        "offset",

        col("timestamp").alias("kafka_timestamp"),

        from_json(
            col("value").cast("string"),
            schema
        ).alias("data")
    )

    measurements = (
        json_df.select(
            "topic",
            "partition",
            "offset",
            "kafka_timestamp",
            "data.*"
        )
        .withColumn(
            "event_time",
            coalesce(
                try_to_timestamp(
                    col("timestamp"),
                    lit("yyyy-MM-dd HH:mm:ss")
                ),
                try_to_timestamp(
                    col("timestamp"),
                    lit("d/M/yyyy H:mm:ss")
                )
            )
        )
        .filter(
            col("meter_id").isNotNull()
            & col("event_time").isNotNull()
        )
    )

    # ========================================================
    # 6. TRAITEMENT DES MICRO-BATCHES
    # ========================================================

    statistics = {
        "total": 0,
        "anomalies": 0
    }

    def process_batch(batch_df, batch_id):

        batch_df.cache()

        try:

            total = batch_df.count()

            anomalies = batch_df.filter(
                col("is_anomaly") == 1
            ).count()

            statistics["total"] += total
            statistics["anomalies"] += anomalies

            print("\n========== MICRO-BATCH ==========")

            print("BATCH_ID =", batch_id)
            print("BATCH_COUNT =", total)
            print("BATCH_ANOMALIES =", anomalies)

            batch_df.select(
                "meter_id",
                "quartier",
                "event_time",
                "revision",
                "active_power",
                "is_anomaly",
                "partition",
                "offset"
            ).show(10, truncate=False)

        finally:

            batch_df.unpersist()

    # ========================================================
    # 7. MODE TEST OU CONTINU
    # ========================================================

    writer = (
        measurements.writeStream
        .foreachBatch(process_batch)
        .outputMode("append")
    )

    if STREAM_MODE == "test":

        writer = writer.trigger(
            availableNow=True
        )

    else:

        writer = writer.trigger(
            processingTime="15 seconds"
        )

    query = writer.start()

    print("SMARTGRID_STREAMING_STARTED")

    query.awaitTermination()

    if STREAM_MODE == "test":

        print("\n========== FINAL STATISTICS ==========")

        print(
            "STREAM_TOTAL_MESSAGES =",
            statistics["total"]
        )

        print(
            "STREAM_TOTAL_ANOMALIES =",
            statistics["anomalies"]
        )

        if statistics["total"] == 0:
            raise RuntimeError(
                "Aucun message Kafka traite"
            )

        print("STREAMING_TEST_OK")

finally:

    spark.stop()
