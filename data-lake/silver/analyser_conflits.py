
import sys
sys.path.insert(0, "/tmp")

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, from_json, to_timestamp,
    countDistinct, struct, collect_list, desc
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, LongType
)
from config import configure_s3a, BRONZE_PATH

spark = SparkSession.builder \
    .appName("SmartGrid-Analyse-Conflits") \
    .master("local[2]") \
    .getOrCreate()

configure_s3a(spark)

# Lecture des fichiers Bronze
bronze = spark.read.json(BRONZE_PATH + "releves/")

# Schema du JSON original
schema = StructType([
    StructField("meter_id", StringType()),
    StructField("quartier", StringType()),
    StructField("timestamp", StringType()),
    StructField("active_power", DoubleType()),
    StructField("voltage", DoubleType()),
    StructField("intensity", DoubleType()),
    StructField("is_anomaly", LongType())
])

# Extraction des mesures depuis raw_json
df = bronze.withColumn(
    "mesure",
    from_json(col("raw_json"), schema)
).select(
    "topic", "partition", "offset", "kafka_timestamp",
    "mesure.*"
)

# Conversion de la date
df = df.withColumn(
    "event_time",
    to_timestamp(col("timestamp"), "d/M/yyyy HH:mm:ss")
)

# Identification des groupes conflictuels
groupes = (
    df.filter(col("event_time").isNotNull())
    .groupBy("meter_id", "event_time")
    .agg(
       count("*").alias("nb_messages"),
       countDistinct("offset").alias("nb_offsets"),
       countDistinct(
         struct(
            "quartier",
            "active_power",
            "voltage",
            "intensity",
            "is_anomaly"
        )
    ).alias("nb_variantes"),
    collect_list(
        struct(
            "active_power",
            "voltage",
            "intensity",
            "is_anomaly",
            "offset"
        )
    ).alias("mesures")
)
    .filter(col("nb_variantes") > 1)
    .orderBy(desc("nb_variantes"))
)

print("\n===== EXEMPLES DE CONFLITS =====")

groupes.select(
    "meter_id",
    "event_time",
    "nb_messages",
    "nb_offsets",
    "nb_variantes",
    "mesures"
).show(5, truncate=False)
spark.stop()