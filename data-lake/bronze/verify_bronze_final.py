
import sys
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, get_json_object

sys.path.insert(
    0, str(Path(__file__).resolve().parents[1])
)

from config import configure_s3a, BUCKET

spark = (
    SparkSession.builder
    .appName("SmartGrid-Verify-Bronze")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    configure_s3a(spark)

    path = f"s3a://{BUCKET}/bronze/releves/"

    df = spark.read.json(path).cache()

    total = df.count()

    print("BUCKET =", BUCKET)
    print("BRONZE_COUNT =", total)

    print("=== Distribution par topic ===")
    df.groupBy("topic").count().show()

    print("=== Distribution par partition ===")
    df.groupBy("partition").count().orderBy(
        "partition"
    ).show()

    print("=== Exemples de mesures ===")
    df.select("raw_json").show(5, truncate=False)

    print("=== Distribution des anomalies ===")
    df.select(
        get_json_object(
            col("raw_json"), "$.is_anomaly"
        ).alias("is_anomaly")
    ).groupBy("is_anomaly").count().show()

    print("=== Mesures brutes distinctes ===")
    unique_count = df.select("raw_json").distinct().count()

    print("UNIQUE_PAYLOADS =", unique_count)
    print("DUPLICATES =", total - unique_count)

    if total == 5001 and unique_count == 5000:
        print("BRONZE_VERIFICATION_OK")
    else:
        print("BRONZE_COUNT_TO_CHECK")

finally:
    spark.stop()
