import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "data-lake"))

from config import configure_s3a, BUCKET, SILVER_V2_PATH

spark = (
    SparkSession.builder
    .appName("SmartGrid-Demonstration-Deduplication")
    .config(
        "spark.serializer",
        "org.apache.spark.serializer.KryoSerializer"
    )
    .config(
        "spark.sql.extensions",
        "org.apache.spark.sql.hudi.HoodieSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.hudi.catalog.HoodieCatalog"
    )
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    configure_s3a(spark)

    print("\n" + "=" * 70)
    print("SMART GRID - DEDUPLICATION DEMONSTRATION")
    print("=" * 70)

    bronze = spark.read.json(
        f"s3a://{BUCKET}/bronze/releves/"
    ).cache()

    silver = spark.read.format("hudi").load(
        SILVER_V2_PATH
    ).cache()

    # 1. Identify duplicate payloads
    duplicates = (
        bronze.groupBy("raw_json")
        .count()
        .filter(F.col("count") > 1)
    )

    print("\n[1] BRONZE - DUPLICATE PAYLOADS")

    duplicates.show(truncate=False)

    # 2. Display original Kafka metadata
    print("\n[2] BRONZE - KAFKA OFFSETS")

    duplicate_rows = bronze.join(
        duplicates.select("raw_json"),
        on="raw_json",
        how="inner"
    )

    duplicate_rows.select(
        "topic",
        "partition",
        "offset",
        "raw_json"
    ).orderBy("partition", "offset").show(
        truncate=False
    )

    # 3. Extract business identifiers
    keys = duplicates.select(
        F.get_json_object(
            "raw_json", "$.meter_id"
        ).alias("meter_id"),
        F.to_timestamp(
            F.get_json_object(
                "raw_json", "$.timestamp"
            ),
            "dd/MM/yyyy HH:mm:ss"
        ).alias("event_time")
    ).distinct()

    # 4. Verify corresponding Silver records
    print("\n[3] SILVER HUDI - UNIQUE RECORD")

    silver_cases = silver.join(
        keys,
        on=["meter_id", "event_time"],
        how="inner"
    )

    silver_cases.select(
        "record_key",
        "meter_id",
        "quartier",
        "event_time",
        "active_power",
        "revision",
        "is_anomaly"
    ).show(truncate=False)

    # 5. Validate global counts
    bronze_count = bronze.count()

    unique_count = bronze.select(
        "raw_json"
    ).distinct().count()

    silver_count = silver.count()

    silver_unique = silver.select(
        "record_key"
    ).distinct().count()

    print("\n[4] FINAL VALIDATION")

    print("BRONZE_RECORDS =", bronze_count)
    print("BRONZE_UNIQUE =", unique_count)
    print("DUPLICATES =", bronze_count - unique_count)
    print("SILVER_RECORDS =", silver_count)
    print("SILVER_UNIQUE_KEYS =", silver_unique)

    assert bronze_count == 5001
    assert unique_count == 5000
    assert duplicate_rows.count() == 2
    assert keys.count() == 1
    assert silver_cases.count() == 1
    assert silver_count == 5000
    assert silver_unique == 5000

    print("\nDEDUPLICATION_VALIDATION_SUCCESS")

finally:
    spark.stop()