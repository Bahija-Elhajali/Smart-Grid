
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

sys.path.insert(
    0, str(Path(__file__).resolve().parents[1])
)

from config import (
    configure_s3a,
    BUCKET,
    SILVER_V2_PATH
)

spark = (
    SparkSession.builder
    .appName("SmartGrid-Verify-Silver-Final")
    .master("local[2]")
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

spark.sparkContext.setLogLevel("WARN")

try:

    configure_s3a(spark)

    print("=" * 60)
    print("SMART GRID - SILVER HUDI VERIFICATION")
    print("=" * 60)

    print("BUCKET =", BUCKET)
    print("PATH =", SILVER_V2_PATH)

    df = (
        spark.read
        .format("hudi")
        .option(
            "hoodie.datasource.query.type",
            "snapshot"
        )
        .load(SILVER_V2_PATH)
        .cache()
    )

    total = df.count()

    unique_keys = (
        df.select("record_key")
        .distinct()
        .count()
    )

    meters = (
        df.select("meter_id")
        .distinct()
        .count()
    )

    quartiers = (
        df.select("quartier")
        .distinct()
        .count()
    )

    anomalies = df.filter(
        col("is_anomaly") == 1
    ).count()

    normal = df.filter(
        col("is_anomaly") == 0
    ).count()

    print("\n========== STATISTICS ==========")

    print("SILVER_COUNT =", total)
    print("UNIQUE_KEYS =", unique_keys)
    print("DUPLICATE_KEYS =", total - unique_keys)
    print("METERS_COUNT =", meters)
    print("QUARTIERS_COUNT =", quartiers)
    print("NORMAL_COUNT =", normal)
    print("ANOMALY_COUNT =", anomalies)

    print("\n========== QUARTIERS ==========")

    df.groupBy("quartier").count().orderBy(
        "quartier"
    ).show()

    print("\n========== REVISIONS ==========")

    df.groupBy("revision").count().show()

    print("\n========== HUDI COMMITS ==========")

    df.groupBy(
        "_hoodie_commit_time"
    ).count().show(truncate=False)

    print("\n========== HUDI METADATA ==========")

    df.select(
        "_hoodie_commit_time",
        "_hoodie_record_key",
        "_hoodie_file_name",
        "revision"
    ).show(5, truncate=False)

    assert total == 5000
    assert unique_keys == 5000
    assert meters == 20
    assert quartiers == 4
    assert normal == 4789
    assert anomalies == 211

    print("\nSILVER_VERIFICATION_OK")

finally:

    spark.stop()
