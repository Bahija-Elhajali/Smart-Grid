
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    sum as spark_sum,
    countDistinct,
    round as spark_round
)

sys.path.insert(
    0, str(Path(__file__).resolve().parents[1])
)

from config import (
    configure_s3a,
    BUCKET,
    SILVER_V2_PATH,
    GOLD_V2_PATH
)

spark = (
    SparkSession.builder
    .appName("SmartGrid-Verify-Gold-Final")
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
    print("SMART GRID - GOLD HUDI VERIFICATION")
    print("=" * 60)

    print("BUCKET =", BUCKET)
    print("PATH =", GOLD_V2_PATH)

    silver = (
        spark.read.format("hudi")
        .option("hoodie.datasource.query.type", "snapshot")
        .load(SILVER_V2_PATH)
    )

    gold = (
        spark.read.format("hudi")
        .option("hoodie.datasource.query.type", "snapshot")
        .load(GOLD_V2_PATH)
        .cache()
    )

    silver_count = silver.count()

    silver_anomalies = silver.filter(
        col("is_anomaly") == 1
    ).count()

    gold_count = gold.count()

    unique_keys = gold.select(
        "record_key"
    ).distinct().count()

    totals = gold.agg(
        spark_sum("nombre_mesures")
        .alias("total_mesures"),

        spark_sum("nombre_anomalies")
        .alias("total_anomalies"),

        countDistinct("quartier")
        .alias("quartiers"),

        countDistinct("date")
        .alias("jours")
    ).first()

    print("\n========== GOLD STATISTICS ==========")

    print("GOLD_COUNT =", gold_count)
    print("UNIQUE_KEYS =", unique_keys)
    print("DUPLICATE_KEYS =", gold_count - unique_keys)
    print("TOTAL_MEASURES =", totals.total_mesures)
    print("TOTAL_ANOMALIES =", totals.total_anomalies)
    print("QUARTIERS_COUNT =", totals.quartiers)
    print("DAYS_COUNT =", totals.jours)

    print("\n========== QUARTIERS SUMMARY ==========")

    gold.groupBy("quartier").agg(
        spark_sum("nombre_mesures")
        .alias("total_mesures"),

        spark_sum("nombre_anomalies")
        .alias("total_anomalies"),

        spark_round(
            spark_sum(
                col("puissance_moyenne")
                * col("nombre_mesures")
            )
            / spark_sum("nombre_mesures"),
            3
        ).alias("puissance_moyenne_kw")

    ).orderBy("quartier").show()

    print("\n========== HUDI COMMITS ==========")

    gold.groupBy(
        "_hoodie_commit_time"
    ).count().show(truncate=False)

    assert gold_count == 24
    assert unique_keys == gold_count
    assert totals.total_mesures == silver_count == 5000
    assert totals.total_anomalies == silver_anomalies == 211
    assert totals.quartiers == 4
    assert totals.jours == 6

    print("GOLD_DATA_BALANCE_OK")
    print("GOLD_VERIFICATION_OK")

finally:

    spark.stop()
