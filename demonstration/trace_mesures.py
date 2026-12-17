import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "data-lake"))

from config import configure_s3a, BUCKET, SILVER_V2_PATH

spark = (
    SparkSession.builder
    .appName("SmartGrid-Demonstration-Traceability")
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
configure_s3a(spark)

METER = "M002"

DATES = [
    "2006-12-16 17:54:00",
    "2006-12-21 08:24:00"
]

def select_cases(df):
    return df.filter(
        (F.col("meter_id") == METER)
        & (
            F.date_format(
                F.col("event_time"),
                "yyyy-MM-dd HH:mm:ss"
            ).isin(DATES)
        )
    ).orderBy("event_time")

try:
    print("\n" + "=" * 70)
    print("SMART GRID - DATA TRACEABILITY")
    print("=" * 70)

    # 1. Bronze
    print("\n[1] BRONZE - RAW DATA")

    bronze = spark.read.json(
        f"s3a://{BUCKET}/bronze/releves/"
    )

    bronze.filter(
        F.get_json_object(
            F.col("raw_json"), "$.meter_id"
        ) == METER
    ).filter(
        F.col("raw_json").rlike(
            r"(2006-12-16[T ]17:54|"
            r"2006-12-21[T ]08:24|"
            r"16/12/2006 17:54|"
            r"21/12/2006 08:24)"
        )
    ).select(
        "partition", "offset", "raw_json"
    ).show(20, truncate=False)

    # 2. Silver
    print("\n[2] SILVER HUDI - VALIDATED DATA")

    silver = spark.read.format("hudi").load(
        SILVER_V2_PATH
    )

    silver_cases = select_cases(silver)

    silver_cases.select(
        "meter_id",
        "quartier",
        "event_time",
        "active_power",
        "voltage",
        "intensity",
        "revision",
        "is_anomaly"
    ).show(truncate=False)

    # 3. Machine Learning
    print("\n[3] RANDOM FOREST - PREDICTIONS")

    predictions = spark.read.parquet(
        f"s3a://{BUCKET}/ml/predictions/anomaly_detection"
    )

    prediction_cases = select_cases(predictions)

    prediction_cases.select(
        "meter_id",
        "event_time",
        "is_anomaly",
        "predicted_anomaly",
        "anomaly_probability",
        "anomaly_status"
    ).show(truncate=False)

    # 4. Validation
    print("\n[4] TRACEABILITY VALIDATION")

    assert silver_cases.count() == 2
    assert prediction_cases.count() == 2

    errors = prediction_cases.filter(
        F.col("is_anomaly") != F.col("predicted_anomaly")
    ).count()

    assert errors == 0, "Prediction mismatch"

    print("SILVER AND ML VALIDATION: SUCCESS")

finally:
    spark.stop()