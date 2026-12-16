
import sys
import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array

# ============================================================
# 1. CONFIGURATION
# ============================================================

PROJECT_DIR = Path(__file__).resolve().parents[1]

sys.path.insert(
    0, str(PROJECT_DIR / "data-lake")
)

from config import (
    SILVER_V2_PATH,
    BUCKET,
    configure_s3a
)

MODEL_PATH = (
    f"s3a://{BUCKET}/models/"
    "smartgrid_anomaly_random_forest"
)

OUTPUT_PATH = (
    f"s3a://{BUCKET}/ml/predictions/"
    "anomaly_detection"
)

FEATURES = [
    "active_power",
    "voltage",
    "intensity"
]

ALLOW_WRITE = os.getenv(
    "ALLOW_ML_PREDICTIONS_WRITE", "false"
).lower() == "true"

# ============================================================
# 2. SESSION SPARK
# ============================================================

spark = (
    SparkSession.builder
    .appName("SmartGrid-Anomaly-Prediction")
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
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:

    configure_s3a(spark)

    print("=" * 60)
    print("SMART GRID - ANOMALY PREDICTION")
    print("=" * 60)

    print("BUCKET =", BUCKET)
    print("MODEL_PATH =", MODEL_PATH)
    print("SOURCE =", SILVER_V2_PATH)

    # ========================================================
    # 3. CHARGEMENT DU MODELE
    # ========================================================

    model = PipelineModel.load(MODEL_PATH)

    print("MODEL_LOADED_OK")

    # ========================================================
    # 4. LECTURE SILVER HUDI
    # ========================================================

    df = (
        spark.read
        .format("hudi")
        .option("hoodie.datasource.query.type", "snapshot")
        .load(SILVER_V2_PATH)
    )

    required = [
        "record_key",
        "meter_id",
        "quartier",
        "event_time",
        "timestamp",
        "revision",
        "is_anomaly"
    ] + FEATURES

    missing = [
        name for name in required
        if name not in df.columns
    ]

    if missing:
        raise ValueError(f"Missing columns: {missing}")

    df = df.select(*required)

    source_count = df.count()

    print("SILVER_COUNT =", source_count)

    # ========================================================
    # 5. PREPARATION DES FEATURES
    # ========================================================

    for name in FEATURES:

        df = df.withColumn(
            name,
            F.col(name).cast("double")
        )

        df = df.filter(
            F.col(name).isNotNull()
            & ~F.isnan(F.col(name))
            & (F.abs(F.col(name)) != float("inf"))
        )

    df = df.cache()

    valid_count = df.count()

    print("VALID_COUNT =", valid_count)

    if valid_count == 0:
        raise RuntimeError("No valid measurements")

    # ========================================================
    # 6. PREDICTIONS RANDOM FOREST
    # ========================================================

    predictions = model.transform(df)

    result = (
        predictions
        .withColumn(
            "anomaly_probability",
            vector_to_array(F.col("probability"))[1]
        )
        .withColumn(
            "predicted_anomaly",
            F.col("prediction").cast("int")
        )
        .withColumn(
            "anomaly_status",
            F.when(
                F.col("predicted_anomaly") == 1,
                "ANOMALY"
            ).otherwise("NORMAL")
        )
        .withColumn(
            "prediction_time",
            F.current_timestamp()
        )
        .drop(
            "features",
            "rawPrediction",
            "probability",
            "prediction"
        )
        .cache()
    )

    # ========================================================
    # 7. VERIFICATION DES PREDICTIONS
    # ========================================================

    total = result.count()

    unique_keys = (
        result.select("record_key")
        .distinct()
        .count()
    )

    invalid_predictions = result.filter(
        F.col("anomaly_probability").isNull()
        | F.isnan(F.col("anomaly_probability"))
        | (F.col("anomaly_probability") < 0)
        | (F.col("anomaly_probability") > 1)
        | F.col("predicted_anomaly").isNull()
        | ~F.col("predicted_anomaly").isin(0, 1)
    ).count()

    if total != valid_count:
        raise RuntimeError("Prediction count mismatch")

    if unique_keys != total:
        raise RuntimeError("Duplicate predictions")

    if invalid_predictions != 0:
        raise RuntimeError("Invalid predictions")

    print("PREDICTIONS_VALIDATED")

    anomalies = result.filter(
        F.col("predicted_anomaly") == 1
    ).count()

    normal = total - anomalies

    # ========================================================
    # 8. STATISTIQUES
    # ========================================================

    print("\n===== DETECTION SUMMARY =====")

    print("TOTAL_PREDICTIONS =", total)
    print("PREDICTED_NORMAL =", normal)
    print("PREDICTED_ANOMALIES =", anomalies)

    print(
        "PREDICTED_ANOMALY_RATE =",
        round(100.0 * anomalies / total, 2)
    )

    print("\n===== PREDICTIONS BY QUARTIER =====")

    result.groupBy("quartier").agg(
        F.count("*").alias("total_mesures"),
        F.sum("predicted_anomaly").alias(
            "anomalies_detectees"
        ),
        F.round(
            F.avg("anomaly_probability"), 4
        ).alias("probabilite_moyenne")
    ).orderBy("quartier").show(truncate=False)

    print("\n===== TOP DETECTED ANOMALIES =====")

    result.filter(
        F.col("predicted_anomaly") == 1
    ).select(
        "meter_id",
        "quartier",
        "event_time",
        "active_power",
        "is_anomaly",
        "predicted_anomaly",
        "anomaly_probability",
        "anomaly_status"
    ).orderBy(
        F.col("anomaly_probability").desc()
    ).show(20, truncate=False)

    # ========================================================
    # 9. SAUVEGARDE PARQUET
    # ========================================================

    if ALLOW_WRITE:

        result.write.mode(
            "overwrite"
        ).parquet(OUTPUT_PATH)

        print("PREDICTIONS_SAVED =", OUTPUT_PATH)

        verified = spark.read.parquet(OUTPUT_PATH)

        verified_count = verified.count()

        verified_anomalies = verified.filter(
            F.col("predicted_anomaly") == 1
        ).count()

        if verified_count != total:
            raise RuntimeError("Saved count mismatch")

        if verified_anomalies != anomalies:
            raise RuntimeError("Saved anomaly count mismatch")

        print("VERIFIED_COUNT =", verified_count)
        print("PREDICTIONS_WRITE_VERIFIED")
        print("MLLIB_PREDICTION_OK")

    else:

        print("WRITE_DISABLED")
        print("MLLIB_PREDICTION_DRY_RUN_OK")

    result.unpersist()
    df.unpersist()

finally:

    spark.stop()
