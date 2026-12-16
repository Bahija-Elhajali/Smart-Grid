
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    avg,
    max as spark_max,
    min as spark_min,
    count,
    countDistinct,
    sum as spark_sum,
    round as spark_round,
    when,
    date_trunc
)

# 1. Configuration du projet
PROJECT_DIR = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(PROJECT_DIR / "data-lake"))

from config import (
    BUCKET,
    SILVER_V2_PATH,
    configure_s3a
)

GOLD_BASE = f"s3a://{BUCKET}/gold/spark_indicators_v2"

# Protection contre les ecritures accidentelles
ALLOW_WRITE = (
    os.getenv("ALLOW_SPARK_GOLD_WRITE", "false").lower()
    == "true"
)

# 2. Initialisation Spark
spark = (
    SparkSession.builder
    .appName("SmartGrid-Gold-Indicators")
    .master("local[*]")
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

    # 3. Lecture Silver V2
    print("\n===== CHARGEMENT SILVER V2 =====")
    print("Source :", SILVER_V2_PATH)

    df = (
        spark.read
        .format("hudi")
        .option("hoodie.datasource.query.type", "snapshot")
        .load(SILVER_V2_PATH)
    )

    required_columns = [
        "meter_id",
        "quartier",
        "event_time",
        "active_power",
        "voltage",
        "intensity",
        "is_anomaly"
    ]

    missing = [
        name for name in required_columns
        if name not in df.columns
    ]

    if missing:
        raise ValueError(
            f"Colonnes manquantes : {missing}"
        )

    df_clean = df.select(*required_columns).cache()

    total = df_clean.count()

    print("SILVER_COUNT =", total)

    if total == 0:
        raise RuntimeError("Silver V2 est vide.")

    anomaly_count = spark_sum(
        when(col("is_anomaly").cast("int") == 1, 1)
        .otherwise(0)
    ).alias("nombre_anomalies")

    # 4. Indicateurs par quartier
    quartier_df = df_clean.groupBy("quartier").agg(
        count("*").alias("nombre_mesures"),

        countDistinct("meter_id").alias(
            "nombre_compteurs"
        ),

        spark_round(
            avg("active_power"), 3
        ).alias("puissance_moyenne_kw"),

        spark_round(
            spark_max("active_power"), 3
        ).alias("puissance_max_kw"),

        spark_round(
            spark_min("active_power"), 3
        ).alias("puissance_min_kw"),

        spark_round(
            avg("voltage"), 2
        ).alias("tension_moyenne_v"),

        anomaly_count
    )

    print("\n===== INDICATEURS PAR QUARTIER =====")
    quartier_df.show(truncate=False)

    # 5. Indicateurs par compteur
    compteur_df = df_clean.groupBy(
        "meter_id", "quartier"
    ).agg(
        count("*").alias("nombre_mesures"),

        spark_round(
            avg("active_power"), 3
        ).alias("puissance_moyenne_kw"),

        spark_round(
            spark_max("active_power"), 3
        ).alias("puissance_max_kw"),

        spark_round(
            avg("voltage"), 2
        ).alias("tension_moyenne_v"),

        spark_round(
            avg("intensity"), 2
        ).alias("intensite_moyenne_a"),

        anomaly_count
    )

    print("\n===== INDICATEURS PAR COMPTEUR =====")
    compteur_df.show(truncate=False)

    # 6. Statistiques temporelles
    temps_df = (
        df_clean
        .withColumn(
            "heure",
            date_trunc("hour", col("event_time"))
        )
        .groupBy("quartier", "heure")
        .agg(
            count("*").alias("nombre_mesures"),

            spark_round(
                avg("active_power"), 3
            ).alias("puissance_moyenne_kw"),

            spark_round(
                spark_max("active_power"), 3
            ).alias("puissance_max_kw")
        )
        .orderBy("heure", "quartier")
    )

    print("\n===== STATISTIQUES TEMPORELLES =====")
    temps_df.show(20, truncate=False)

    # 7. Anomalies simulees
    anomalies_df = df_clean.filter(
        col("is_anomaly").cast("int") == 1
    )

    print("\n===== ANOMALIES SIMULEES =====")
    anomalies_df.show(20, truncate=False)

    # 8. Preparation des sorties
    outputs = {
        "consommation_quartier": quartier_df,
        "consommation_compteur": compteur_df,
        "statistiques_temps": temps_df,
        "anomalies": anomalies_df
    }

    print("\n===== VERIFICATION DES INDICATEURS =====")

    for folder, result_df in outputs.items():
        expected_count = result_df.count()
        destination = f"{GOLD_BASE}/{folder}"

        print(folder, "COUNT =", expected_count)

        if ALLOW_WRITE:
            result_df.write.mode("overwrite").parquet(
                destination
            )

            actual_count = spark.read.parquet(
                destination
            ).count()

            if actual_count != expected_count:
                raise RuntimeError(
                    f"Verification echouee : {folder}"
                )

            print("WRITE_VERIFIED :", destination)

        else:
            print("DRY_RUN :", destination)

    df_clean.unpersist()

    if ALLOW_WRITE:
        print("\nGOLD_INDICATORS_OK")
    else:
        print("\nGOLD_INDICATORS_DRY_RUN_OK")

finally:
    spark.stop()
