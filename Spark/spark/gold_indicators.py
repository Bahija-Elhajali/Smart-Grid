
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
    to_timestamp,
    date_trunc
)

# ==================================================
# 1. CONFIGURATION DU PROJET
# ==================================================

PROJECT_DIR = Path(__file__).resolve().parents[2]
DATA_LAKE_DIR = PROJECT_DIR / "data-lake"

sys.path.insert(0, str(DATA_LAKE_DIR))

from config import (
    SILVER_PATH,
    GOLD_PATH,
    configure_s3a
)

# Adapter si Silver utilise un autre chemin
SILVER_INPUT = SILVER_PATH.rstrip("/") + "/mesures/"

GOLD_BASE = GOLD_PATH.rstrip("/") + "/"

# ==================================================
# 2. INITIALISATION SPARK
# ==================================================

spark = (
    SparkSession.builder
    .appName("SmartGrid-Gold-Indicators")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    configure_s3a(spark)

    # ==================================================
    # 3. LECTURE DES DONNEES SILVER
    # ==================================================

    print("\n===== CHARGEMENT SILVER =====")
    print("Source :", SILVER_INPUT)

    df = spark.read.parquet(SILVER_INPUT)

    df.printSchema()

    required_columns = [
        "meter_id",
        "quartier",
        "timestamp",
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
            f"Colonnes manquantes dans Silver : {missing}"
        )

    # ==================================================
    # 4. PREPARATION DES DONNEES
    # ==================================================

    df_clean = (
        df
        .withColumn(
            "event_time",
            to_timestamp(col("timestamp"))
        )
        .withColumn(
            "active_power",
            col("active_power").cast("double")
        )
        .withColumn(
            "voltage",
            col("voltage").cast("double")
        )
        .withColumn(
            "intensity",
            col("intensity").cast("double")
        )
        .dropna(
            subset=[
                "meter_id",
                "quartier",
                "event_time",
                "active_power",
                "voltage",
                "intensity"
            ]
        )
        .filter(col("active_power") >= 0)
    )

    print("\nNombre de mesures valides :")
    print(df_clean.count())

    # ==================================================
    # 5. INDICATEURS PAR QUARTIER
    # ==================================================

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

        spark_sum(
            when(
                col("is_anomaly") == True, 1
            ).otherwise(0)
        ).alias("nombre_anomalies")
    )

    print("\n===== INDICATEURS PAR QUARTIER =====")
    quartier_df.show(truncate=False)

    # ==================================================
    # 6. INDICATEURS PAR COMPTEUR
    # ==================================================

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

        spark_sum(
            when(
                col("is_anomaly") == True, 1
            ).otherwise(0)
        ).alias("nombre_anomalies")
    )

    print("\n===== INDICATEURS PAR COMPTEUR =====")
    compteur_df.show(truncate=False)

    # ==================================================
    # 7. STATISTIQUES TEMPORELLES
    # ==================================================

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

    # ==================================================
    # 8. ANOMALIES SIMULEES
    # ==================================================

    anomalies_df = (
        df_clean
        .filter(col("is_anomaly") == True)
        .select(
            "meter_id",
            "quartier",
            "event_time",
            "active_power",
            "voltage",
            "intensity",
            "is_anomaly"
        )
    )

    print("\n===== ANOMALIES DETECTEES DANS LES DONNEES =====")
    anomalies_df.show(20, truncate=False)

    # ==================================================
    # 9. ENREGISTREMENT GOLD
    # ==================================================

    print("\n===== ENREGISTREMENT GOLD =====")

    outputs = {
        "consommation_quartier": quartier_df,
        "consommation_compteur": compteur_df,
        "statistiques_temps": temps_df,
        "anomalies": anomalies_df
    }

    for folder, result_df in outputs.items():

        destination = GOLD_BASE + folder + "/"

        print("Ecriture :", destination)

        (
            result_df.write
            .mode("overwrite")
            .format("parquet")
            .save(destination)
        )

        print("OK :", folder)

    print("\nGOLD_INDICATORS_OK")
    print("Destination :", GOLD_BASE)

finally:
    spark.stop()
