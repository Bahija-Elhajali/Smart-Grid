
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, avg, max, min, count, round
)

# 1. Importer la configuration Data Lake
PROJECT_DIR = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(PROJECT_DIR / "data-lake"))

from config import SILVER_V2_PATH, configure_s3a

print("CONFIG_IMPORT_OK")

# 2. Initialisation Spark
spark = (
    SparkSession.builder
    .appName("SmartGrid-DataFrames-Analysis")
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

print("SPARK_SESSION_OK")

try:
    # 3. Configuration SILO / S3A
    configure_s3a(spark)

    print("S3A_CONFIGURATION_OK")

    # 4. Verification du chemin Silver V2
    conf = spark.sparkContext._jsc.hadoopConfiguration()

    path = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(
        SILVER_V2_PATH
    )

    fs = path.getFileSystem(conf)

    if not fs.exists(path):
        raise RuntimeError(
            "Silver V2 introuvable : " + SILVER_V2_PATH
        )

    print("MINIO_CONNECTION_OK")
    print("Silver V2 :", SILVER_V2_PATH)

    # 5. Lecture de la table Apache Hudi
    df = (
        spark.read
        .format("hudi")
        .option("hoodie.datasource.query.type", "snapshot")
        .load(SILVER_V2_PATH)
    )

    print("\n===== STRUCTURE DES DONNEES =====")
    df.printSchema()

    print("\n===== PREMIERES MESURES =====")
    df.show(10, truncate=False)

    # 6. Verification des colonnes
    required_columns = [
        "meter_id",
        "revision",
        "quartier",
        "timestamp",
        "active_power",
        "voltage",
        "intensity",
        "is_anomaly"
    ]

    missing = [
        c for c in required_columns
        if c not in df.columns
    ]

    if missing:
        raise RuntimeError(
            "Colonnes manquantes : " + str(missing)
        )

    # 7. Selection des donnees metier
    # Silver V2 contient deja les donnees nettoyees.
    df_clean = df.select(*required_columns).cache()

    total = df_clean.count()

    print("SILVER_COUNT =", total)

    if total == 0:
        raise RuntimeError("La table Silver V2 est vide.")

    # 8. Statistiques generales
    print("\n===== STATISTIQUES GENERALES =====")

    df_clean.select(
        count("*").alias("nombre_mesures"),
        round(avg("active_power"), 3).alias("puissance_moyenne"),
        round(max("active_power"), 3).alias("puissance_max"),
        round(min("active_power"), 3).alias("puissance_min"),
        round(avg("voltage"), 2).alias("tension_moyenne"),
        round(avg("intensity"), 2).alias("intensite_moyenne")
    ).show(truncate=False)

    # 9. Analyse par quartier
    print("\n===== ANALYSE PAR QUARTIER =====")

    df_clean.groupBy("quartier").agg(
        count("*").alias("nombre_mesures"),
        round(avg("active_power"), 3).alias("puissance_moyenne"),
        round(max("active_power"), 3).alias("puissance_max")
    ).orderBy(
        col("puissance_moyenne").desc()
    ).show(truncate=False)

    # 10. Analyse par compteur
    print("\n===== ANALYSE PAR COMPTEUR =====")

    df_clean.groupBy("meter_id").agg(
        count("*").alias("nombre_mesures"),
        round(avg("active_power"), 3).alias("puissance_moyenne")
    ).orderBy(
        col("puissance_moyenne").desc()
    ).show(truncate=False)

    # 11. Analyse des anomalies
    print("\n===== ANOMALIES =====")

    df_clean.groupBy("is_anomaly").count().show()

    df_clean.unpersist()

    print("\nDATAFRAMES_ANALYSIS_OK")

finally:
    spark.stop()
