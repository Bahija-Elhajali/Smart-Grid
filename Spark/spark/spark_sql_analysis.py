
import sys
from pathlib import Path

from pyspark.sql import SparkSession

# 1. Configuration du projet
PROJECT_DIR = Path(__file__).resolve().parents[2]
DATA_LAKE_DIR = PROJECT_DIR / "data-lake"

sys.path.insert(0, str(DATA_LAKE_DIR))

from config import SILVER_V2_PATH, configure_s3a

# 2. Initialisation Spark
spark = (
    SparkSession.builder
    .appName("SmartGrid-Spark-SQL")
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
    # 3. Configuration SILO
    configure_s3a(spark)

    # 4. Lecture de Silver V2
    df = (
        spark.read
        .format("hudi")
        .option("hoodie.datasource.query.type", "snapshot")
        .load(SILVER_V2_PATH)
    )

    total = df.count()

    print("SILVER_COUNT =", total)

    if total == 0:
        raise RuntimeError("Silver V2 est vide.")

    # 5. Creation de la vue SQL temporaire
    df.createOrReplaceTempView("mesures")

    print("SQL_VIEW_CREATED")

    # 6. Analyse generale
    print("\n===== ANALYSE GENERALE =====")

    spark.sql("""
        SELECT
            COUNT(*) AS nombre_mesures,
            ROUND(AVG(active_power), 3) AS puissance_moyenne,
            ROUND(MAX(active_power), 3) AS puissance_max,
            ROUND(MIN(active_power), 3) AS puissance_min,
            ROUND(AVG(voltage), 2) AS tension_moyenne
        FROM mesures
    """).show(truncate=False)

    # 7. Analyse par quartier
    print("\n===== CONSOMMATION PAR QUARTIER =====")

    spark.sql("""
        SELECT
            quartier,
            COUNT(*) AS nombre_mesures,
            ROUND(AVG(active_power), 3) AS puissance_moyenne,
            ROUND(MAX(active_power), 3) AS puissance_max
        FROM mesures
        GROUP BY quartier
        ORDER BY puissance_moyenne DESC
    """).show(truncate=False)

    # 8. Analyse par compteur
    print("\n===== ANALYSE PAR COMPTEUR =====")

    spark.sql("""
        SELECT
            meter_id,
            COUNT(*) AS nombre_mesures,
            ROUND(AVG(active_power), 3) AS puissance_moyenne
        FROM mesures
        GROUP BY meter_id
        ORDER BY puissance_moyenne DESC
    """).show(truncate=False)

    # 9. Analyse des anomalies
    print("\n===== ANOMALIES SIMULEES =====")

    spark.sql("""
        SELECT
            is_anomaly,
            COUNT(*) AS nombre
        FROM mesures
        GROUP BY is_anomaly
    """).show(truncate=False)

    print("\nSPARK_SQL_ANALYSIS_OK")

finally:
    spark.stop()
