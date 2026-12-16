
import sys
from pathlib import Path

from pyspark.sql import SparkSession

# ============================================================
# 1. CONFIGURATION DATA LAKE
# ============================================================

PROJECT_DIR = Path(__file__).resolve().parents[1]

sys.path.insert(
    0, str(PROJECT_DIR / "data-lake")
)

from config import (
    configure_s3a,
    BUCKET,
    GOLD_V2_PATH
)

# ============================================================
# 2. SESSION SPARK ET HUDI
# ============================================================

spark = (
    SparkSession.builder
    .appName("SmartGrid-Spark-SQL-Gold")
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
    print("SMART GRID - SPARK SQL GOLD ANALYSIS")
    print("=" * 60)

    print("BUCKET =", BUCKET)
    print("SOURCE =", GOLD_V2_PATH)

    # ========================================================
    # 3. LECTURE GOLD HUDI
    # ========================================================

    gold_df = (
        spark.read
        .format("hudi")
        .option(
            "hoodie.datasource.query.type",
            "snapshot"
        )
        .load(GOLD_V2_PATH)
        .cache()
    )

    total = gold_df.count()

    if total == 0:
        raise RuntimeError("La table Gold est vide.")

    print("GOLD_COUNT =", total)

    # ========================================================
    # 4. CREATION DE LA VUE SQL
    # ========================================================

    gold_df.createOrReplaceTempView("consommation")

    print("SQL_VIEW_CREATED")

    # ========================================================
    # 5. STATISTIQUES GENERALES
    # ========================================================

    print("\n=== STATISTIQUES GENERALES ===")

    spark.sql("""
        SELECT
            SUM(nombre_mesures) AS total_mesures,
            COUNT(DISTINCT quartier) AS quartiers,
            COUNT(DISTINCT date) AS jours,
            ROUND(
                SUM(puissance_moyenne * nombre_mesures)
                / SUM(nombre_mesures), 3
            ) AS puissance_moyenne_kw,
            MAX(puissance_max) AS puissance_max_kw,
            SUM(nombre_anomalies) AS total_anomalies,
            ROUND(
                100.0 * SUM(nombre_anomalies)
                / SUM(nombre_mesures), 2
            ) AS taux_anomalies_pct
        FROM consommation
    """).show(truncate=False)

    # ========================================================
    # 6. ANALYSE PAR QUARTIER
    # ========================================================

    print("\n=== ANALYSE PAR QUARTIER ===")

    spark.sql("""
        SELECT
            quartier,
            SUM(nombre_mesures) AS total_mesures,
            ROUND(
                SUM(puissance_moyenne * nombre_mesures)
                / SUM(nombre_mesures), 3
            ) AS puissance_moyenne_kw,
            MAX(puissance_max) AS puissance_max_kw,
            MIN(puissance_min) AS puissance_min_kw,
            SUM(nombre_anomalies) AS total_anomalies,
            ROUND(
                100.0 * SUM(nombre_anomalies)
                / SUM(nombre_mesures), 2
            ) AS taux_anomalies_pct
        FROM consommation
        GROUP BY quartier
        ORDER BY quartier
    """).show(truncate=False)

    # ========================================================
    # 7. ANALYSE PAR DATE
    # ========================================================

    print("\n=== ANALYSE PAR DATE ===")

    spark.sql("""
        SELECT
            date,
            SUM(nombre_mesures) AS total_mesures,
            ROUND(
                SUM(puissance_moyenne * nombre_mesures)
                / SUM(nombre_mesures), 3
            ) AS puissance_moyenne_kw,
            MAX(puissance_max) AS puissance_max_kw,
            SUM(nombre_anomalies) AS total_anomalies
        FROM consommation
        GROUP BY date
        ORDER BY date
    """).show(50, truncate=False)

    # ========================================================
    # 8. TOP 10 DES PICS DE PUISSANCE
    # ========================================================

    print("\n=== TOP 10 DES PUISSANCES MAXIMALES ===")

    spark.sql("""
        SELECT
            quartier,
            date,
            puissance_max AS puissance_max_kw,
            nombre_anomalies
        FROM consommation
        ORDER BY puissance_max DESC
        LIMIT 10
    """).show(truncate=False)

    # ========================================================
    # 9. CLASSEMENT DES QUARTIERS
    # ========================================================

    print("\n=== CLASSEMENT DES QUARTIERS PAR ANOMALIES ===")

    spark.sql("""
        WITH statistiques AS (
            SELECT
                quartier,
                SUM(nombre_mesures) AS total_mesures,
                SUM(nombre_anomalies) AS total_anomalies,
                ROUND(
                    100.0 * SUM(nombre_anomalies)
                    / SUM(nombre_mesures), 2
                ) AS taux_anomalies_pct
            FROM consommation
            GROUP BY quartier
        )
        SELECT
            DENSE_RANK() OVER (
                ORDER BY taux_anomalies_pct DESC
            ) AS rang,
            *
        FROM statistiques
        ORDER BY rang, quartier
    """).show(truncate=False)

    print("\nSPARK_SQL_ANALYSIS_OK")

finally:

    spark.stop()
