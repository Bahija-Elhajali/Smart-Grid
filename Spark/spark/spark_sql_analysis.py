
import sys
from pathlib import Path

from pyspark.sql import SparkSession

PROJECT_DIR = Path(__file__).resolve().parents[2]
DATA_LAKE_DIR = PROJECT_DIR / "data-lake"

sys.path.insert(0, str(DATA_LAKE_DIR))

from config import SILVER_PATH, configure_s3a


# 1. Initialiser Spark
spark = (
    SparkSession.builder
    .appName("SmartGrid-Spark-SQL")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 2. Configurer S3A
configure_s3a(spark)

# 3. Lire les données Silver
df = spark.read.parquet(SILVER_PATH + "mesures/")

# 4. Créer une vue SQL temporaire
df.createOrReplaceTempView("mesures")

# 5. Analyse générale
print("\n===== ANALYSE GENERALE =====")

spark.sql("""
    SELECT
        COUNT(*) AS nombre_mesures,
        ROUND(AVG(active_power), 3) AS puissance_moyenne,
        ROUND(MAX(active_power), 3) AS puissance_max,
        ROUND(MIN(active_power), 3) AS puissance_min,
        ROUND(AVG(voltage), 2) AS tension_moyenne
    FROM mesures
""").show()

# 6. Analyse par quartier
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
""").show()

# 7. Analyse par compteur
print("\n===== ANALYSE PAR COMPTEUR =====")

spark.sql("""
    SELECT
        meter_id,
        COUNT(*) AS nombre_mesures,
        ROUND(AVG(active_power), 3) AS puissance_moyenne
    FROM mesures
    GROUP BY meter_id
    ORDER BY puissance_moyenne DESC
""").show()

# 8. Nombre d'anomalies simulées
print("\n===== ANOMALIES SIMULEES =====")

spark.sql("""
    SELECT
        is_anomaly,
        COUNT(*) AS nombre
    FROM mesures
    GROUP BY is_anomaly
""").show()

print("\nSPARK_SQL_ANALYSIS_OK")

spark.stop()
