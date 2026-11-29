
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    avg,
    max,
    min,
    count,
    round
)

# Ajouter data-lake au chemin Python
PROJECT_DIR = Path(__file__).resolve().parents[2]

PROJECT_DIR = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(PROJECT_DIR))

# Importer la configuration
from config import SILVER_PATH, configure_s3a

print("CONFIG IMPORT SUCCESSFUL")


# =====================================================
# 1. CREATION DE SPARK SESSION
# =====================================================

spark = (
    SparkSession.builder
    .appName("SmartGrid-DataFrames-Analysis")
    .master("local[*]")
    .config(
        "spark.jars.packages",
        "org.apache.hadoop:hadoop-aws:3.5.0"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("\n===== SPARK SESSION CREATED =====")


# =====================================================
# 2. CONFIGURATION S3A / MINIO
# =====================================================

configure_s3a(spark)

# Recuperer la configuration Hadoop
# Vérifier S3A avec le ClassLoader de Spark
class_loader = (
    spark.sparkContext._jvm.Thread
    .currentThread()
    .getContextClassLoader()
)

s3a_class = class_loader.loadClass(
    "org.apache.hadoop.fs.s3a.S3AFileSystem"
)

print("S3A CLASS LOADED:", s3a_class.getName())

# =====================================================
# 3. VERIFICATION DE LA CONNEXION MINIO
# =====================================================
conf = spark.sparkContext._jsc.hadoopConfiguration()
path = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(
    SILVER_PATH
)

fs = path.getFileSystem(conf)

if fs.exists(path):
    print("MINIO CONNECTION SUCCESSFUL")
    print("Silver bucket exists")
else:
    raise RuntimeError(
        "Silver bucket not found: " + SILVER_PATH
    )


# =====================================================
# 4. CHARGEMENT DES DONNEES SILVER
# =====================================================

input_path = SILVER_PATH + "processed/"

print("\n===== LOADING SILVER DATA =====")

df = spark.read.parquet(input_path)

print("\n===== STRUCTURE DES DONNEES =====")
df.printSchema()

print("\n===== PREMIERES MESURES =====")
df.show(10, truncate=False)


# =====================================================
# 5. NETTOYAGE DES DONNEES
# =====================================================

print("\n===== DATA CLEANING =====")

df_clean = (
    df.dropna(
        subset=[
            "meter_id",
            "timestamp",
            "active_power",
            "voltage",
            "intensity"
        ]
    )
    .dropDuplicates(
        ["meter_id", "timestamp", "revision"]
    )
)


# =====================================================
# 6. STATISTIQUES GENERALES
# =====================================================

print("\n===== STATISTIQUES GENERALES =====")

df_clean.select(
    count("*").alias("nombre_mesures"),
    round(avg("active_power"), 3).alias("puissance_moyenne"),
    round(max("active_power"), 3).alias("puissance_max"),
    round(min("active_power"), 3).alias("puissance_min"),
    round(avg("voltage"), 2).alias("tension_moyenne"),
    round(avg("intensity"), 2).alias("intensite_moyenne")
).show(truncate=False)


# =====================================================
# 7. ANALYSE PAR QUARTIER
# =====================================================

print("\n===== ANALYSE PAR QUARTIER =====")

df_clean.groupBy("quartier").agg(
    count("*").alias("nombre_mesures"),
    round(avg("active_power"), 3).alias("puissance_moyenne"),
    round(max("active_power"), 3).alias("puissance_max")
).orderBy(
    col("puissance_moyenne").desc()
).show(truncate=False)


# =====================================================
# 8. ANALYSE PAR COMPTEUR
# =====================================================

print("\n===== ANALYSE PAR COMPTEUR =====")

df_clean.groupBy("meter_id").agg(
    count("*").alias("nombre_mesures"),
    round(avg("active_power"), 3).alias("puissance_moyenne")
).orderBy(
    col("puissance_moyenne").desc()
).show(truncate=False)


# =====================================================
# 9. COMPTAGE DES ANOMALIES
# =====================================================

print("\n===== ANOMALIES =====")

df_clean.groupBy("is_anomaly").count().show()


# =====================================================
# 10. FIN DU TRAITEMENT
# =====================================================

print("\nDATAFRAMES_ANALYSIS_OK")

spark.stop()
