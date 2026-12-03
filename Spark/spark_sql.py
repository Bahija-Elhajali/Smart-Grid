
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from config import configure_s3a, GOLD_V2_PATH

# 1. Création de la session Spark
spark = (
    SparkSession.builder
    .appName("SmartGrid-Spark-SQL-Analysis")
    .config(
        "spark.sql.extensions",
        "org.apache.spark.sql.hudi.HoodieSparkSessionExtension"
    )
    .getOrCreate()
)

try:
    # 2. Connexion à MinIO
    configure_s3a(spark)

    # 3. Lecture des données Gold Hudi
    gold_df = (
        spark.read
        .format("hudi")
        .load(GOLD_V2_PATH)
    )

    # 4. Création d'une vue SQL
    gold_df.createOrReplaceTempView("consommation")

    # 5. Analyse SQL
    print("\n=== CONSOMMATION PAR QUARTIER ===")

    spark.sql("""
        SELECT
            quartier,
            SUM(nombre_mesures) AS total_mesures,
            ROUND(AVG(puissance_moyenne), 3) AS puissance_moyenne,
            MAX(puissance_max) AS puissance_max
        FROM consommation
        GROUP BY quartier
        ORDER BY quartier
    """).show()

    print("\n=== CONSOMMATION PAR DATE ===")

    spark.sql("""
        SELECT
            date,
            SUM(nombre_mesures) AS total_mesures,
            ROUND(AVG(puissance_moyenne), 3) AS puissance_moyenne
        FROM consommation
        GROUP BY date
        ORDER BY date
    """).show(20)

    print("\n=== TOP 10 DES PUISSANCES MAXIMALES ===")

    spark.sql("""
        SELECT quartier, date, puissance_max
        FROM consommation
        ORDER BY puissance_max DESC
        LIMIT 10
    """).show()

    print("\nSPARK_SQL_ANALYSIS_OK")

finally:
    spark.stop()
