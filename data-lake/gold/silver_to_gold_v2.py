
import os
import sys

from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_date,
    avg,
    max as spark_max,
    min as spark_min,
    sum as spark_sum,
    count,
    countDistinct,
    concat_ws,
    current_timestamp,
    unix_timestamp,
    round as spark_round
)

# ============================================================
# 1. CONFIGURATION
# ============================================================

sys.path.insert(
    0, str(Path(__file__).resolve().parents[1])
)

from config import (
    configure_s3a,
    BUCKET,
    SILVER_V2_PATH,
    GOLD_V2_PATH
)

DRY_RUN = os.getenv(
    "DRY_RUN", "true"
).lower() == "true"

ALLOW_GOLD_WRITE = os.getenv(
    "ALLOW_GOLD_WRITE", "false"
).lower() == "true"

# ============================================================
# 2. SESSION SPARK ET HUDI
# ============================================================

spark = (
    SparkSession.builder
    .appName("SmartGrid-Silver-V2-To-Gold-V2")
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

try:

    spark.sparkContext.setLogLevel("WARN")
    configure_s3a(spark)

    print("=" * 60)
    print("SMART GRID - GOLD V2")
    print("=" * 60)

    print("BUCKET =", BUCKET)
    print("SOURCE =", SILVER_V2_PATH)
    print("DESTINATION =", GOLD_V2_PATH)
    print("DRY_RUN =", DRY_RUN)
    print("ALLOW_GOLD_WRITE =", ALLOW_GOLD_WRITE)

    # ========================================================
    # 3. LECTURE SILVER HUDI
    # ========================================================

    silver = (
        spark.read
        .format("hudi")
        .option(
            "hoodie.datasource.query.type",
            "snapshot"
        )
        .load(SILVER_V2_PATH)
        .cache()
    )

    silver_count = silver.count()

    if silver_count == 0:
        raise RuntimeError("La table Silver est vide.")

    silver_anomalies = (
        silver.filter(col("is_anomaly") == 1)
        .count()
    )

    # ========================================================
    # 4. AGREGATIONS PAR QUARTIER ET JOUR
    # ========================================================

    gold = (
        silver
        .withColumn(
            "date",
            to_date(col("event_time"))
        )
        .groupBy("quartier", "date")
        .agg(
            count("*").alias("nombre_mesures"),

            countDistinct("meter_id")
            .alias("nombre_compteurs"),

            avg("active_power")
            .alias("puissance_moyenne"),

            spark_max("active_power")
            .alias("puissance_max"),

            spark_min("active_power")
            .alias("puissance_min"),

            avg("voltage")
            .alias("tension_moyenne"),

            avg("intensity")
            .alias("intensite_moyenne"),

            spark_sum("is_anomaly")
            .alias("nombre_anomalies")
        )
        .withColumn(
            "taux_anomalies",
            spark_round(
                col("nombre_anomalies")
                / col("nombre_mesures") * 100,
                2
            )
        )
        .withColumn(
            "record_key",
            concat_ws(
                "_",
                col("quartier"),
                col("date")
            )
        )
        .withColumn(
            "precombine_ts",
            unix_timestamp(
                current_timestamp()
            ).cast("long")
        )
        .cache()
    )

    # ========================================================
    # 5. STATISTIQUES ET CONTROLES
    # ========================================================

    gold_count = gold.count()

    totals = gold.agg(
        spark_sum("nombre_mesures")
        .alias("total_mesures"),

        spark_sum("nombre_anomalies")
        .alias("total_anomalies")
    ).first()

    unique_keys = (
        gold.select("record_key")
        .distinct()
        .count()
    )

    print("\n========== GOLD STATISTICS ==========")

    print("SILVER_COUNT =", silver_count)
    print("GOLD_GROUPS =", gold_count)
    print("GOLD_UNIQUE_KEYS =", unique_keys)
    print("GOLD_TOTAL_MEASURES =", totals.total_mesures)
    print("SILVER_ANOMALIES =", silver_anomalies)
    print("GOLD_TOTAL_ANOMALIES =", totals.total_anomalies)

    assert totals.total_mesures == silver_count
    assert totals.total_anomalies == silver_anomalies
    assert unique_keys == gold_count

    print("GOLD_DATA_BALANCE_OK")

    # ========================================================
    # 6. APERCU DES INDICATEURS
    # ========================================================

    print("\n========== GOLD PREVIEW ==========")

    gold.select(
        "quartier",
        "date",
        "nombre_mesures",
        "nombre_compteurs",
        spark_round(
            "puissance_moyenne", 3
        ).alias("puissance_moyenne_kw"),
        "puissance_max",
        "nombre_anomalies",
        "taux_anomalies"
    ).orderBy(
        "date", "quartier"
    ).show(50, truncate=False)

    print("\n========== QUARTIERS SUMMARY ==========")

    gold.groupBy("quartier").agg(
        spark_sum("nombre_mesures")
        .alias("total_mesures"),

        spark_sum("nombre_anomalies")
        .alias("total_anomalies"),

        spark_round(
            spark_sum(
                col("puissance_moyenne")
                * col("nombre_mesures")
            )
            / spark_sum("nombre_mesures"),
            3
        ).alias("puissance_moyenne_kw"),

        spark_max("puissance_max")
        .alias("puissance_max_kw")

    ).orderBy("quartier").show(truncate=False)

    # ========================================================
    # 7. ECRITURE HUDI
    # ========================================================

    if DRY_RUN:

        print("\nGOLD_DRY_RUN_OK")
        print("Aucune ecriture Hudi effectuee.")

    elif not ALLOW_GOLD_WRITE:

        print("GOLD_WRITE_DISABLED")

    else:

        (
            gold.write
            .format("hudi")
            .option(
                "hoodie.table.name",
                "consommation_quartier_v2"
            )
            .option(
                "hoodie.datasource.write.recordkey.field",
                "record_key"
            )
            .option(
                "hoodie.datasource.write.precombine.field",
                "precombine_ts"
            )
            .option(
                "hoodie.datasource.write.keygenerator.class",
                "org.apache.hudi.keygen.NonpartitionedKeyGenerator"
            )
            .option(
                "hoodie.datasource.write.operation",
                "upsert"
            )
            .option(
                "hoodie.write.record.merge.mode",
                "EVENT_TIME_ORDERING"
            )
            .option(
                "hoodie.datasource.write.table.type",
                "COPY_ON_WRITE"
            )
            .mode("append")
            .save(GOLD_V2_PATH)
        )

        print("\nGOLD_HUDI_OK")
        print("Destination :", GOLD_V2_PATH)

finally:

    spark.stop()
