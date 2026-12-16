
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    concat_ws,
    from_json,
    to_timestamp,
    unix_timestamp,
    lit,
    coalesce,
    date_format,
    countDistinct,
    struct,
    row_number,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    LongType,
)
from pyspark.sql.window import Window

sys.path.insert(0, "/opt/spark/data-lake")

from config import configure_s3a, BRONZE_PATH, SILVER_PATH


# ==========================================
# 1. CONFIGURATION DE SECURITE
# ==========================================

DRY_RUN = os.getenv("DRY_RUN", "true").lower() == "true"

# Ne pas activer avant validation du DRY RUN
ALLOW_SILVER_WRITE = False


# ==========================================
# 2. CREATION DE LA SESSION SPARK
# ==========================================

spark = (
    SparkSession.builder
    .appName("SmartGrid-Bronze-To-Silver")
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
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


try:

    # ==========================================
    # 3. CONFIGURATION MINIO / S3
    # ==========================================

    configure_s3a(spark)

    print("\n========== BRONZE TO SILVER ==========")
    print("Source :", BRONZE_PATH + "releves/")
    print("Destination :", SILVER_PATH)


    # ==========================================
    # 4. SCHEMA JSON DES MESURES
    # ==========================================

    schema = StructType([
        StructField("meter_id", StringType()),
        StructField("quartier", StringType()),
        StructField("timestamp", StringType()),
        StructField("active_power", DoubleType()),
        StructField("voltage", DoubleType()),
        StructField("intensity", DoubleType()),
        StructField("is_anomaly", LongType()),
    ])


    # ==========================================
    # 5. LECTURE BRONZE
    # ==========================================

    bronze = spark.read.json(
        BRONZE_PATH + "releves/"
    )

    total_bronze = bronze.count()

    print("\nTotal messages Bronze :", total_bronze)


    # ==========================================
    # 6. PARSING JSON
    # Conservation des metadonnees Kafka
    # ==========================================

    parsed = (
        bronze
        .withColumn(
            "data",
            from_json(col("raw_json"), schema)
        )
        .select(
            "topic",
            "partition",
            "offset",
            "kafka_timestamp",
            "raw_json",
            "data.*"
        )
    )


    # ==========================================
    # 7. NORMALISATION DES DATES
    # ==========================================

    parsed = parsed.withColumn(
        "event_time",
        coalesce(
            to_timestamp(
                col("timestamp"),
                "d/M/yyyy H:mm:ss"
            ),
            to_timestamp(
                col("timestamp"),
                "yyyy-MM-dd HH:mm:ss"
            )
        )
    )


    # ==========================================
    # 8. VALIDATION DES DONNEES
    # ==========================================

    valid_condition = (
        col("meter_id").isNotNull()
        & (col("meter_id") != "")
        & col("quartier").isNotNull()
        & (col("quartier") != "")
        & col("event_time").isNotNull()
        & col("active_power").isNotNull()
        & (col("active_power") >= 0)
        & col("voltage").isNotNull()
        & (col("voltage") >= 0)
        & col("intensity").isNotNull()
        & (col("intensity") >= 0)
    )

    valid = parsed.filter(
        coalesce(valid_condition, lit(False))
    )

    invalid = parsed.filter(
        ~coalesce(valid_condition, lit(False))
    )

    valid_count = valid.count()
    invalid_count = invalid.count()

    print("\n========== VALIDATION ==========")
    print("Mesures valides :", valid_count)
    print("Mesures invalides :", invalid_count)


    # ==========================================
    # 9. CREATION DE LA CLE METIER
    # ==========================================

    valid = (
        valid
        .withColumn(
            "record_key",
            concat_ws(
                "_",
                col("meter_id"),
                date_format(
                    col("event_time"),
                    "yyyy-MM-dd HH:mm:ss"
                )
            )
        )
        .withColumn(
            "precombine_ts",
            unix_timestamp(
                col("event_time")
            ).cast("long")
        )
        .withColumn(
            "source",
            lit("kafka")
        )
    )


    # ==========================================
    # 10. DETECTION DES CONFLITS
    # Meme compteur + meme date
    # Mais valeurs differentes
    # ==========================================

    conflicts_keys = (
        valid
        .groupBy("record_key")
        .agg(
            countDistinct(
                struct(
                    "quartier",
                    "active_power",
                    "voltage",
                    "intensity",
                    "is_anomaly"
                )
            ).alias("number_of_versions")
        )
        .filter(col("number_of_versions") > 1)
        .select("record_key")
    )

    conflicts = valid.join(
        conflicts_keys,
        on="record_key",
        how="inner"
    )

    conflict_count = conflicts.count()

    print("\n========== CONFLICTS ==========")
    print("Mesures en conflit :", conflict_count)

    conflicts.select(
        "record_key",
        "meter_id",
        "event_time",
        "active_power",
        "voltage",
        "intensity",
        "partition",
        "offset"
    ).show(10, truncate=False)


    # ==========================================
    # 11. EXCLUSION DES CONFLITS
    # ==========================================

    without_conflicts = valid.join(
        conflicts_keys,
        on="record_key",
        how="left_anti"
    )


    # ==========================================
    # 12. SUPPRESSION DES DOUBLONS IDENTIQUES
    # Garder la premiere provenance Kafka
    # ==========================================

    window = (
        Window
        .partitionBy("record_key")
        .orderBy(
            col("partition").asc(),
            col("offset").asc()
        )
    )

    silver = (
        without_conflicts
        .withColumn(
            "row_number",
            row_number().over(window)
        )
        .filter(col("row_number") == 1)
        .drop("row_number")
    )


    # ==========================================
    # 13. STATISTIQUES FINALES
    # ==========================================

    silver_count = silver.count()

    duplicates_removed = (
        without_conflicts.count() - silver_count
    )

    print("\n========== SILVER STATISTICS ==========")
    print("Total Bronze :", total_bronze)
    print("Valides :", valid_count)
    print("Invalides :", invalid_count)
    print("Mesures en conflit :", conflict_count)
    print("Doublons identiques supprimes :", duplicates_removed)
    print("Total Silver :", silver_count)


    # ==========================================
    # 14. APERCU SILVER
    # ==========================================

    print("\n========== SILVER SCHEMA ==========")

    silver.printSchema()

    print("\n========== SILVER PREVIEW ==========")

    silver.show(20, truncate=False)

    print("\n========== HUDI KEYS ==========")

    silver.select(
        "record_key",
        "precombine_ts",
        "topic",
        "partition",
        "offset",
        "source"
    ).show(20, truncate=False)


    # ==========================================
    # 15. ECRITURE HUDI SECURISEE
    # ==========================================

    if DRY_RUN:

        print("\n========== DRY RUN ==========")
        print("DRY_RUN_OK")
        print("Aucune ecriture Hudi effectuee.")

    elif not ALLOW_SILVER_WRITE:

        raise RuntimeError(
            "ECRITURE_SILVER_BLOQUEE : "
            "validation necessaire avant ecriture Hudi."
        )

    elif silver_count == 0:

        print("Aucune mesure valide pour Silver.")

    else:

        (
            silver.write
            .format("hudi")
            .option(
                "hoodie.table.name",
                "mesures_silver"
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
                "hoodie.datasource.write.table.type",
                "COPY_ON_WRITE"
            )
            .mode("append")
            .save(SILVER_PATH)
        )

        print("\nSILVER_HUDI_OK")
        print("Destination :", SILVER_PATH)


finally:

    spark.stop()
