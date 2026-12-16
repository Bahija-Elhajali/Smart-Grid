
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, concat_ws, from_json, to_timestamp, unix_timestamp,
    lit, coalesce, date_format, countDistinct, struct, when,
    current_timestamp, sha2, to_json
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType
)

sys.path.insert(0, "/tmp")

from config import (
    configure_s3a,
    BRONZE_PATH,
    SILVER_V2_PATH,
    QUARANTINE_V2_PATH
)

# Securite : aucune ecriture par defaut
DRY_RUN = os.getenv("DRY_RUN", "true").lower() == "true"
ALLOW_SILVER_WRITE = os.getenv(
    "ALLOW_SILVER_WRITE", "false"
).lower() == "true"
ALLOW_QUARANTINE_WRITE = os.getenv(
    "ALLOW_QUARANTINE_WRITE", "false"
).lower() == "true"

spark = (
    SparkSession.builder
    .appName("SmartGrid-Bronze-To-Silver-V2")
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
    # 1. Configuration S3 / MinIO
    configure_s3a(spark)

    # 2. Schema des messages Kafka
    schema = StructType([
        StructField("meter_id", StringType()),
        StructField("quartier", StringType()),
        StructField("timestamp", StringType()),
        StructField("active_power", DoubleType()),
        StructField("voltage", DoubleType()),
        StructField("intensity", DoubleType()),
        StructField("is_anomaly", LongType()),
        StructField("revision", LongType()),
    ])

    # 3. Lecture Bronze avec conservation des metadonnees Kafka
    bronze = spark.read.json(BRONZE_PATH + "releves/")

    parsed = (
        bronze
        .withColumn("data", from_json(col("raw_json"), schema))
        .select(
            "topic",
            "partition",
            "offset",
            "kafka_timestamp",
            "raw_json",
            "data.*"
        )
    )

    # 4. Normalisation de la date
    parsed = parsed.withColumn(
        "event_time",
        when(
            col("timestamp").rlike(
                r"^\d{1,2}/\d{1,2}/\d{4} \d{2}:\d{2}:\d{2}$"
            ),
            to_timestamp(col("timestamp"), "d/M/yyyy HH:mm:ss")
        )
    )

    # 5. Revision par defaut pour les anciens messages
    parsed = parsed.withColumn(
        "revision",
        coalesce(col("revision"), lit(1).cast("long"))
    )

    # 6. Identification des mesures invalides
    invalid_condition = (
        col("meter_id").isNull()
        | (col("meter_id") == "")
        | col("quartier").isNull()
        | (col("quartier") == "")
        | col("event_time").isNull()
        | col("active_power").isNull()
        | (col("active_power") < 0)
        | col("voltage").isNull()
        | (col("voltage") < 0)
        | col("intensity").isNull()
        | (col("intensity") < 0)
        | (col("revision") < 1)
    )

    invalides = (
        parsed
        .filter(invalid_condition)
        .withColumn("reason", lit("INVALID_MEASUREMENT"))
    )

    # 7. Mesures candidates pour Silver
    valides = parsed.filter(~invalid_condition)

    valides = (
        valides
        .withColumn(
            "record_key",
            concat_ws(
                "_",
                col("meter_id"),
                date_format(col("event_time"), "yyyy-MM-dd HH:mm:ss")
            )
        )
        .withColumn(
            "precombine_ts",
            unix_timestamp(col("event_time")).cast("long")
        )
        .withColumn("source", lit("kafka"))
    )

    # 8. Supprimer les doublons strictement identiques
    valides = valides.dropDuplicates([
        "record_key",
        "revision",
        "quartier",
        "active_power",
        "voltage",
        "intensity",
        "is_anomaly"
    ])

    # 9. Detecter les conflits pour une meme cle et revision
    conflits = (
        valides
        .groupBy("record_key", "revision")
        .agg(
            countDistinct(
                struct(
                    "quartier",
                    "active_power",
                    "voltage",
                    "intensity",
                    "is_anomaly"
                )
            ).alias("nb_variantes")
        )
        .filter(col("nb_variantes") > 1)
    )

    # 9.1 Analyse detaillee des conflits
    print("\n========== ANALYSE DES CONFLITS ==========")

    nombre_groupes_conflits = conflits.count()
    print("Nombre de groupes conflictuels :", nombre_groupes_conflits)

    print("\nRepartition des groupes selon le nombre de variantes :")
    conflits.groupBy("nb_variantes") \
        .count() \
        .orderBy("nb_variantes") \
        .show(20, truncate=False)

    # On garde uniquement les cles conflictuelles pour la suite
    conflits = conflits.select("record_key", "revision")

    # 10. Mettre toutes les mesures contradictoires en quarantaine
    conflits_data = (
        valides
        .join(conflits, ["record_key", "revision"], "inner")
        .withColumn("reason", lit("CONFLICT_SAME_KEY_REVISION"))
    )

    # 11. Silver : uniquement les mesures sans conflit
    silver = valides.join(
        conflits,
        ["record_key", "revision"],
        "left_anti"
    )

    # 12. Combiner invalides et conflits
    quarantaine = invalides.unionByName(
        conflits_data,
        allowMissingColumns=True
    )

    # 13. Cle unique et informations de tracabilite
    quarantaine = (
        quarantaine
        .withColumn("quarantined_at", current_timestamp())
        .withColumn("quarantine_version", lit(1))
        .withColumn(
            "quarantine_key",
            sha2(
                to_json(
                    struct(
                        "topic",
                        "partition",
                        "offset",
                        "raw_json",
                        "reason"
                    )
                ),
                256
            )
        )
    )

    # 14. Statistiques generales
    total_bronze = bronze.count()
    total_invalides = invalides.count()
    total_conflits = conflits_data.count()
    total_quarantaine = quarantaine.count()
    total_silver = silver.count()

    print("\n========== SMART GRID V2 ==========")
    print("Total Bronze :", total_bronze)
    print("Mesures invalides :", total_invalides)
    print("Groupes conflictuels :", nombre_groupes_conflits)
    print("Mesures conflictuelles :", total_conflits)
    print("Total Quarantaine :", total_quarantaine)
    print("Mesures Silver :", total_silver)

    print("\n========== QUARANTAINE PREVIEW ==========")
    quarantaine.select(
        "meter_id",
        "timestamp",
        "revision",
        "reason",
        "topic",
        "partition",
        "offset"
    ).show(10, truncate=False)

    print("\n========== SILVER PREVIEW ==========")
    silver.printSchema()
    silver.show(10, truncate=False)

    # 15. Mode test : aucune ecriture
    if DRY_RUN:
        print("\n========== DRY RUN ==========")
        print("DRY_RUN_OK")
        print("Aucune ecriture dans MinIO.")

    else:
        # 16. Ecriture Quarantine Hudi
        if ALLOW_QUARANTINE_WRITE:
            if total_quarantaine > 0:
                (
                    quarantaine.write
                    .format("hudi")
                    .option("hoodie.table.name", "silver_quarantine_v2")
                    .option(
                        "hoodie.datasource.write.recordkey.field",
                        "quarantine_key"
                    )
                    .option(
                        "hoodie.datasource.write.precombine.field",
                        "quarantined_at"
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
                    .save(QUARANTINE_V2_PATH)
                )
                print("QUARANTINE_HUDI_OK")
                print("Destination :", QUARANTINE_V2_PATH)
            else:
                print("QUARANTINE_VIDE")
        else:
            print("QUARANTINE_WRITE_DISABLED")

        # 17. Ecriture Silver Hudi
        if ALLOW_SILVER_WRITE:
            if total_silver > 0:
                (
                    silver.write
                    .format("hudi")
                    .option("hoodie.table.name", "mesures_silver_v2")
                    .option(
                        "hoodie.datasource.write.recordkey.field",
                        "record_key"
                    )
                    .option(
                        "hoodie.datasource.write.precombine.field",
                        "revision"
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
                    .save(SILVER_V2_PATH)
                )
                print("SILVER_HUDI_OK")
                print("Destination :", SILVER_V2_PATH)
            else:
                print("SILVER_VIDE")
        else:
            print("SILVER_WRITE_DISABLED")

finally:
    spark.stop()