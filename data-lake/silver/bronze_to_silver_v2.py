
import os
import sys

from pathlib import Path
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col, concat_ws, from_json, unix_timestamp,
    lit, date_format, countDistinct, struct,
    current_timestamp, sha2, to_json, coalesce,
    try_to_timestamp, trim, isnan, row_number
)
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, LongType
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
    BRONZE_PATH,
    SILVER_V2_PATH,
    QUARANTINE_V2_PATH
)

DRY_RUN = os.getenv(
    "DRY_RUN", "true"
).lower() == "true"

ALLOW_SILVER_WRITE = os.getenv(
    "ALLOW_SILVER_WRITE", "false"
).lower() == "true"

ALLOW_QUARANTINE_WRITE = os.getenv(
    "ALLOW_QUARANTINE_WRITE", "false"
).lower() == "true"

# ============================================================
# 2. SESSION SPARK ET HUDI
# ============================================================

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
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


def write_hudi(df, path, table, key, ordering):

    (
        df.write
        .format("hudi")
        .option("hoodie.table.name", table)
        .option(
            "hoodie.datasource.write.recordkey.field",
            key
        )
        .option(
            "hoodie.datasource.write.precombine.field",
            ordering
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
        .save(path)
    )


try:

    configure_s3a(spark)

    print("=" * 60)
    print("SMART GRID - SILVER V2")
    print("=" * 60)
    print("BUCKET =", BUCKET)
    print("DRY_RUN =", DRY_RUN)
    print("ALLOW_SILVER_WRITE =", ALLOW_SILVER_WRITE)
    print("ALLOW_QUARANTINE_WRITE =", ALLOW_QUARANTINE_WRITE)

    # ========================================================
    # 3. SCHEMA DES MESURES
    # ========================================================

    schema = StructType([
        StructField("meter_id", StringType()),
        StructField("quartier", StringType()),
        StructField("timestamp", StringType()),
        StructField("active_power", DoubleType()),
        StructField("voltage", DoubleType()),
        StructField("intensity", DoubleType()),
        StructField("is_anomaly", LongType()),
        StructField("revision", LongType())
    ])

    # ========================================================
    # 4. LECTURE BRONZE ET PARSING JSON
    # ========================================================

    bronze = spark.read.json(
        BRONZE_PATH + "releves/"
    ).cache()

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

    # ========================================================
    # 5. NORMALISATION
    # ========================================================

    parsed = (
        parsed
        .withColumn("meter_id", trim(col("meter_id")))
        .withColumn("quartier", trim(col("quartier")))
        .withColumn(
            "event_time",
            coalesce(
                try_to_timestamp(
                    col("timestamp"),
                    lit("yyyy-MM-dd HH:mm:ss")
                ),
                try_to_timestamp(
                    col("timestamp"),
                    lit("d/M/yyyy H:mm:ss")
                )
            )
        )
        .withColumn(
            "revision",
            coalesce(
                col("revision"),
                lit(1).cast("long")
            )
        )
        .cache()
    )

    # ========================================================
    # 6. VALIDATION DES MESURES
    # ========================================================

    invalid_condition = (
        col("meter_id").isNull()
        | (col("meter_id") == "")
        | col("quartier").isNull()
        | (col("quartier") == "")
        | col("event_time").isNull()
        | col("revision").isNull()
        | (col("revision") < 1)
        | col("is_anomaly").isNull()
        | (~col("is_anomaly").isin(0, 1))
    )

    for field in ["active_power", "voltage", "intensity"]:

        invalid_condition = (
            invalid_condition
            | col(field).isNull()
            | isnan(col(field))
            | (col(field) < 0)
            | (col(field) == float("inf"))
        )

    invalides = (
        parsed
        .filter(invalid_condition)
        .withColumn(
            "reason",
            lit("INVALID_MEASUREMENT")
        )
    )

    valides = (
        parsed
        .filter(~invalid_condition)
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
        .withColumn("source", lit("kafka"))
        .cache()
    )

    # ========================================================
    # 7. DEDUPLICATION DETERMINISTE
    # ========================================================

    duplicate_fields = [
        "record_key",
        "revision",
        "quartier",
        "active_power",
        "voltage",
        "intensity",
        "is_anomaly"
    ]

    duplicate_window = (
        Window
        .partitionBy(*duplicate_fields)
        .orderBy("topic", "partition", "offset")
    )

    uniques = (
        valides
        .withColumn(
            "_row_number",
            row_number().over(duplicate_window)
        )
        .filter(col("_row_number") == 1)
        .drop("_row_number")
        .cache()
    )

    # ========================================================
    # 8. DETECTION DES CONFLITS
    # ========================================================

    conflits = (
        uniques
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
        .select("record_key", "revision")
        .cache()
    )

    conflits_data = (
        uniques
        .join(
            conflits,
            ["record_key", "revision"],
            "inner"
        )
        .withColumn(
            "reason",
            lit("CONFLICT_SAME_KEY_REVISION")
        )
    )

    silver_candidates = (
        uniques
        .join(
            conflits,
            ["record_key", "revision"],
            "left_anti"
        )
        .cache()
    )

    # ========================================================
    # 9. SELECTION DE LA DERNIERE REVISION
    # ========================================================

    revision_window = (
        Window
        .partitionBy("record_key")
        .orderBy(
            col("revision").desc(),
            col("topic"),
            col("partition"),
            col("offset")
        )
    )

    silver = (
        silver_candidates
        .withColumn(
            "_revision_rank",
            row_number().over(revision_window)
        )
        .filter(col("_revision_rank") == 1)
        .drop("_revision_rank")
        .cache()
    )

    # ========================================================
    # 10. QUARANTINE
    # ========================================================

    quarantaine = (
        invalides
        .unionByName(
            conflits_data,
            allowMissingColumns=True
        )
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
        .withColumn(
            "quarantined_at",
            current_timestamp()
        )
        .withColumn(
            "quarantine_version",
            lit(1)
        )
        .cache()
    )

    # ========================================================
    # 11. STATISTIQUES ET CONTROLE
    # ========================================================

    total_bronze = bronze.count()
    total_invalides = invalides.count()
    total_valides = valides.count()
    total_uniques = uniques.count()

    total_doublons = total_valides - total_uniques

    total_groupes_conflits = conflits.count()
    total_conflits = conflits_data.count()

    total_quarantaine = quarantaine.count()
    total_silver = silver.count()

    total_old_revisions = (
        silver_candidates.count() - total_silver
    )

    print("\n========== SILVER STATISTICS ==========")

    print("BRONZE_COUNT =", total_bronze)
    print("INVALID_COUNT =", total_invalides)
    print("DUPLICATE_COUNT =", total_doublons)
    print("CONFLICT_GROUPS =", total_groupes_conflits)
    print("CONFLICT_COUNT =", total_conflits)
    print("OLD_REVISIONS =", total_old_revisions)
    print("QUARANTINE_COUNT =", total_quarantaine)
    print("SILVER_COUNT =", total_silver)

    accounted = (
        total_silver
        + total_doublons
        + total_old_revisions
        + total_quarantaine
    )

    if accounted != total_bronze:
        raise RuntimeError(
            "Incoherence dans les statistiques Silver"
        )

    print("DATA_BALANCE_OK")

    print("\n========== SILVER PREVIEW ==========")

    silver.select(
        "record_key",
        "meter_id",
        "quartier",
        "event_time",
        "revision",
        "active_power",
        "is_anomaly"
    ).show(10, truncate=False)

    print("\n========== ANOMALY DISTRIBUTION ==========")

    silver.groupBy("is_anomaly").count().show()

    print("\n========== QUARANTINE PREVIEW ==========")

    quarantaine.select(
        "meter_id",
        "timestamp",
        "revision",
        "reason",
        "topic",
        "partition",
        "offset"
    ).show(10, truncate=False)

    # ========================================================
    # 12. ECRITURE HUDI SECURISEE
    # ========================================================

    if DRY_RUN:

        print("DRY_RUN_OK")
        print("Aucune ecriture Hudi effectuee.")

    else:

        if ALLOW_QUARANTINE_WRITE:

            if total_quarantaine > 0:

                write_hudi(
                    quarantaine,
                    QUARANTINE_V2_PATH,
                    "silver_conflicts_v2",
                    "quarantine_key",
                    "quarantine_version"
                )

                print("QUARANTINE_HUDI_OK")
                print(QUARANTINE_V2_PATH)

            else:
                print("QUARANTINE_VIDE")

        else:
            print("QUARANTINE_WRITE_DISABLED")

        if ALLOW_SILVER_WRITE:

            if total_silver > 0:

                write_hudi(
                    silver,
                    SILVER_V2_PATH,
                    "mesures_silver",
                    "record_key",
                    "revision"
                )

                print("SILVER_HUDI_OK")
                print(SILVER_V2_PATH)

            else:
                print("SILVER_VIDE")

        else:
            print("SILVER_WRITE_DISABLED")

finally:

    spark.stop()
