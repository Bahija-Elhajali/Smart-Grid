import os
import sys
from pathlib import Path
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config import configure_s3a, QUARANTINE_V2_PATH

expected = int(os.getenv("EXPECTED_QUARANTINE_COUNT", "0"))

spark = (
    SparkSession.builder
    .appName("SmartGrid-Verify-Quarantine-V2")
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
    configure_s3a(spark)

    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()

    path = jvm.org.apache.hadoop.fs.Path(QUARANTINE_V2_PATH)
    fs = path.getFileSystem(conf)

    print("QUARANTINE_PATH =", QUARANTINE_V2_PATH)

    if not fs.exists(path):
        count = 0
        print("No quarantine table found.")
    else:
        df = spark.read.format("hudi").load(QUARANTINE_V2_PATH)

        df.select(
            "record_key",
            "revision",
            "active_power",
            "reason",
            "quarantine_version"
        ).show(truncate=False)

        count = df.count()

    print("QUARANTINE_COUNT =", count)
    print("EXPECTED_COUNT =", expected)

    if count != expected:
        raise RuntimeError(
            f"Expected {expected} records, found {count}"
        )

    print("QUARANTINE_VERIFICATION_OK")

finally:
    spark.stop()
