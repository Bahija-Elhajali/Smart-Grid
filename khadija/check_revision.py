from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import *

spark = SparkSession.builder.appName("Check-Bronze-Revision").getOrCreate()

schema = StructType([
    StructField("meter_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("revision", LongType()),
    StructField("active_power", DoubleType())
])

df = spark.read.json("s3a://smartgrid-lake/bronze/releves/")

parsed = df.withColumn("data", from_json(col("raw_json"), schema))

print("===== BRONZE SCHEMA =====")
df.printSchema()

print("===== REVISION CHECK =====")
parsed.select(
    col("data.meter_id"),
    col("data.timestamp"),
    col("data.revision")
).show(15, False)

print("Total messages :", df.count())
print("Revision NULL :", parsed.filter(col("data.revision").isNull()).count())
print("Revision présente :", parsed.filter(col("data.revision").isNotNull()).count())

spark.stop()
