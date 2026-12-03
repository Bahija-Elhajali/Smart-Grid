
from pyspark.sql import SparkSession

# Connexion au cluster Spark
spark = (
    SparkSession.builder
    .appName("SmartGrid-Cluster-Test")
    .master("spark://smartgrid-spark-master:7077")
    .getOrCreate()
)

sc = spark.sparkContext

print("================================")
print("SMART GRID - TEST SPARK")
print("================================")

print("Spark Version:", spark.version)
print("Master:", sc.master)

# Création d'un RDD distribué
numbers = sc.parallelize(range(1, 101), 4)

# Calcul distribué
result = numbers.map(lambda x: x * 2).sum()

print("Somme des nombres doubles:", result)
print("Nombre de partitions:", numbers.getNumPartitions())

print("================================")

spark.stop()
