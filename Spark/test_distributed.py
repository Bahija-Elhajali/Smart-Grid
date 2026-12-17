from pyspark.sql import SparkSession
import socket
import time

spark = SparkSession.builder \
    .appName("SmartGrid-Distributed-Test") \
    .getOrCreate()

sc = spark.sparkContext

def worker_test(x):
    time.sleep(2)
    return socket.gethostname()

workers = sc.parallelize(range(16), 16) \
    .map(worker_test).distinct().collect()

print("SPARK_MASTER:", sc.master)
print("EXECUTOR_HOSTS:", workers)
print("TOTAL_EXECUTOR_HOSTS:", len(workers))
print("COUNT:", spark.range(1000000).count())

assert sc.master.startswith("spark://")
assert len(workers) == 2

print("DISTRIBUTED_SPARK_OK")

spark.stop()
