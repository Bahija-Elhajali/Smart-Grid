
FROM local-pyspark:3.5.1

USER root

# Hudi
COPY jars/hudi-spark3.5-bundle_2.12-1.0.2.jar /opt/spark/jars/

# Kafka Structured Streaming
COPY jars/spark-sql-kafka-0-10_2.12-3.5.1.jar /opt/spark/jars/
COPY jars/spark-token-provider-kafka-0-10_2.12-3.5.1.jar /opt/spark/jars/
COPY jars/kafka-clients-3.4.1.jar /opt/spark/jars/

# Hadoop S3A / MinIO
COPY jars/hadoop-aws-3.3.4.jar /opt/spark/jars/
COPY jars/aws-java-sdk-bundle-1.12.262.jar /opt/spark/jars/
COPY jars/commons-pool2-2.11.1.jar /opt/spark/jars/

WORKDIR /opt/spark

USER root
