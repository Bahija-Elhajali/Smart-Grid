# Image Spark officielle. Les dépendances Hudi, Kafka et S3A sont ajoutées
# pendant la construction de l'image.
FROM alpine:3.20 AS jars
RUN apk add --no-cache curl
RUN mkdir -p /jars \
 && curl -fL https://repo.maven.apache.org/maven2/org/apache/hudi/hudi-spark3.5-bundle_2.12/1.0.2/hudi-spark3.5-bundle_2.12-1.0.2.jar -o /jars/hudi-spark3.5-bundle_2.12-1.0.2.jar \
 && curl -fL https://repo.maven.apache.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar -o /jars/spark-sql-kafka-0-10_2.12-3.5.1.jar \
 && curl -fL https://repo.maven.apache.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar -o /jars/spark-token-provider-kafka-0-10_2.12-3.5.1.jar \
 && curl -fL https://repo.maven.apache.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar -o /jars/kafka-clients-3.4.1.jar \
 && curl -fL https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar -o /jars/hadoop-aws-3.3.4.jar \
 && curl -fL https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar -o /jars/aws-java-sdk-bundle-1.12.262.jar \
 && curl -fL https://repo.maven.apache.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar -o /jars/commons-pool2-2.11.1.jar

FROM apache/spark:3.5.1
USER root
COPY --from=jars /jars/ /opt/spark/jars/
WORKDIR /opt/spark
