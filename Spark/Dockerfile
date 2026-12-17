
FROM apache/spark:3.5.1

USER root

ENV SPARK_HOME=/opt/spark
ENV PYSPARK_PYTHON=python3
ENV PYTHONUNBUFFERED=1
ENV PATH="/opt/spark/bin:/opt/spark/sbin:${PATH}"
ENV PYTHONPATH="/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip"

RUN python3 -m pip install --no-cache-dir \
    pandas==2.0.3 \
    numpy==1.24.4 \
    pyarrow==15.0.2 \
    paho-mqtt==2.1.0 \
    kafka-python==3.0.13

RUN mkdir -p /opt/smartgrid \
    /opt/smartgrid/spark-mllib/results

WORKDIR /opt/smartgrid

CMD ["sleep", "infinity"]
