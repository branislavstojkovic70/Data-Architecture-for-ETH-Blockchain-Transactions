ARG SPARK_VERSION=4.1.4
FROM apache/spark:${SPARK_VERSION}-scala2.13-java17-python3-ubuntu

USER root

# Python API for Delta (DeltaTable, MERGE). Without deps: pyspark is already in the image.
RUN pip install --no-cache-dir --no-deps delta-spark==4.5.0 importlib_metadata

COPY conf/spark-defaults.conf conf/log4j2.properties /opt/spark/conf/

# Resolve Kafka/Delta/Elasticsearch packages at build time, so jobs start
# without downloading jars (and work offline at the defense).
RUN mkdir -p /opt/spark/ivy /data/landing \
 && echo "pass" > /tmp/noop.py \
 && /opt/spark/bin/spark-submit --master "local[1]" /tmp/noop.py \
 && rm /tmp/noop.py \
 && chown -R spark:spark /opt/spark/ivy /data/landing

USER spark
WORKDIR /opt/spark/work-dir
