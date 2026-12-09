# Spark 3.5.10 (Java 17, Python 3) para Master, Workers y el cliente JupyterLab.
# Una sola imagen garantiza la misma versión de Spark y Python en el driver y en los ejecutores.
FROM apache/spark:3.5.10-java17-python3

USER root
# Conector Kafka para Structured Streaming (incluido en la imagen para no depender de --packages al ejecutar)
ARG MAVEN=https://repo1.maven.org/maven2
RUN cd /opt/spark/jars \
 && curl -fsSLO ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.10/spark-sql-kafka-0-10_2.12-3.5.10.jar \
 && curl -fsSLO ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.10/spark-token-provider-kafka-0-10_2.12-3.5.10.jar \
 && curl -fsSLO ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
 && curl -fsSLO ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar

RUN mkdir -p /opt/spark/spark-events && chown spark:spark /opt/spark/spark-events

COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt

ENV HOME=/opt/spark/work-dir \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    PATH=/opt/spark/bin:/opt/spark/sbin:$PATH
USER spark
WORKDIR /opt/spark/work-dir
