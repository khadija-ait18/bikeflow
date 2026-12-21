# Image Python commune de BikeFlow : PySpark 3.5.3 + Delta 3.2.1 + connecteur Kafka,
# et toutes les dépendances de requirements.txt (ML, dashboard, tests).
# Les JAR Delta et Kafka sont copiés dans l'image : aucun téléchargement au lancement.
FROM python:3.12-slim-bookworm

ARG SPARK_VERSION=3.5.3
ARG SCALA_VERSION=2.12
ARG DELTA_VERSION=3.2.1
# Versions utilisées par spark-sql-kafka-0-10 3.5.3
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG COMMONS_POOL2_VERSION=2.11.1

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl tini \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java

ENV JAVA_HOME=/opt/java \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

COPY requirements.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt

RUN set -eux; \
    JARS="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')"; \
    M=https://repo1.maven.org/maven2; \
    cd "$JARS"; \
    for url in \
      "$M/io/delta/delta-spark_${SCALA_VERSION}/${DELTA_VERSION}/delta-spark_${SCALA_VERSION}-${DELTA_VERSION}.jar" \
      "$M/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar" \
      "$M/org/apache/spark/spark-sql-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar" \
      "$M/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar" \
      "$M/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar" \
      "$M/org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar" ; \
    do curl -fsSLO "$url"; done

# Utilisateur non-root avec l'UID/GID de l'hôte : fichiers de ./data à votre nom, et
# Hadoop/Ivy exigent un nom d'utilisateur et un HOME valides.
ARG HOST_UID=1000
ARG HOST_GID=1000
RUN groupadd -o -g "${HOST_GID}" bikeflow \
 && useradd -o -m -u "${HOST_UID}" -g "${HOST_GID}" -s /bin/bash bikeflow

COPY docker/spark/spark-defaults.conf /opt/spark-conf/spark-defaults.conf

ENV SPARK_CONF_DIR=/opt/spark-conf \
    PYSPARK_PYTHON=python3 \
    PYTHONPATH=/opt/bikeflow \
    PYTHONDONTWRITEBYTECODE=1 \
    TZ=UTC

USER bikeflow
WORKDIR /opt/bikeflow
ENTRYPOINT ["/usr/bin/tini", "--"]
# Conteneur « poste de travail » : on y lance les jobs avec `docker compose exec spark ...`
CMD ["sleep", "infinity"]
