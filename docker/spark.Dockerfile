# Image Spark du projet : utilisée par le service `spark` de Docker Compose et par Spark sur Kubernetes.
# Base officielle (contient /opt/entrypoint.sh, requis par le mode Kubernetes de spark-submit).
ARG SPARK_IMAGE=spark:4.0.1-scala2.13-java17-python3-ubuntu
FROM ${SPARK_IMAGE}

USER root
# Connecteurs embarqués dans l'image : pas de téléchargement Ivy au démarrage des pods.
ARG MVN=https://repo1.maven.org/maven2
RUN cd /opt/spark/jars && for j in \
      io/delta/delta-spark_2.13/4.0.0/delta-spark_2.13-4.0.0.jar \
      io/delta/delta-storage/4.0.0/delta-storage-4.0.0.jar \
      org/apache/spark/spark-sql-kafka-0-10_2.13/4.0.1/spark-sql-kafka-0-10_2.13-4.0.1.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.0.1/spark-token-provider-kafka-0-10_2.13-4.0.1.jar \
      org/apache/kafka/kafka-clients/3.9.0/kafka-clients-3.9.0.jar \
      org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar ; do \
      curl -fsSLO "$MVN/$j" ; done

COPY requirements-spark-image.txt /tmp/
RUN pip install --no-cache-dir -r /tmp/requirements-spark-image.txt

WORKDIR /app
COPY generer_donnees_projet.py /app/
COPY src /app/src
ENV PYTHONPATH=/app SPARK_JARS_INCLUS=1
USER spark
