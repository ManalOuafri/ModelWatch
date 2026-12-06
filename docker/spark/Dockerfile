# Image Spark de ModelWatch (T0.5) : Spark 3.5.10 + Delta + Kafka + JDBC PostgreSQL,
# et les bibliothèques Python des jobs. Versions : D-01 dans tasks.md.
FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu

USER root

# Jars téléchargés une seule fois, au build, et vérifiés par leur sha256
# (aucun téléchargement Maven au lancement des jobs).
ARG MAVEN=https://repo1.maven.org/maven2
ADD --chmod=644 --checksum=sha256:4912bf902a1c453aba3bd838ff212dedd357155212f9bb37a6b47d97f2827ebc \
    ${MAVEN}/io/delta/delta-spark_2.12/3.3.3/delta-spark_2.12-3.3.3.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:45ad193053fd30cebe6d9ab1889873cde39b223a0f210e00ebee8b6642476901 \
    ${MAVEN}/io/delta/delta-storage/3.3.3/delta-storage-3.3.3.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:090dfdc381fd65861e79a49fd7fa5ab4c6aea08487adf440433b697368604a32 \
    ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.10/spark-sql-kafka-0-10_2.12-3.5.10.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:a95a4be3347284932ca19a9fceaef7e8b86773871899ad0cd2c91de28feb8c7e \
    ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.10/spark-token-provider-kafka-0-10_2.12-3.5.10.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:9d0a9058c8ede79db6e54ae378ed16fe8d1bead2894635a4aa6aa0b7981668c6 \
    ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:ea0505ee7515e58b1ac0e686e4d1a5d9f7d808e251a61bc371aa0595b9963f83 \
    ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:9776fca62dfc84f312d5c1aff9791f6f3cf56d518a8eca4a3a8dca7a95ef8881 \
    ${MAVEN}/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar /opt/spark/jars/

# Bibliothèques Python des jobs. pyspark n'est PAS installé par pip : Spark 3.5.10
# est déjà dans l'image (/opt/spark/python) ; delta-spark est installé sans ses
# dépendances pour ne pas tirer un second pyspark.
RUN pip install --no-cache-dir delta-spark==3.3.3 --no-deps \
 && pip install --no-cache-dir great-expectations==1.25.0 mlflow==2.22.4

# Configuration par défaut de tous les jobs : Delta, fuseau du contrat, master.
# (dossier créé avant la copie : sinon COPY --chmod=644 le crée sans droit d'accès)
RUN mkdir -p /opt/spark/conf && chmod 755 /opt/spark/conf
COPY --chmod=644 spark-defaults.conf /opt/spark/conf/spark-defaults.conf

# `spark-submit` utilisable directement (docker compose exec spark-master spark-submit ...).
ENV PATH="/opt/spark/bin:${PATH}"

USER spark
