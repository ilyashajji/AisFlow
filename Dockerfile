# Image unique : Spark + Delta + Great Expectations + MLflow, et Airflow dans son propre environnement
# (les dépendances d'Airflow et de MLflow/Great Expectations sont incompatibles entre elles).
FROM python:3.12-slim-bookworm
COPY --from=eclipse-temurin:17-jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk PATH=/opt/java/openjdk/bin:$PATH
WORKDIR /opt/ais

COPY requirements-airflow.txt .
RUN python -m venv /opt/airflow \
 && /opt/airflow/bin/pip install --no-cache-dir -r requirements-airflow.txt \
      --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt \
 && ln -s /opt/airflow/bin/airflow /usr/local/bin/airflow

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

ENV PYTHONPATH=/opt/ais/src PYTHONUNBUFFERED=1 SPARK_MASTER=local[*]
# Télécharge les JAR (Delta, connecteur Kafka, pilote PostgreSQL) une fois pour toutes dans l'image.
COPY src/ais/__init__.py src/ais/common.py src/ais/
COPY conf conf
RUN python -m ais.common

COPY . .
