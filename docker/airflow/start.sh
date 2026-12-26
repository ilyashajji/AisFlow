#!/bin/sh
# Prépare la base d'Airflow, crée le compte admin, puis lance le serveur web et l'ordonnanceur.
set -e
airflow db migrate
airflow users create --role Admin --username admin --password "$AIRFLOW_ADMIN_PASSWORD" \
  --firstname AIS --lastname Admin --email admin@example.org || true
airflow scheduler &
exec airflow webserver --port 8080
