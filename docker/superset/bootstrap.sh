#!/bin/sh
# Initialise Superset : admin, connexion PostgreSQL (rôle lecture seule), import du tableau de bord AIS.
set -e
superset fab create-admin --username admin --firstname AIS --lastname Admin --email admin@example.org \
  --password "${SUPERSET_ADMIN_PASSWORD:-admin}" || true
superset db upgrade
superset init
superset set-database-uri -d ais_gold -u "postgresql://bi_reader:bi_reader@postgres:5432/ais" || true
superset import-dashboards -p /app/ais/dashboard_ais.zip -u admin || echo "import manuel : voir docker/superset/README.md"
exec gunicorn -w 2 -b 0.0.0.0:8088 "superset.app:create_app()"
