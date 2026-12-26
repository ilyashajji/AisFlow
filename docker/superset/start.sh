#!/bin/sh
# Initialise Superset (idempotent), puis lance le serveur. Le tableau de bord est créé par create_dashboard.py.
set -e
superset db upgrade
superset fab create-admin --username admin --firstname AIS --lastname Admin --email admin@example.org \
  --password "$SUPERSET_ADMIN_PASSWORD"
superset init
exec gunicorn -w 1 -k gthread --threads 8 --timeout 120 -b 0.0.0.0:8088 "superset.app:create_app()"
