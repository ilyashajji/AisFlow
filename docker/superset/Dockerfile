# L'image officielle ne contient plus le pilote PostgreSQL : on l'ajoute.
FROM apache/superset:4.1.2
USER root
RUN pip install --no-cache-dir psycopg2-binary==2.9.9
USER superset
ENV SUPERSET_CONFIG_PATH=/app/ais/superset_config.py
