CREATE DATABASE airflow;
CREATE DATABASE openmetadata;
CREATE DATABASE superset;
\c ais
CREATE SCHEMA IF NOT EXISTS ais_gold;
-- rôle en lecture seule pour les outils de visualisation (moindre privilège, RGPD)
CREATE ROLE bi_reader LOGIN PASSWORD 'bi_reader';
GRANT USAGE ON SCHEMA ais_gold TO bi_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA ais_gold GRANT SELECT ON TABLES TO bi_reader;
