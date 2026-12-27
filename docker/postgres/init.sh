#!/bin/sh
# Exécuté une seule fois, à la création du volume PostgreSQL.
psql -v ON_ERROR_STOP=1 -v bi_pwd="$BI_READER_PASSWORD" -U ais -d ais <<'SQL'
CREATE DATABASE airflow;
CREATE DATABASE openmetadata;
CREATE DATABASE superset;
CREATE SCHEMA ais_gold;
-- table temps réel, alimentée par la couche speed (une ligne par fenêtre et par zone)
CREATE TABLE ais_gold.live_port_status (
  window_start timestamp, window_end timestamp, site text, zone text,
  n_vessels int, n_stopped int, updated_at timestamptz DEFAULT now(),
  PRIMARY KEY (window_start, zone));
-- réconciliation batch / temps réel, remplie par ais.reconcile (même définition que PG_DDL dans reconcile.py)
CREATE TABLE ais_gold.port_status_reconciled (
  window_start timestamp, window_end timestamp, live_window_end timestamp, site text, zone text,
  n_vessels_batch bigint, n_vessels_live bigint, n_stopped_batch bigint, n_stopped_live bigint,
  diff_vessels bigint, diff_stopped bigint, n_vessels bigint, n_stopped bigint, source text);
-- rôle en lecture seule pour les outils de visualisation (moindre privilège, RGPD)
CREATE ROLE bi_reader LOGIN PASSWORD :'bi_pwd';
GRANT USAGE ON SCHEMA ais_gold TO bi_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA ais_gold TO bi_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA ais_gold GRANT SELECT ON TABLES TO bi_reader;
SQL
