# Plateforme Big Data AIS : congestion Tanger Med / Casablanca

Architecture Lambda sur données AIS (ESA Φ-lab via Hugging Face `AISDataPortal/DB`, mai–oct. 2026, 6,2 M messages).

- **Batch** : `src/ais/` — bronze_ingest → silver_clean → quality (Great Expectations) → gold_build (dont cube) → ml_wait_time (GBT) / ml_anomalies (KMeans) → export_serving
- **Speed** : NiFi (`docker/nifi/deploy_flow.py`, rejeu ou aisstream.io) → Kafka `ais.raw` → Structured Streaming (`streaming/speed_layer.py`) → Delta + PostgreSQL `live_port_status` → Grafana
- **Orchestration** : `dags/ais_pipeline.py` (Airflow), MLflow
- **Serving / viz** : PostgreSQL `ais_gold`, Superset, Grafana (`docker/`)
- **Gouvernance** : OpenMetadata (`src/ais/catalog_publish.py`), `docs/catalogue_rgpd.md`, `docs/regles_qualite.md`

## Lancer sous Windows (recommandé)
Docker Desktop suffit. Suivre [docs/guide_windows.md](docs/guide_windows.md), en résumé :
```powershell
.\ais.cmd installer
.\ais.cmd batch
.\ais.cmd dashboards
.\ais.cmd tempsreel
.\ais.cmd catalogue
```

## Lancer sans Docker (Linux ou macOS)
```bash
python -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt
export PYTHONPATH=src AIS_MMSI_SALT=change-moi
python -m ais.bronze_ingest --src landing/ais_maroc_2026-05_2026-10.parquet
python -m ais.silver_clean && python -m ais.quality && python -m ais.gold_build
python -m ais.ml_wait_time && python -m ais.ml_anomalies && python -m ais.export_serving
pytest tests
```
État du projet : [AVANCEMENT.md](AVANCEMENT.md).

## Résultats clés
Silver 5,88 M lignes (5,7 % rejetées), 15/15 règles qualité OK. 1 607 épisodes de mouillage. Attente médiane Casablanca 54 h, Tanger Med 1,7 h. GBT : MAE 19,6 h contre 24,2 h pour la base de référence (−19 %). KMeans k=3 : 945 navire-jours anormaux (1 %).

Livrables : `docs/script_demo.md`, `docs/fiche_contribution.md`, rapports dans `reports/`.
