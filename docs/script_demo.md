# Script de démo (8 à 10 minutes)

Pré-requis : la veille, avoir lancé `batch`, `tempsreel`, `catalogue` et `dashboards` une fois avec `ais.cmd`. Juste avant de
passer : `.\ais.cmd tempsreel`, puis garder PowerShell et le navigateur ouverts. `.\ais.cmd acces` donne les mots de passe.

| # | Durée | Action | Ce qu'on montre |
|---|---|---|---|
| 1 | 2 min | NiFi, https://localhost:8443/nifi : ouvrir « AIS - Rejeu historique » | Les messages qui passent de NiFi au topic Kafka `ais.raw` |
| 2 | 2 min | Grafana, http://localhost:3000/d/ais-live : choisir le site | Navires à l'arrêt et au port, alimentés par Spark Structured Streaming |
| 3 | 2 min | `.\ais.cmd dashboards` | Superset : attente Casablanca contre Tanger Med, cube Spark SQL, anomalies |
| 4 | 1 min | Capture d'écran du DAG Airflow vert (prise la veille) et `reports/quality_silver.json` | Ordonnancement, porte Great Expectations (15 règles, 8 bloquantes) |
| 5 | 1 min | Capture d'écran MLflow (prise la veille) | Expériences `ais_wait_time` et `ais_anomalies`, métriques |
| 6 | 1 min | Capture d'écran OpenMetadata (prise la veille) | Lignage, étiquettes RGPD, glossaire |

Les captures évitent d'attendre le démarrage de chaque outil : le PC ne peut pas tous les faire tourner en même temps.

Plan B si Docker ne démarre pas : montrer `reports/` (JSON de qualité, ML, anomalies) et le tableau de bord web, qui lisent
les mêmes données Gold.
