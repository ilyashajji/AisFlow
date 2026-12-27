"""Publie le catalogue du lakehouse dans OpenMetadata par son API REST. Rejouable (créations par PUT).

Contenu : tables Delta Bronze / Silver / Gold avec leurs colonnes réelles, descriptions, propriétaires, étiquettes
RGPD, topic Kafka, DAG Airflow, tableau de bord Superset, lignage de la source au tableau de bord, glossaire métier.
"""
import base64
import os
import sys
import time

import requests
from delta.tables import DeltaTable

from ais.common import LAKE, spark

URL = os.environ.get("OPENMETADATA_URL", "http://openmetadata:8585") + "/api/v1"
EMAIL = "admin@open-metadata.org"
S = requests.Session()
S.trust_env = False

TEAMS = {"ingestion": "Ingestion, lakehouse et qualité", "analytique": "Analytics et ML",
         "gouvernance": "Orchestration, visualisation et gouvernance"}
TAGS = {"PII_Indirecte": "Contient le MMSI ou le nom d'un navire : donnée personnelle indirecte, accès restreint, "
                         "conservation 90 jours",
        "Pseudonymise": "MMSI remplacé par un SHA-256 salé, conservation 2 ans",
        "Agrege": "Agrégats sans donnée personnelle, conservation 2 ans"}
GLOSSARY = {
    "Mouillage": "Zone où les navires jettent l'ancre en attendant une place au port.",
    "Attente": "Durée entre l'arrivée au mouillage (vitesse < 1 nœud) et l'entrée au port dans les 24 h qui suivent.",
    "Escale": "Passage d'un navire dans un port.",
    "Congestion": "Accumulation de navires au mouillage d'un port.",
    "MMSI": "Numéro d'identité radio unique d'un navire (9 chiffres).",
    "Anomalie": "Navire-jour dont la distance au centre de son groupe KMeans dépasse le 99e centile."}
# table : (description, équipe, étiquette, tables sources)
TABLES = {
    "bronze.ais_positions": ("Messages AIS historiques bruts, avec fichier source et date d'ingestion.",
                             "ingestion", "PII_Indirecte", []),
    "bronze.ais_stream": ("Messages AIS temps réel lus dans Kafka par Structured Streaming, MMSI déjà pseudonymisé.",
                          "ingestion", "Pseudonymise", []),
    "silver.ais_positions": ("Positions nettoyées, dédoublonnées, pseudonymisées, rattachées aux zones portuaires.",
                             "ingestion", "Pseudonymise", ["bronze.ais_positions"]),
    "gold.traffic_daily": ("Navires et messages par jour, zone et catégorie.", "analytique", "Agrege",
                           ["silver.ais_positions"]),
    "gold.density_grid": ("Densité de trafic par cellule de 0,01° et par jour.", "analytique", "Agrege",
                          ["silver.ais_positions"]),
    "gold.anchorage_episodes": ("Épisodes d'attente au mouillage, avec l'entrée au port.", "analytique",
                                "Pseudonymise", ["silver.ais_positions"]),
    "gold.port_daily_kpi": ("Indicateurs journaliers par port : navires au mouillage, attente médiane et p90.",
                            "analytique", "Agrege", ["silver.ais_positions", "gold.anchorage_episodes"]),
    "gold.wait_cube": ("Cube Spark SQL (GROUP BY CUBE site, catégorie, mois) des temps d'attente.", "analytique",
                       "Agrege", ["gold.anchorage_episodes"]),
    "gold.vessel_day_features": ("Profil de comportement par navire et par jour.", "analytique", "Pseudonymise",
                                 ["silver.ais_positions"]),
    "gold.vessel_anomalies": ("Score d'anomalie KMeans et règles métier par navire et par jour.", "analytique",
                              "Pseudonymise", ["gold.vessel_day_features"]),
    "gold.live_port_status": ("Navires présents et à l'arrêt par zone, fenêtres glissantes de 15 min (couche speed).",
                              "analytique", "Agrege", ["bronze.ais_stream"]),
    "gold.port_status_reconciled": ("Réconciliation Lambda : fenêtres de 15 min du batch et du temps réel, écart entre "
                                    "les deux et valeur retenue.", "analytique", "Agrege",
                                    ["silver.ais_positions", "gold.live_port_status"]),
}
SERVED = ["traffic_daily", "anchorage_episodes", "port_daily_kpi", "wait_cube", "vessel_anomalies"]
TYPES = {"long": "BIGINT", "integer": "INT", "double": "DOUBLE", "float": "FLOAT", "string": "STRING",
         "boolean": "BOOLEAN", "date": "DATE", "timestamp": "TIMESTAMP", "timestamp_ntz": "TIMESTAMP"}


def put(path, body, method="PUT"):
    r = S.request(method, f"{URL}/{path}", json=body, timeout=60)
    if r.status_code >= 400:
        raise RuntimeError(f"OpenMetadata {path} : {r.status_code} {r.text[:400]}")
    try:
        return r.json()
    except requests.JSONDecodeError:  # certaines réponses (mot de passe, lignage) sont du texte simple ou vides
        return {}


def token(password):
    r = S.post(f"{URL}/users/login", timeout=20,
               json={"email": EMAIL, "password": base64.b64encode(password.encode()).decode()})
    return r.json()["accessToken"] if r.status_code == 200 else None


def login():
    """Se connecte ; au premier passage, remplace le mot de passe par défaut par celui du fichier .env."""
    wanted = os.environ["OPENMETADATA_PASSWORD"]
    for _ in range(60):
        try:
            if S.get(f"{URL}/system/version", timeout=5).status_code == 200:
                break
        except requests.RequestException:
            pass
        time.sleep(5)
    else:
        sys.exit("OpenMetadata ne répond pas après 5 minutes : voir « docker compose logs openmetadata »")
    tok = token(wanted)
    if not tok:
        tok = token("admin")
        if not tok:
            sys.exit("Connexion à OpenMetadata refusée : OPENMETADATA_PASSWORD ne correspond pas")
        S.headers["Authorization"] = f"Bearer {tok}"
        put("users/changePassword", {"username": "admin", "oldPassword": "admin", "newPassword": wanted,
                                     "confirmPassword": wanted, "requestType": "SELF"})
    S.headers["Authorization"] = f"Bearer {tok}"


def edge(src, dst):
    ref = lambda e: {"id": e[1]["id"], "type": e[0]}
    put("lineage", {"edge": {"fromEntity": ref(src), "toEntity": ref(dst)}})


def run():
    login()
    owners = {n: [{"id": put("teams", {"name": f"equipe-{n}", "displayName": d, "teamType": "Group"})["id"],
                   "type": "team"}] for n, d in TEAMS.items()}
    put("classifications", {"name": "RGPD", "description": "Niveau de protection au titre du RGPD et de la loi 09-08"})
    for n, d in TAGS.items():
        put("tags", {"classification": "RGPD", "name": n, "description": d})
    put("glossaries", {"name": "AIS", "displayName": "Glossaire AIS", "description": "Vocabulaire métier du projet"})
    for n, d in GLOSSARY.items():
        put("glossaryTerms", {"glossary": "AIS", "name": n, "description": d})

    put("services/databaseServices", {"name": "ais_lakehouse", "serviceType": "DeltaLake",
                                      "description": "Lakehouse Delta en médaillon"})
    put("databases", {"name": "ais", "service": "ais_lakehouse"})
    for n, d in {"bronze": "Données brutes", "silver": "Données propres", "gold": "Indicateurs métier"}.items():
        put("databaseSchemas", {"name": n, "database": "ais_lakehouse.ais", "description": d})

    s = spark("ais-catalogue")
    done = {}
    for name, (desc, team, tag, _) in TABLES.items():
        schema, table = name.split(".")
        path = str(LAKE / schema / table)
        if not DeltaTable.isDeltaTable(s, path):
            print(f"[catalogue] {name} : pas encore de données, ignorée")
            continue
        cols = [{"name": f.name, "dataType": TYPES.get(f.dataType.typeName(), "UNKNOWN"),
                 "dataTypeDisplay": f.dataType.simpleString()} for f in s.read.format("delta").load(path).schema]
        done[name] = ("table", put("tables", {
            "name": table, "databaseSchema": f"ais_lakehouse.ais.{schema}", "description": desc, "columns": cols,
            "owners": owners[team], "tags": [{"tagFQN": f"RGPD.{tag}", "source": "Classification",
                                              "labelType": "Manual", "state": "Confirmed"}]}))
    s.stop()

    put("services/messagingServices", {"name": "ais_kafka", "serviceType": "Kafka"})
    topic = ("topic", put("topics", {"name": "ais.raw", "service": "ais_kafka", "partitions": 3,
                                     "description": "Messages AIS publiés par NiFi, clé = MMSI, rétention 7 jours",
                                     "owners": owners["ingestion"]}))
    put("services/pipelineServices", {"name": "ais_airflow", "serviceType": "Airflow"})
    put("pipelines", {"name": "ais_batch_pipeline", "service": "ais_airflow", "owners": owners["gouvernance"],
                      "description": "Chaîne batch quotidienne : bronze, silver, qualité, gold, ML, publication"})
    put("services/dashboardServices", {"name": "ais_superset", "serviceType": "Superset"})
    dash = ("dashboard", put("dashboards", {"name": "ais", "displayName": "AIS - Congestion portuaire et anomalies",
                                            "service": "ais_superset", "owners": owners["gouvernance"]}))

    for name, (_, _, _, sources) in TABLES.items():
        for src in sources:
            if src in done and name in done:
                edge(done[src], done[name])
    if "bronze.ais_stream" in done:
        edge(topic, done["bronze.ais_stream"])
    for t in SERVED:
        if f"gold.{t}" in done:
            edge(done[f"gold.{t}"], dash)
    print(f"[catalogue] {len(done)} tables, 1 topic, 1 DAG, 1 tableau de bord, {len(GLOSSARY)} termes publiés")


if __name__ == "__main__":
    run()
