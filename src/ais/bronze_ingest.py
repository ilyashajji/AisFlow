"""Couche Bronze : fichiers Parquet AIS bruts (zone de dépôt NiFi) -> table Delta append-only.

Aucune transformation métier : on ajoute seulement les métadonnées de lignage
(fichier source, horodatage d'ingestion) et la partition event_date.
Ré-exécutable : chaque date chargée remplace sa propre partition (replaceWhere).
"""
import argparse

from pyspark.sql import functions as F

from ais.common import BRONZE, spark


def run(src: str) -> int:
    s = spark("ais-bronze")
    df = (s.read.parquet(src)
          .withColumn("event_date", F.to_date("TSTAMP"))
          .withColumn("_source_file", F.input_file_name())
          .withColumn("_ingest_ts", F.current_timestamp()))
    dates = [r[0] for r in df.select("event_date").distinct().collect()]
    lo, hi = min(dates), max(dates)
    (df.write.format("delta").mode("overwrite")
       .option("replaceWhere", f"event_date >= '{lo}' AND event_date <= '{hi}'")
       .partitionBy("event_date").save(BRONZE))
    n = s.read.format("delta").load(BRONZE).count()
    print(f"[bronze] {len(dates)} jours ({lo} -> {hi}), table = {n:,} lignes")
    return n


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--src", required=True, help="fichier ou dossier Parquet (landing zone)")
    run(p.parse_args().src)
