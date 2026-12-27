"""Règles métier communes aux deux chemins de l'architecture Lambda (batch et temps réel).

Le nettoyage, la pseudonymisation et le comptage par fenêtre sont écrits une seule fois, ici :
`silver_clean.py` et `reconcile.py` (batch) et `streaming/speed_layer.py` (temps réel) les appellent.
Une règle modifiée change donc dans les deux chemins à la fois.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ais.common import SALT, zone_col, zones

PLEASURE = (36, 37)                       # voiliers et plaisance : exclus (RGPD)
WINDOW, SLIDE = "15 minutes", "5 minutes"  # fenêtres glissantes de l'état des ports


def not_pleasure():
    return ~F.coalesce(F.col("ship_type").isin(*PLEASURE), F.lit(False))


def clean_positions(raw: DataFrame, ts, *extra) -> DataFrame:
    """Messages AIS bruts -> positions valides et normalisées (le MMSI est encore en clair).

    `ts` est l'expression de l'horodatage : elle dépend de la source (Parquet ou JSON), pas la règle.
    `extra` : colonnes propres à un chemin, par exemple les dimensions du navire en batch.
    """
    return (raw.select(
                F.col("MMSI").cast("long").alias("mmsi"), ts.alias("ts"),
                F.col("LATITUDE").alias("lat"), F.col("LONGITUDE").alias("lon"),
                # valeurs « non disponible » de la norme AIS -> NULL
                F.when(F.col("SOG") < 102.3, F.col("SOG")).alias("sog"),
                F.when(F.col("COG") < 360, F.col("COG")).alias("cog"),
                F.when(F.col("HEADING") < 360, F.col("HEADING")).cast("int").alias("heading"),
                F.when(F.col("NAVSTAT") < 15, F.col("NAVSTAT")).cast("int").alias("navstat"),
                F.when(F.col("TYPE").between(1, 99), F.col("TYPE")).cast("int").alias("ship_type"),
                F.trim("NAME").alias("name"), *extra)
            .where(F.col("mmsi").between(100000000, 999999999))
            .where(F.col("lat").between(-90, 90) & F.col("lon").between(-180, 180))
            .where(F.col("ts").isNotNull())
            .where(not_pleasure()))


def add_zone(df: DataFrame) -> DataFrame:
    """Rattache chaque position à une zone portuaire et à son site."""
    site = F.create_map(*[x for k, v in zones().items() for x in (F.lit(k), F.lit(v["site"]))])
    return df.withColumn("zone", zone_col()).withColumn("site", site[F.col("zone")])


def pseudonymise(df: DataFrame) -> DataFrame:
    """RGPD : MMSI remplacé par un SHA-256 salé, irréversible sans le sel."""
    return df.withColumn("mmsi_hash", F.sha2(F.concat(F.lit(SALT), F.col("mmsi").cast("string")), 256)).drop("mmsi")


def port_status(positions: DataFrame, count_distinct) -> DataFrame:
    """Navires présents et à l'arrêt (< 1 nœud) par zone, sur des fenêtres de 15 min avec un pas de 5 min.

    Même définition pour les deux chemins. Seul le comptage change : exact en batch (`count_distinct`),
    approché en temps réel (`approx_count_distinct`), car Spark n'autorise pas le comptage exact sur un flux.
    """
    return (positions.where(F.col("zone").isNotNull())
            .groupBy(F.window("ts", WINDOW, SLIDE), "site", "zone")
            .agg(count_distinct("mmsi_hash").alias("n_vessels"),
                 count_distinct(F.when(F.col("sog") < 1, F.col("mmsi_hash"))).alias("n_stopped"))
            .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                    "site", "zone", "n_vessels", "n_stopped"))
