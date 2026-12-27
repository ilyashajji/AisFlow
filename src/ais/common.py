"""Outils partagés : session Spark/Delta, chemins du lakehouse, zones portuaires."""
import os
from pathlib import Path

import yaml
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession, Column
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]
LAKE = Path(os.environ.get("AIS_LAKE", ROOT / "lake"))
BRONZE = str(LAKE / "bronze" / "ais_positions")
SILVER = str(LAKE / "silver" / "ais_positions")
GOLD = LAKE / "gold"
REPLAY_INFO = LAKE / "_replay.json"  # journée rejouée et décalage appliqué (absent si le flux est réel)
REPORTS = Path(os.environ.get("AIS_REPORTS", ROOT / "reports"))

# Sel de pseudonymisation (RGPD) : à fournir via variable d'environnement / secret Airflow.
SALT = os.environ.get("AIS_MMSI_SALT", "change-me-in-production")


# Connecteurs Spark ajoutés à Delta (mis en cache dans l'image Docker par `python -m ais.common`)
PKG_KAFKA = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"
PKG_POSTGRES = "org.postgresql:postgresql:42.7.7"


def spark(app: str = "ais", packages: list | None = None) -> SparkSession:
    b = (SparkSession.builder.appName(app)
         .master(os.environ.get("SPARK_MASTER", "local[*]"))
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.shuffle.partitions", os.environ.get("AIS_SHUFFLE", "16"))
         .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "6g")))
    s = configure_spark_with_delta_pip(b, extra_packages=packages or []).getOrCreate()
    s.sparkContext.setLogLevel("WARN")
    return s


def zones() -> dict:
    with open(ROOT / "conf" / "zones.yaml", encoding="utf-8") as f:
        return yaml.safe_load(f)["zones"]


def zone_col(lat: str = "lat", lon: str = "lon") -> Column:
    """Colonne 'zone' (TM_PORT, TM_ANCH, ...) ou NULL hors zone."""
    expr = None
    for name, z in zones().items():
        a, b, c, d = z["bbox"]
        cond = F.col(lat).between(a, b) & F.col(lon).between(c, d)
        expr = F.when(cond, F.lit(name)) if expr is None else expr.when(cond, F.lit(name))
    return expr.otherwise(F.lit(None))


def haversine_nm(lat1, lon1, lat2, lon2) -> Column:
    r = F.radians
    a = (F.pow(F.sin((r(lat2) - r(lat1)) / 2), 2)
         + F.cos(r(lat1)) * F.cos(r(lat2)) * F.pow(F.sin((r(lon2) - r(lon1)) / 2), 2))
    return 2 * 3440.065 * F.asin(F.sqrt(a))


if __name__ == "__main__":  # préchargement des JAR à la construction de l'image
    spark("prechargement", packages=[PKG_KAFKA, PKG_POSTGRES]).stop()
