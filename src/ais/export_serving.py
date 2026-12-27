"""Publication de la couche serving : tables Gold Delta -> PostgreSQL (Superset/Grafana) et fichiers JSON/CSV.

Superset et Grafana interrogent PostgreSQL (schéma `ais_gold`). Sans base configurée
(variable AIS_PG_URL absente), seuls les exports fichiers sont produits (démo hors ligne).
"""
import json
import os

from pyspark.sql import functions as F

from ais.common import GOLD, PKG_POSTGRES, REPORTS, spark

TABLES = ["traffic_daily", "port_daily_kpi", "wait_cube", "anchorage_episodes", "vessel_anomalies"]


def to_postgres(df, table, truncate=False):
    """Remplace le contenu de ais_gold.<table>. `truncate` garde la définition existante de la table."""
    (df.write.format("jdbc").option("url", os.environ["AIS_PG_URL"]).option("dbtable", f"ais_gold.{table}")
       .option("user", os.environ.get("AIS_PG_USER", "ais")).option("password", os.environ["AIS_PG_PASSWORD"])
       .option("driver", "org.postgresql.Driver").option("truncate", str(truncate).lower()).mode("overwrite").save())


def run():
    pg = os.environ.get("AIS_PG_URL")  # ex. jdbc:postgresql://postgres:5432/ais
    s = spark("ais-export", packages=[PKG_POSTGRES] if pg else None)
    out = REPORTS / "serving"
    out.mkdir(parents=True, exist_ok=True)
    from delta.tables import DeltaTable
    extra = ["live_port_status"] if DeltaTable.isDeltaTable(s, str(GOLD / "live_port_status")) else []
    for t in TABLES + ["density_grid"] + extra:
        df = s.read.format("delta").load(str(GOLD / t))
        if t == "density_grid":  # agrégat sur toute la période pour la carte
            df = (df.groupBy("cell_lat", "cell_lon", "ship_category")
                    .agg(F.round(F.avg("n_vessels"), 2).alias("avg_daily_vessels"),
                         F.sum("n_messages").alias("n_messages"),
                         F.round(F.avg("share_stationary"), 3).alias("share_stationary")))
        if t == "vessel_anomalies":
            df = df.where("is_anomaly")
        if pg and t != "live_port_status":  # cette table-là est écrite en continu par la couche speed
            to_postgres(df, t)
        df.toPandas().to_csv(out / f"{t}.csv", index=False)
        print(f"[serving] {t}: {df.count():,} lignes")


if __name__ == "__main__":
    run()
