"""Réconciliation des deux chemins de l'architecture Lambda, dans la couche Gold.

Le temps réel donne vite un résultat approché ; le batch donne plus tard le résultat exact. Ce traitement :
1. recalcule en batch, depuis Silver, les fenêtres déjà publiées par le temps réel (même fonction : rules.port_status) ;
2. mesure l'écart entre les deux, fenêtre par fenêtre et zone par zone ;
3. publie la valeur à retenir : celle du batch dès qu'elle existe, sinon celle du temps réel (colonne `source`).

Sorties : Delta gold/port_status_reconciled, PostgreSQL ais_gold.port_status_reconciled, reports/reconciliation.json.
Lancement : tâche `reconcile_lambda` du DAG, ou `ais.cmd reconcilier` après un rejeu. Rejouable sans doublon.

Pour un rejeu, les heures ont été décalées vers aujourd'hui : on les ramène à la journée d'origine avant de comparer.
"""
import json
import os
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ais.common import GOLD, PKG_POSTGRES, REPLAY_INFO, REPORTS, SILVER, spark
from ais.rules import port_status

TABLE = "port_status_reconciled"
TOLERANCE = 0.10  # écart global au-delà duquel un avertissement est affiché
PG_DDL = f"""CREATE TABLE IF NOT EXISTS ais_gold.{TABLE} (
    window_start timestamp, window_end timestamp, live_window_end timestamp, site text, zone text,
    n_vessels_batch bigint, n_vessels_live bigint, n_stopped_batch bigint, n_stopped_live bigint,
    diff_vessels bigint, diff_stopped bigint, n_vessels bigint, n_stopped bigint, source text)"""


def merge(batch: DataFrame, live: DataFrame, batch_until: int) -> DataFrame:
    """Joint les fenêtres des deux chemins et choisit la valeur à servir.

    `batch_until` : dernier instant couvert par le batch (secondes Unix). Avant lui, une fenêtre absente d'un côté compte pour
    zéro navire ; après lui, le batch n'a encore rien calculé et la valeur du temps réel est gardée.
    """
    keys = ["window_start", "window_end", "site", "zone"]
    rename = lambda df, side: df.select(*keys, F.col("n_vessels").cast("long").alias(f"n_vessels_{side}"),
                                        F.col("n_stopped").cast("long").alias(f"n_stopped_{side}"))
    j = rename(batch, "batch").join(rename(live, "live"), keys, "full")
    covered = F.unix_timestamp("window_end") <= batch_until
    for m in ("n_vessels", "n_stopped"):
        j = (j.withColumn(f"{m}_live", F.coalesce(f"{m}_live", F.lit(0)))
              .withColumn(f"{m}_batch", F.when(covered, F.coalesce(f"{m}_batch", F.lit(0)))))
    return (j.withColumn("diff_vessels", F.col("n_vessels_live") - F.col("n_vessels_batch"))
             .withColumn("diff_stopped", F.col("n_stopped_live") - F.col("n_stopped_batch"))
             .withColumn("n_vessels", F.coalesce("n_vessels_batch", "n_vessels_live"))
             .withColumn("n_stopped", F.coalesce("n_stopped_batch", "n_stopped_live"))
             .withColumn("source", F.when(covered, F.lit("batch")).otherwise(F.lit("temps réel"))))


def summary(rec: DataFrame) -> dict:
    """Indicateurs d'écart, au total et par zone, sur les fenêtres connues des deux chemins."""
    both = rec.where(F.col("source") == "batch")
    agg = [F.count("*").alias("windows"),
           F.sum("n_vessels_batch").alias("batch"), F.sum("n_vessels_live").alias("live"),
           F.sum(F.abs("diff_vessels")).alias("abs_diff"), F.max(F.abs("diff_vessels")).alias("max_diff"),
           F.avg((F.col("diff_vessels") == 0).cast("int")).alias("identical"),
           F.sum("n_stopped_batch").alias("s_batch"), F.sum(F.abs("diff_stopped")).alias("s_abs_diff"),
           F.max(F.abs("diff_stopped")).alias("s_max_diff"),
           F.avg((F.col("diff_stopped") == 0).cast("int")).alias("s_identical")]

    def row(r):
        n = r["windows"]
        if not n:
            return {"windows": 0}
        return {"windows": n,
                "vessels": {"mean_batch": round(r["batch"] / n, 2), "mean_live": round(r["live"] / n, 2),
                            "relative_gap": round(r["abs_diff"] / max(r["batch"], 1), 4),
                            "max_gap": r["max_diff"], "identical_share": round(r["identical"], 4)},
                "stopped": {"mean_batch": round(r["s_batch"] / n, 2),
                            "relative_gap": round(r["s_abs_diff"] / max(r["s_batch"], 1), 4),
                            "max_gap": r["s_max_diff"], "identical_share": round(r["s_identical"], 4)}}

    out = row(both.agg(*agg).first())
    out["by_zone"] = {r["zone"]: row(r) for r in both.groupBy("zone").agg(*agg).orderBy("zone").collect()}
    out["live_only_windows"] = rec.where(F.col("source") != "batch").count()
    return out


def run():
    pg = os.environ.get("AIS_PG_URL")
    s = spark("ais-reconcile", packages=[PKG_POSTGRES] if pg else None)
    path = str(GOLD / "live_port_status")
    live = s.read.format("delta").load(path) if DeltaTable.isDeltaTable(s, path) else None
    if live is None or live.isEmpty():
        print("[réconciliation] aucune fenêtre temps réel close : rien à comparer pour l'instant")
        return None

    info = json.loads(REPLAY_INFO.read_text()) if REPLAY_INFO.exists() else None
    shift = info["shift_s"] if info else 0
    move = lambda c, sec: F.timestamp_seconds(F.unix_timestamp(c) + F.lit(sec))
    live = live.withColumn("window_start", move("window_start", -shift)).withColumn("window_end", move("window_end", -shift))
    # période comparable : fenêtres entières, entre le premier message reçu et la dernière fenêtre close
    lo, hi = live.agg(F.unix_timestamp(F.min("window_start")), F.unix_timestamp(F.max("window_end"))).first()
    if info:
        lo = max(lo, int(datetime.fromisoformat(info["first_ts"]).replace(tzinfo=timezone.utc).timestamp()))
    else:
        lo += 900  # le flux a pu démarrer au milieu des premières fenêtres de 15 min
    inside = (F.unix_timestamp("window_start") >= lo) & (F.unix_timestamp("window_end") <= hi)
    d_lo, d_hi = (datetime.fromtimestamp(x, timezone.utc) for x in (lo, hi))

    silver = s.read.format("delta").load(SILVER)
    until = silver.agg(F.unix_timestamp(F.max("ts"))).first()[0]
    positions = silver.where(~F.col("is_jump")).where(
        F.col("event_date").between(F.lit(d_lo.date()), F.lit(d_hi.date())))
    batch = port_status(positions, F.count_distinct)
    rec = (merge(batch.where(inside), live.where(inside), until)
           .withColumn("live_window_end", move("window_end", shift))
           .select("window_start", "window_end", "live_window_end", "site", "zone", "n_vessels_batch", "n_vessels_live",
                   "n_stopped_batch", "n_stopped_live", "diff_vessels", "diff_stopped", "n_vessels", "n_stopped", "source"))
    (rec.coalesce(1).write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(str(GOLD / TABLE)))
    rec = s.read.format("delta").load(str(GOLD / TABLE))

    res = {"replayed_day": info["day"] if info else None, "from": f"{d_lo:%Y-%m-%d %H:%M}", "to": f"{d_hi:%Y-%m-%d %H:%M}", **summary(rec)}
    REPORTS.mkdir(parents=True, exist_ok=True)
    (REPORTS / "reconciliation.json").write_text(json.dumps(res, indent=1, ensure_ascii=False), encoding="utf-8")
    if pg:
        import psycopg2
        from ais.export_serving import to_postgres
        con = psycopg2.connect(pg.removeprefix("jdbc:"), user=os.environ.get("AIS_PG_USER", "ais"),
                               password=os.environ["AIS_PG_PASSWORD"])
        with con, con.cursor() as cur:
            cur.execute(PG_DDL)
        con.close()
        to_postgres(rec, TABLE, truncate=True)

    print(f"[réconciliation] {res['windows']:,} fenêtres comparées du {d_lo:%d/%m/%Y %H:%M} au {d_hi:%d/%m/%Y %H:%M} (UTC)")
    for name, key in (("navires présents", "vessels"), ("navires à l'arrêt", "stopped")):
        if res["windows"]:
            r = res[key]
            print(f"[réconciliation] {name} : écart {100 * r['relative_gap']:.1f} %, {100 * r['identical_share']:.0f} % "
                  f"de fenêtres identiques, écart maximal {r['max_gap']}")
    if res["windows"] and res["vessels"]["relative_gap"] > TOLERANCE:
        print(f"[réconciliation] ATTENTION : écart supérieur à {100 * TOLERANCE:.0f} %, vérifier le flux")
    return res


if __name__ == "__main__":
    run()
