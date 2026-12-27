"""Couche speed - consommateur : Kafka `ais.raw` -> Spark Structured Streaming.

Trois sorties :
1. Delta `lake/bronze/ais_stream` (append, checkpoint => exactly-once) : trace des positions reçues.
2. Delta `lake/gold/live_port_status` : navires au mouillage / au port par site, fenêtres de 15 min
   glissantes (watermark 30 min), écrites une fois la fenêtre close. Le batch les compare aux siennes (`ais.reconcile`).
3. PostgreSQL `ais_gold.live_port_status` (si AIS_PG_URL est défini) : mêmes fenêtres, mises à jour à chaque
   micro-lot par foreachBatch, y compris la fenêtre en cours. C'est ce que lit Grafana.
Les règles de nettoyage, la pseudonymisation et les fenêtres sont celles de la couche batch (ais.rules).
"""
import os
import time

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

from ais.common import LAKE, PKG_KAFKA, spark
from ais.rules import add_zone, clean_positions, port_status, pseudonymise

SCHEMA = StructType([StructField("MMSI", LongType()), StructField("TSTAMP", StringType()),
                     StructField("LATITUDE", DoubleType()), StructField("LONGITUDE", DoubleType()),
                     StructField("SOG", DoubleType()), StructField("COG", DoubleType()),
                     StructField("HEADING", DoubleType()), StructField("NAVSTAT", DoubleType()),
                     StructField("TYPE", DoubleType()), StructField("NAME", StringType())])


TRIGGER = os.environ.get("AIS_TRIGGER", "10 seconds")


def upsert_postgres(batch, _batch_id):
    """Écrit les fenêtres modifiées dans PostgreSQL (quelques dizaines de lignes par micro-lot)."""
    rows = [tuple(r) for r in batch.collect()]
    if not rows:
        return
    import psycopg2
    from psycopg2.extras import execute_values
    con = psycopg2.connect(os.environ["AIS_PG_URL"].removeprefix("jdbc:"), user=os.environ.get("AIS_PG_USER", "ais"),
                           password=os.environ["AIS_PG_PASSWORD"])
    with con, con.cursor() as cur:
        execute_values(cur, """INSERT INTO ais_gold.live_port_status
            (window_start, window_end, site, zone, n_vessels, n_stopped) VALUES %s
            ON CONFLICT (window_start, zone) DO UPDATE SET n_vessels = excluded.n_vessels,
            n_stopped = excluded.n_stopped, updated_at = now()""", rows)
    con.close()


def run():
    s = spark("ais-speed", packages=[PKG_KAFKA])
    raw = (s.readStream.format("kafka")
           .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
           .option("subscribe", "ais.raw").option("startingOffsets", os.environ.get("AIS_STARTING_OFFSETS", "latest")).load())
    msg = raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("m"), "timestamp").select("m.*")
    # ISO (rejeu) ou "2026-12-25 10:00:00.123 +0000 UTC" (aisstream) : toujours en UTC
    ts = F.try_to_timestamp(F.regexp_replace(F.substring("TSTAMP", 1, 19), "T", " "))
    clean = (pseudonymise(add_zone(clean_positions(msg, ts)))
             .select("mmsi_hash", "ts", "lat", "lon", "sog", "navstat", "zone", "site",
                     F.to_date("ts").alias("event_date")))

    q1 = (clean.writeStream.format("delta").outputMode("append").trigger(processingTime=TRIGGER)
          .option("checkpointLocation", str(LAKE / "_checkpoints" / "ais_stream"))
          .partitionBy("event_date").start(str(LAKE / "bronze" / "ais_stream")))

    live = port_status(clean.withWatermark("ts", "30 minutes"), F.approx_count_distinct)
    q2 = (live.writeStream.format("delta").outputMode("append").trigger(processingTime=TRIGGER)
          .option("checkpointLocation", str(LAKE / "_checkpoints" / "live_port_status"))
          .start(str(LAKE / "gold" / "live_port_status")))
    queries = [q1, q2]
    if os.environ.get("AIS_PG_URL"):
        queries.append(live.writeStream.foreachBatch(upsert_postgres).outputMode("update")
                       .trigger(processingTime=TRIGGER)
                       .option("checkpointLocation", str(LAKE / "_checkpoints" / "live_postgres")).start())
    while not all(q.lastProgress for q in queries):  # premier micro-lot passé : les offsets de départ sont fixés
        if any(q.exception() for q in queries):
            break
        time.sleep(1)
    print("[speed] prêt : en attente de messages sur ais.raw")
    timeout = os.environ.get("AIS_STREAM_TIMEOUT_S")  # démo : arrêt automatique
    s.streams.awaitAnyTermination(int(timeout) if timeout else None)
    for q in queries:
        q.stop()


if __name__ == "__main__":
    run()
