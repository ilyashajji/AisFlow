"""Couche Silver : nettoyage, normalisation, pseudonymisation RGPD, enrichissement zones.

Règles (documentées dans docs/regles_qualite.md) :
- valeurs sentinelles AIS -> NULL (SOG 102.3, COG 360, HEADING 511, NAVSTAT 15, TYPE/DRAUGHT/IMO 0)
- MMSI hors 9 chiffres et coordonnées impossibles -> rejetés
- doublons (MMSI, horodatage) -> un seul message conservé
- plaisance/voile (TYPE 36, 37) exclus (données potentiellement personnelles)
- MMSI remplacé par SHA-256 salé ; indicatif d'appel supprimé
- sauts de position (vitesse implicite > 60 nœuds) marqués is_jump
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from ais.common import BRONZE, SALT, SILVER, haversine_nm, spark, zone_col, zones


def category(t):
    return (F.when(t.between(70, 79), "cargo").when(t.between(80, 89), "tanker")
            .when(t.between(60, 69), "passenger").when(t == 30, "fishing")
            .when(t.isin(31, 32, 52), "tug").when(t.between(50, 59), "service")
            .when(t.isNull(), "unknown").otherwise("other"))


def run() -> int:
    s = spark("ais-silver")
    b = s.read.format("delta").load(BRONZE)
    n_in = b.count()

    df = (b.select(
            F.col("MMSI").cast("long").alias("mmsi"),
            F.col("TSTAMP").cast("timestamp").alias("ts"),
            F.col("LATITUDE").alias("lat"), F.col("LONGITUDE").alias("lon"),
            F.when(F.col("SOG") < 102.3, F.col("SOG")).alias("sog"),
            F.when(F.col("COG") < 360, F.col("COG")).alias("cog"),
            F.when(F.col("HEADING") < 360, F.col("HEADING")).cast("int").alias("heading"),
            F.when(F.col("NAVSTAT") < 15, F.col("NAVSTAT")).cast("int").alias("navstat"),
            F.when(F.col("TYPE").between(1, 99), F.col("TYPE")).cast("int").alias("ship_type"),
            F.when(F.col("IMO") > 0, F.col("IMO")).cast("long").alias("imo"),
            F.trim("NAME").alias("name"),
            F.when((F.col("A") + F.col("B")).between(5, 460), F.col("A") + F.col("B")).alias("length_m"),
            F.when((F.col("C") + F.col("D")).between(2, 70), F.col("C") + F.col("D")).alias("beam_m"),
            F.when(F.col("DRAUGHT").between(0.5, 25.5), F.col("DRAUGHT")).alias("draught_m"),
            F.upper(F.trim("DEST")).alias("destination"),
            "event_date")
          .where(F.col("mmsi").between(100000000, 999999999))
          .where(F.col("lat").between(-90, 90) & F.col("lon").between(-180, 180))
          .where(~F.coalesce(F.col("ship_type").isin(36, 37), F.lit(False)))
          .dropDuplicates(["mmsi", "ts"]))

    # statique navire : le type/dimensions manquent sur les messages de position -> propagation par navire
    w_all = Window.partitionBy("mmsi")
    for c in ["ship_type", "length_m", "beam_m", "imo"]:
        df = df.withColumn(c, F.coalesce(F.col(c), F.max(c).over(w_all)))
    df = df.where(~F.coalesce(F.col("ship_type").isin(36, 37), F.lit(False)))

    w = Window.partitionBy("mmsi").orderBy("ts")
    dt = F.col("ts").cast("long") - F.lag("ts").over(w).cast("long")
    dist = haversine_nm(F.lag("lat").over(w), F.lag("lon").over(w), F.col("lat"), F.col("lon"))
    df = (df.withColumn("dt_s", dt).withColumn("step_nm", dist)
            .withColumn("is_jump", F.coalesce((F.col("dt_s") >= 60) &
                                              (F.col("step_nm") / (F.col("dt_s") / 3600) > 60), F.lit(False))))

    zmap = F.create_map(*[x for k, v in zones().items() for x in (F.lit(k), F.lit(v["site"]))])
    df = (df.withColumn("zone", zone_col())
            .withColumn("site", zmap[F.col("zone")])
            .withColumn("zone_kind", F.split("zone", "_").getItem(1))
            .withColumn("ship_category", category(F.col("ship_type")))
            # RGPD : pseudonymisation irréversible sans le sel
            .withColumn("mmsi_hash", F.sha2(F.concat(F.lit(SALT), F.col("mmsi").cast("string")), 256))
            .withColumn("name", F.when(F.col("ship_category").isin("cargo", "tanker", "passenger"), F.col("name")))
            .drop("mmsi"))

    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
      .partitionBy("event_date").save(SILVER)
    n_out = s.read.format("delta").load(SILVER).count()
    print(f"[silver] {n_in:,} lignes bronze -> {n_out:,} lignes silver ({100*(1-n_out/n_in):.1f} % rejetées)")
    return n_out


if __name__ == "__main__":
    run()
