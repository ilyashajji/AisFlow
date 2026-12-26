"""Couche Gold : indicateurs métier prêts pour Superset / Grafana / ML.

Tables produites (Delta, dans lake/gold/) :
- traffic_daily       : navires et messages par jour x site/zone x catégorie
- density_grid        : grille 0,01° x jour x catégorie (où les navires s'accumulent)
- anchorage_episodes  : épisodes d'attente au mouillage -> entrée au port (temps d'attente)
- port_daily_kpi      : par site et par jour : navires au mouillage, attente médiane/p90, escales
- wait_cube           : cube Spark SQL (GROUP BY CUBE site x catégorie x mois)
- vessel_day_features : profil de comportement navire-jour (entrée du modèle d'anomalies)
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from ais.common import GOLD, SILVER, spark

ANCH_GAP_S = 6 * 3600          # coupure d'épisode si plus de 6 h sans ping au mouillage
PORT_WINDOW_S = 24 * 3600      # entrée au port attendue dans les 24 h après le dernier ping au mouillage


def save(df, name, partition=None):
    w = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition:
        w = w.partitionBy(partition)
    w.save(str(GOLD / name))
    print(f"[gold] {name}: {df.sparkSession.read.format('delta').load(str(GOLD / name)).count():,} lignes")


def run():
    s = spark("ais-gold")
    p = s.read.format("delta").load(SILVER).where(~F.col("is_jump"))
    p.createOrReplaceTempView("silver")

    # 1. trafic journalier ---------------------------------------------------
    traffic = (p.groupBy("event_date", F.coalesce("site", F.lit("HORS_ZONE")).alias("site"),
                         F.coalesce("zone", F.lit("HORS_ZONE")).alias("zone"), "ship_category")
                .agg(F.countDistinct("mmsi_hash").alias("n_vessels"), F.count("*").alias("n_messages"),
                     F.round(F.avg("sog"), 2).alias("avg_sog")))
    save(traffic, "traffic_daily")

    # 2. grille de densité ---------------------------------------------------
    grid = (p.withColumn("cell_lat", F.round(F.floor(F.col("lat") / 0.01) * 0.01 + 0.005, 3))
              .withColumn("cell_lon", F.round(F.floor(F.col("lon") / 0.01) * 0.01 + 0.005, 3))
              .groupBy("event_date", "cell_lat", "cell_lon", "ship_category")
              .agg(F.countDistinct("mmsi_hash").alias("n_vessels"), F.count("*").alias("n_messages"),
                   F.round(F.avg(F.when(F.col("sog") < 0.5, 1).otherwise(0)), 3).alias("share_stationary")))
    save(grid, "density_grid", "event_date")

    # 3. épisodes d'attente au mouillage (cargos + tankers) -------------------
    big = p.where(F.col("ship_category").isin("cargo", "tanker"))
    anch = big.where((F.col("zone_kind") == "ANCH") & (F.col("sog") < 1))
    w = Window.partitionBy("mmsi_hash", "site").orderBy("ts")
    anch = (anch.withColumn("brk", F.when(F.col("ts").cast("long") - F.lag("ts").over(w).cast("long") > ANCH_GAP_S, 1)
                                   .otherwise(0))
                .withColumn("ep", F.sum("brk").over(w)))
    ep = (anch.groupBy("mmsi_hash", "site", "ep")
              .agg(F.min("ts").alias("t_anchor_start"), F.max("ts").alias("t_anchor_end"),
                   F.count("*").alias("n_pings"), F.first("ship_category").alias("ship_category"),
                   F.max("ship_type").alias("ship_type"), F.max("length_m").alias("length_m"),
                   F.max("beam_m").alias("beam_m"), F.max("draught_m").alias("draught_m"),
                   F.avg("lat").alias("anch_lat"), F.avg("lon").alias("anch_lon")))
    port = big.where(F.col("zone_kind") == "PORT").select(
        F.col("mmsi_hash").alias("pm"), F.col("site").alias("ps"), F.col("ts").alias("pts"))
    entry = (ep.join(port, (ep.mmsi_hash == port.pm) & (ep.site == port.ps) & (port.pts > ep.t_anchor_end) &
                     (port.pts <= ep.t_anchor_end + F.expr(f"INTERVAL {PORT_WINDOW_S} SECONDS")), "left")
               .groupBy("mmsi_hash", "site", "ep").agg(F.min("pts").alias("t_port_entry")))
    ep = (ep.join(entry, ["mmsi_hash", "site", "ep"])
            .withColumn("wait_hours", F.round((F.col("t_port_entry").cast("long")
                                               - F.col("t_anchor_start").cast("long")) / 3600, 2))
            .withColumn("entered_port", F.col("t_port_entry").isNotNull())
            .withColumn("arrival_hour", F.hour("t_anchor_start"))
            .withColumn("arrival_dow", F.dayofweek("t_anchor_start"))
            .withColumn("month", F.date_format("t_anchor_start", "yyyy-MM"))
            .withColumn("event_date", F.to_date("t_anchor_start")))
    # congestion à l'arrivée : nombre d'autres navires au mouillage du même site à cet instant
    o = ep.select(F.col("site").alias("s2"), F.col("mmsi_hash").alias("m2"),
                  F.col("t_anchor_start").alias("a2"), F.col("t_anchor_end").alias("b2"))
    cong = (ep.join(o, (ep.site == o.s2) & (ep.mmsi_hash != o.m2) &
                    (o.a2 <= ep.t_anchor_start) & (o.b2 >= ep.t_anchor_start), "left")
              .groupBy("mmsi_hash", "site", "ep").agg(F.countDistinct("m2").alias("queue_at_arrival")))
    # visites au port des 7 derniers jours (charge du terminal)
    ep = ep.join(cong, ["mmsi_hash", "site", "ep"]).drop("ep")
    save(ep, "anchorage_episodes")
    ep = s.read.format("delta").load(str(GOLD / "anchorage_episodes"))
    ep.createOrReplaceTempView("episodes")

    # 4. KPI portuaires journaliers ------------------------------------------
    kpi = s.sql("""
      WITH anch AS (SELECT event_date, site, count(DISTINCT mmsi_hash) n_at_anchor
                    FROM silver WHERE zone_kind='ANCH' AND sog<1 AND ship_category IN ('cargo','tanker')
                    GROUP BY 1,2),
           prt  AS (SELECT event_date, site, count(DISTINCT mmsi_hash) n_in_port
                    FROM silver WHERE zone_kind='PORT' AND ship_category IN ('cargo','tanker') GROUP BY 1,2),
           w    AS (SELECT to_date(t_port_entry) event_date, site, count(*) n_berthings_after_wait,
                           percentile_approx(wait_hours,0.5) median_wait_h, percentile_approx(wait_hours,0.9) p90_wait_h
                    FROM episodes WHERE entered_port GROUP BY 1,2)
      SELECT coalesce(a.event_date,p.event_date) event_date, coalesce(a.site,p.site) site,
             coalesce(n_at_anchor,0) n_at_anchor, coalesce(n_in_port,0) n_in_port,
             coalesce(n_berthings_after_wait,0) n_berthings_after_wait, median_wait_h, p90_wait_h
      FROM anch a FULL OUTER JOIN prt p ON a.event_date=p.event_date AND a.site=p.site
      LEFT JOIN w ON w.event_date=coalesce(a.event_date,p.event_date) AND w.site=coalesce(a.site,p.site)""")
    save(kpi, "port_daily_kpi")

    # 5. cube OLAP -----------------------------------------------------------
    cube = s.sql("""
      SELECT coalesce(site,'TOUS') site, coalesce(ship_category,'TOUS') ship_category, coalesce(month,'TOUS') month,
             count(*) n_episodes, round(avg(wait_hours),1) avg_wait_h,
             percentile_approx(wait_hours,0.5) median_wait_h, percentile_approx(wait_hours,0.9) p90_wait_h,
             round(avg(queue_at_arrival),1) avg_queue
      FROM episodes WHERE entered_port
      GROUP BY CUBE(site, ship_category, month)""")
    save(cube, "wait_cube")

    # 6. profil navire-jour (anomalies) --------------------------------------
    pa = s.read.format("delta").load(SILVER)  # on garde les sauts : c'est un signal d'anomalie
    wv = Window.partitionBy("mmsi_hash", "event_date").orderBy("ts")
    # trous AIS mesurés à l'intérieur de la journée (une sortie de la zone d'étude n'est pas un trou)
    pa = (pa.withColumn("dcog", F.abs(((F.col("cog") - F.lag("cog").over(wv) + 540) % 360) - 180))
            .withColumn("gap_s", F.col("ts").cast("long") - F.lag("ts").over(wv).cast("long")))
    feat = (pa.groupBy("mmsi_hash", "event_date")
              .agg(F.first("ship_category").alias("ship_category"),
                   F.count("*").alias("n_msgs"),
                   F.round(F.avg("sog"), 2).alias("sog_mean"), F.round(F.stddev("sog"), 2).alias("sog_std"),
                   F.round(F.max("sog"), 2).alias("sog_max"),
                   F.round(F.sum(F.when(~F.col("is_jump"), F.col("step_nm"))), 1).alias("dist_nm"),
                   F.round(F.avg("dcog"), 1).alias("turn_mean_deg"),
                   F.sum(F.when(F.col("gap_s") > 7200, 1).otherwise(0)).alias("n_gaps_2h"),
                   F.round(F.max("gap_s") / 3600, 2).alias("max_gap_h"),
                   F.sum(F.col("is_jump").cast("int")).alias("n_jumps"),
                   F.round(F.avg(F.when((F.col("sog") < 1) & F.col("zone").isNull(), 1).otherwise(0)), 3)
                    .alias("share_stopped_offzone"),
                   F.round(F.avg(F.col("zone").isNotNull().cast("int")), 3).alias("share_in_port_zones"),
                   F.round(F.max("lat") - F.min("lat"), 3).alias("lat_span"),
                   F.round(F.max("lon") - F.min("lon"), 3).alias("lon_span"))
              .where(F.col("n_msgs") >= 6))
    save(feat.fillna(0, subset=["sog_std", "turn_mean_deg", "max_gap_h", "dist_nm"]), "vessel_day_features",
         None)


if __name__ == "__main__":
    run()
