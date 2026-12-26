"""Modèle 2 : détection de comportements anormaux (Spark MLlib KMeans) suivie dans MLflow.

Entrée : gold/vessel_day_features (un profil par navire et par jour).
Méthode : variables transformées (log1p) puis standardisées ; k = 3 groupes (en route, à l'arrêt, activité mixte),
silhouettes de k = 3 à 10 gardées dans MLflow pour comparaison ; 10 tirages initiaux, on garde celui de plus faible inertie ;
score d'anomalie = distance au centroïde, seuil = 99e centile -> ~1 % des navire-jours signalés.
Explicabilité : pour chaque alerte, la variable la plus éloignée de la moyenne (z-score)
et des règles métier lisibles (trou AIS > 2 h, saut de position, arrêt hors zone, vitesse > 30 nœuds).
"""
import json
import os

import mlflow
import mlflow.spark
from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from ais.common import GOLD, REPORTS, ROOT, spark

FEAT = ["n_msgs", "sog_mean", "sog_std", "sog_max", "dist_nm", "turn_mean_deg", "n_gaps_2h", "max_gap_h",
        "n_jumps", "share_stopped_offzone", "share_in_port_zones", "lat_span", "lon_span"]
LOG = {"n_msgs", "dist_nm", "n_gaps_2h", "max_gap_h", "n_jumps", "sog_max", "lat_span", "lon_span"}
# k fixé : les silhouettes de 3 à 10 sont proches et leur maximum change d'une exécution à l'autre (3, 4 ou 8 observés).
K = int(os.environ.get("AIS_KMEANS_K", "3"))
SEEDS = range(42, 52)


def run():
    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", f"sqlite:///{ROOT / 'mlflow.db'}"))
    mlflow.set_experiment("ais_anomalies")
    s = spark("ais-ml-anom")
    df = s.read.format("delta").load(str(GOLD / "vessel_day_features")).fillna(0, subset=FEAT)
    for c in FEAT:
        df = df.withColumn(f"x_{c}", F.log1p(F.greatest(F.col(c), F.lit(0))) if c in LOG else F.col(c).cast("double"))
    df = df.cache()
    vec = VectorAssembler(inputCols=[f"x_{c}" for c in FEAT], outputCol="raw")
    sc = StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True)
    prep = Pipeline(stages=[vec, sc]).fit(df)
    X = prep.transform(df).cache()

    sample = X.sample(0.3, seed=1)
    ev = ClusteringEvaluator(featuresCol="features")
    with mlflow.start_run(run_name="kmeans_anomalies") as run:
        scores = {}
        for k in range(3, 11):
            m = KMeans(k=k, seed=42, featuresCol="features").fit(sample)
            scores[k] = ev.evaluate(m.transform(sample))
            mlflow.log_metric("silhouette", scores[k], step=k)
        k = K
        # Un seul tirage peut s'arrêter sur un mauvais minimum local : meilleur de 10 (équivalent de n_init=10).
        km = min((KMeans(k=k, seed=seed, featuresCol="features").fit(X) for seed in SEEDS),
                 key=lambda m: m.summary.trainingCost)
        silhouette = ev.evaluate(km.transform(X))
        centers = [c.tolist() for c in km.clusterCenters()]
        cen = F.array(*[F.array(*[F.lit(v) for v in c]) for c in centers])
        out = (km.transform(X).withColumn("z", vector_to_array("features"))
                 .withColumn("center", cen[F.col("prediction")])
                 .withColumn("anomaly_score", F.sqrt(F.aggregate(
                     F.zip_with("z", "center", lambda a, b: (a - b) * (a - b)), F.lit(0.0), lambda acc, x: acc + x))))
        thr = out.approxQuantile("anomaly_score", [0.99], 0.0005)[0]
        absz = F.transform("z", lambda v: F.abs(v))
        names = F.array(*[F.lit(c) for c in FEAT])
        out = (out.withColumn("is_anomaly", F.col("anomaly_score") >= thr)
                  .withColumn("top_feature", names[F.array_position(absz, F.array_max(absz)) - 1])
                  .withColumn("rule_ais_gap", F.col("max_gap_h") > 2)
                  .withColumn("rule_position_jump", F.col("n_jumps") > 0)
                  .withColumn("rule_stopped_offzone", F.col("share_stopped_offzone") > 0.5)
                  .withColumn("rule_speed_gt30", F.col("sog_max") > 30)
                  .withColumnRenamed("prediction", "cluster")
                  .select("mmsi_hash", "event_date", "ship_category", "cluster", F.round("anomaly_score", 3).alias("anomaly_score"),
                          "is_anomaly", "top_feature", "rule_ais_gap", "rule_position_jump", "rule_stopped_offzone",
                          "rule_speed_gt30", *FEAT))
        out.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(str(GOLD / "vessel_anomalies"))
        a = s.read.format("delta").load(str(GOLD / "vessel_anomalies"))
        prof = (a.groupBy("cluster").agg(F.count("*").alias("n"), *[F.round(F.avg(c), 2).alias(c) for c in
                ["sog_mean", "dist_nm", "max_gap_h", "share_stopped_offzone", "share_in_port_zones", "n_jumps"]])
                 .orderBy("cluster").toPandas())
        an = a.where("is_anomaly")
        res = {"run_id": run.info.run_id, "k": k, "silhouette": scores, "silhouette_final": silhouette,
               "inertia": km.summary.trainingCost, "threshold_p99": thr,
               "n_vessel_days": a.count(), "n_anomalies": an.count(),
               "n_vessels_flagged": an.select("mmsi_hash").distinct().count(),
               "top_features": {r[0]: r[1] for r in an.groupBy("top_feature").count().orderBy(F.desc("count")).collect()},
               "anomalies_by_category": {r[0]: r[1] for r in an.groupBy("ship_category").count().collect()},
               "rules_among_anomalies": {c: an.where(F.col(c)).count() for c in
                                         ["rule_ais_gap", "rule_position_jump", "rule_stopped_offzone", "rule_speed_gt30"]},
               "rules_overall": {c: a.where(F.col(c)).count() for c in
                                 ["rule_ais_gap", "rule_position_jump", "rule_stopped_offzone", "rule_speed_gt30"]},
               "cluster_profiles": prof.to_dict(orient="records")}
        mlflow.log_params({"k": k, "features": ",".join(FEAT), "threshold_quantile": 0.99})
        mlflow.log_metrics({"silhouette_final": silhouette, "inertia": km.summary.trainingCost, "n_anomalies": res["n_anomalies"], "threshold": thr})
        mlflow.spark.log_model(km, artifact_path="kmeans")
        mlflow.log_dict(res, "results.json")
    (REPORTS / "ml_anomalies.json").write_text(json.dumps(res, indent=1, default=str))
    print(json.dumps(res, indent=1, default=str))


if __name__ == "__main__":
    import mlflow.spark  # noqa: F401
    run()
