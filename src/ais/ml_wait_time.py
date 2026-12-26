"""Modèle 1 : prédiction du temps d'attente au mouillage (Spark MLlib GBTRegressor) suivi dans MLflow.

Cible : log1p(wait_hours) des épisodes terminés par une entrée au port.
Validation temporelle : entraînement mai-août, test septembre-octobre (pas de fuite du futur).
Référence (baseline) : médiane du temps d'attente par site et catégorie sur la période d'entraînement.
"""
import json
import os

import mlflow
import mlflow.spark
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import functions as F

from ais.common import GOLD, REPORTS, ROOT, spark

SPLIT = "2026-09-01"
NUM = ["length_m", "beam_m", "draught_m", "arrival_hour", "arrival_dow", "queue_at_arrival", "month_num", "ship_type",
       "recent_median_wait_7d", "recent_berthings_7d", "recent_berthings_1d"]


def add_context(ep):
    """Contexte du port connu à l'arrivée (sans fuite) : attentes et escales terminées dans les 7 jours précédents."""
    h = ep.where("entered_port").select(F.col("site").alias("s2"), F.col("t_port_entry").alias("pe"),
                                        F.col("wait_hours").alias("w2"))
    j = (ep.join(h, (ep.site == h.s2) & (h.pe < ep.t_anchor_start) &
                 (h.pe >= ep.t_anchor_start - F.expr("INTERVAL 7 DAYS")), "left")
           .groupBy("mmsi_hash", "t_anchor_start")
           .agg(F.percentile_approx("w2", 0.5).alias("recent_median_wait_7d"),
                F.count("pe").alias("recent_berthings_7d"),
                F.sum(F.when(h.pe >= ep.t_anchor_start - F.expr("INTERVAL 1 DAY"), 1).otherwise(0))
                 .alias("recent_berthings_1d")))
    return ep.join(j, ["mmsi_hash", "t_anchor_start"], "left")


def metrics(df, pred_col):
    out = {}
    for m in ["mae", "rmse", "r2"]:
        out[f"log_{m}"] = RegressionEvaluator(labelCol="label", predictionCol=pred_col, metricName=m).evaluate(df)
    h = df.select(F.abs(F.expm1(pred_col) - F.col("wait_hours")).alias("ae"))
    out["mae_hours"] = h.agg(F.avg("ae")).first()[0]
    out["median_ae_hours"] = h.approxQuantile("ae", [0.5], 0.001)[0]
    return out


def run():
    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", f"sqlite:///{ROOT / 'mlflow.db'}"))
    mlflow.set_experiment("ais_wait_time")
    s = spark("ais-ml-wait")
    ep = (add_context(s.read.format("delta").load(str(GOLD / "anchorage_episodes")))
            .where("entered_port AND wait_hours > 0")
            .withColumn("label", F.log1p("wait_hours"))
            .withColumn("month_num", F.month("t_anchor_start"))
            .fillna(-1, subset=["length_m", "beam_m", "draught_m", "ship_type", "recent_median_wait_7d"]))
    train, test = ep.where(F.col("t_anchor_start") < SPLIT), ep.where(F.col("t_anchor_start") >= SPLIT)
    # environ 1 000 lignes : une seule partition évite des milliers de tâches minuscules pendant la validation croisée
    train, test = train.coalesce(1).cache(), test.coalesce(1).cache()

    # baseline : médiane par site x catégorie
    base = train.groupBy("site", "ship_category").agg(F.percentile_approx("label", 0.5).alias("baseline"))
    tb = test.join(base, ["site", "ship_category"], "left").fillna(0, subset=["baseline"])

    idx = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in ["site", "ship_category"]]
    ohe = OneHotEncoder(inputCols=["site_idx", "ship_category_idx"], outputCols=["site_ohe", "cat_ohe"])
    vec = VectorAssembler(inputCols=NUM + ["site_ohe", "cat_ohe"], outputCol="features", handleInvalid="keep")
    gbt = GBTRegressor(labelCol="label", featuresCol="features", seed=42)
    pipe = Pipeline(stages=idx + [ohe, vec, gbt])
    grid = (ParamGridBuilder().addGrid(gbt.maxDepth, [2, 3, 5]).addGrid(gbt.maxIter, [50, 100])
            .addGrid(gbt.stepSize, [0.05, 0.1]).build())
    cv = CrossValidator(estimator=pipe, estimatorParamMaps=grid, numFolds=3, seed=42, parallelism=4,
                        evaluator=RegressionEvaluator(labelCol="label", metricName="rmse"))

    with mlflow.start_run(run_name="gbt_wait_time") as run:
        model = cv.fit(train).bestModel
        best = model.stages[-1]
        pred = model.transform(test).join(base, ["site", "ship_category"], "left").fillna(0, subset=["baseline"])
        m_model, m_base = metrics(pred, "prediction"), metrics(tb, "baseline")
        per_site = {}
        for site in ["TANGER_MED", "CASABLANCA"]:
            sub = pred.where(F.col("site") == site)
            if sub.count():
                per_site[site] = {"model": metrics(sub, "prediction"), "baseline": metrics(sub, "baseline")}
        fi = best.featureImportances.toArray().tolist()
        imp = {n: round(v, 4) for n, v in zip(NUM, fi[:len(NUM)])}
        imp["site (one-hot)"] = round(sum(fi[len(NUM):len(NUM) + 2]), 4)
        imp["catégorie (one-hot)"] = round(sum(fi[len(NUM) + 2:]), 4)

        mlflow.log_params({"maxDepth": best.getMaxDepth(), "maxIter": best.getMaxIter(),
                           "stepSize": best.getStepSize(), "split_date": SPLIT,
                           "n_train": train.count(), "n_test": test.count()})
        mlflow.log_metrics({f"test_{k}": v for k, v in m_model.items()})
        mlflow.log_metrics({f"baseline_{k}": v for k, v in m_base.items()})
        mlflow.spark.log_model(model, artifact_path="model")
        res = {"run_id": run.info.run_id, "best_params": {"maxDepth": best.getMaxDepth(), "maxIter": best.getMaxIter(), "stepSize": best.getStepSize()},
               "test": m_model, "baseline": m_base, "per_site": per_site, "feature_importance": imp,
               "n_train": train.count(), "n_test": test.count()}
        mlflow.log_dict(res, "results.json")
    REPORTS.mkdir(parents=True, exist_ok=True)
    (REPORTS / "ml_wait_time.json").write_text(json.dumps(res, indent=1, default=str))
    print(json.dumps(res, indent=1, default=str))
    model.write().overwrite().save(str(GOLD.parent / "models" / "wait_time_gbt"))


if __name__ == "__main__":
    run()
