"""DAG Airflow : couche batch de l'architecture Lambda (exécution quotidienne à 02:00 UTC).

landing (NiFi) -> bronze -> silver -> porte qualité GE -> gold -> [ML attente, ML anomalies] -> rafraîchissement Superset
gold -> réconciliation : les fenêtres du temps réel sont comparées à celles du batch, qui les remplacent.
Le modèle d'attente est ré-entraîné le lundi, au premier passage (aucun modèle enregistré) et à chaque
lancement manuel ; les autres jours seule la détection d'anomalies tourne.
Source : AIS_BATCH_SRC (fichier historique, en local) ou, si la variable est vide, le fichier du jour déposé par NiFi.
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import ShortCircuitOperator

ENV = "cd /opt/ais && PYTHONPATH=src "
SRC = os.environ.get("AIS_BATCH_SRC") or "/data/landing/{{ ds }}_ais.parquet"
MODEL = "/opt/ais/lake/models/wait_time_gbt"


def must_retrain(ds, dag_run, **_):
    return (dag_run.run_type == "manual" or not os.path.exists(MODEL)
            or datetime.fromisoformat(ds).weekday() == 0)


default_args = {"owner": "equipe-ais", "retries": 1, "retry_delay": timedelta(minutes=1)}

with DAG(
    dag_id="ais_batch_pipeline",
    start_date=datetime(2026, 5, 14),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["ais", "lambda", "batch"],
    doc_md=__doc__,
) as dag:
    bronze = BashOperator(task_id="bronze_ingest",
                          bash_command=ENV + f"python -m ais.bronze_ingest --src {SRC}")
    silver = BashOperator(task_id="silver_clean", bash_command=ENV + "python -m ais.silver_clean")
    quality = BashOperator(task_id="quality_gate", bash_command=ENV + "python -m ais.quality")  # exit 1 => DAG stoppé
    gold = BashOperator(task_id="gold_build", bash_command=ENV + "python -m ais.gold_build")
    weekly = ShortCircuitOperator(task_id="is_retrain_day",
                                  python_callable=must_retrain,
                                  ignore_downstream_trigger_rules=False)
    ml_wait = BashOperator(task_id="train_wait_time_gbt", bash_command=ENV + "python -m ais.ml_wait_time")
    ml_anom = BashOperator(task_id="score_anomalies_kmeans", bash_command=ENV + "python -m ais.ml_anomalies")
    export = BashOperator(task_id="export_serving", bash_command=ENV + "python -m ais.export_serving",
                          trigger_rule="none_failed")

    reconcile = BashOperator(task_id="reconcile_lambda", bash_command=ENV + "python -m ais.reconcile")

    bronze >> silver >> quality >> gold
    gold >> weekly >> ml_wait >> export
    gold >> ml_anom >> export
    gold >> reconcile
