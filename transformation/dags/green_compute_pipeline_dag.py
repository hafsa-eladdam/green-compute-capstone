from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

PIPELINE_BIN = "/home/airflow/pipeline-venv/bin"

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="green_compute_pipeline",
    default_args=default_args,
    description="Collecte Open-Meteo -> GCS/BigQuery landing, puis dbt build (curated, snapshot, marts, tests)",
    schedule="0 */6 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["green-compute", "capstone", "dbt", "bigquery"],
) as dag:

    collect = BashOperator(
        task_id="collect",
        bash_command=f"cd /opt/airflow/collect && {PIPELINE_BIN}/python main.py",
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd /opt/airflow/dbt && {PIPELINE_BIN}/dbt build --profiles-dir /opt/airflow/dbt",
        retries=0,
    )

    collect >> dbt_build