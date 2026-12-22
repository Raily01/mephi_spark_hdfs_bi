from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

from pipeline import build_mart, load_clickhouse, load_postgres

with DAG(
    dag_id="citybikes",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
) as dag:
    postgres = PythonOperator(task_id="load_postgres", python_callable=load_postgres)
    hdfs = PythonOperator(task_id="build_mart", python_callable=build_mart)
    clickhouse = PythonOperator(task_id="load_clickhouse", python_callable=load_clickhouse)
    postgres >> hdfs >> clickhouse
