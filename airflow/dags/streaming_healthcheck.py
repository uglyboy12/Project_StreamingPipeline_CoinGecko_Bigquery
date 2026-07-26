from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from datetime import datetime, timedelta
import pandas as pd

default_args = {"retries": 1, "retry_delay": timedelta(minutes=2)}


def check_streaming_freshness():
    hook = BigQueryHook(gcp_conn_id="google_cloud_default")

    query = """
        SELECT TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(ingested_at), MINUTE) AS lag_minutes
        FROM `crypto-pipeline-project-502009.crypto_dw.raw_prices`
        WHERE ingested_date >= CURRENT_DATE()
    """

    result = hook.get_pandas_df(query, dialect="standard")

    lag = result["lag_minutes"].iloc[0]

    if pd.isna(lag) or lag > 5:
        raise ValueError(f"[HEALTHCHECK] Streaming job kemungkinan berhenti! Lag: {lag} menit")

    print(f"[HEALTHCHECK] OK. Data terakhir masuk {lag} menit lalu.")


with DAG(
    dag_id="streaming_healthcheck",
    schedule_interval="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["crypto", "monitoring"],
) as dag:
    check_freshness = PythonOperator(
        task_id="check_streaming_freshness",
        python_callable=check_streaming_freshness,
    )