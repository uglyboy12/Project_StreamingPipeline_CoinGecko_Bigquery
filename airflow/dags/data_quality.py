# Data Quality Check (tiap jam)
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from datetime import datetime, timedelta

def check_null_prices():
    hook = BigQueryHook(gcp_conn_id="google_cloud_default")
    query = """
        SELECT COUNT(*) AS null_count
        FROM `crypto-pipeline-project-502009.crypto_dw.raw_prices`
        WHERE price IS NULL AND ingested_date = CURRENT_DATE()
    """

    df = hook.get_pandas_df(query, dialect="standard")
    if df["null_count"].iloc[0] > 0:
        raise ValueError(f"[DQ] Ditemukan {df['null_count'].iloc[0]} baris dengan price NULL!")

    print("[DQ] OK. Tidak ada null price.")


with DAG(
    dag_id="crypto_data_quality",
    schedule_interval="0 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["crypto", "data-quality"],
) as dag:
    null_check = PythonOperator(
        task_id="check_null_prices",
        python_callable=check_null_prices,
    )