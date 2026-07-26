# Rekap Harian (jam 00:05 setiap hari)
from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from datetime import datetime

with DAG(
    dag_id="daily_crypto_summary",
    schedule_interval="5 0 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["crypto", "batch"],
) as dag:
    daily_summary = BigQueryInsertJobOperator(
        task_id="build_daily_summary",
        configuration={
            "query": {
                "query": """
                    CREATE OR REPLACE TABLE
                    `crypto-pipeline-project-502009.crypto_dw.daily_summary`
                    PARTITION BY summary_date AS
                    SELECT
                      ingested_date AS summary_date,
                      coin_id,
                      AVG(price) AS avg_price,
                      MAX(price) AS max_price,
                      MIN(price) AS min_price,
                      COUNTIF(is_volatile) AS volatile_events
                    FROM `crypto-pipeline-project-502009.crypto_dw.raw_prices`
                    WHERE ingested_date = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
                    GROUP BY summary_date, coin_id
                """,
                "useLegacySql": False,
            }
        },
    )