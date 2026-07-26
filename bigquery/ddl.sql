--  perintah SQL buat bikin struktur tabel di BigQuery, sebelum data mulai masuk.
-- Jalankan lewat bq CLI, BigQuery Console, atau Airflow BigQueryInsertJobOperator

-- Satu baris per event (per coin per poll)
CREATE TABLE IF NOT EXISTS `crypto-pipeline-project-502009.crypto_dw.raw_prices` (
  coin_id STRING,
  currency STRING,
  price FLOAT64,
  market_cap FLOAT64,
  volume_24h FLOAT64,
  change_24h_pct FLOAT64,
  is_volatile BOOL,
  market_cap_tier STRING,
  price_idr FLOAT64,
  ingested_at TIMESTAMP,
  event_time TIMESTAMP,
  ingested_date DATE
)
PARTITION BY ingested_date
CLUSTER BY coin_id, is_volatile
OPTIONS (
  partition_expiration_days = 90,
  description = "Data harga crypto mentah per event dari CoinGecko"
);

-- --- Table: agg_prices ---
CREATE TABLE IF NOT EXISTS `crypto-pipeline-project-502009.crypto_dw.agg_prices` (
  window_start TIMESTAMP,
  window_end TIMESTAMP,
  coin_id STRING,
  currency STRING,
  avg_price FLOAT64,
  max_price FLOAT64,
  min_price FLOAT64,
  avg_change_24h FLOAT64,
  total_volume FLOAT64,
  event_count INT64,
  window_date DATE
)
PARTITION BY window_date
CLUSTER BY coin_id
OPTIONS (
  description = "Agregasi windowed 5 menit dari raw_prices"
);

-- --- Table: alerts ---
CREATE TABLE IF NOT EXISTS `crypto-pipeline-project-502009.crypto_dw.alerts` (
  coin_id STRING,
  currency STRING,
  price FLOAT64,
  change_24h_pct FLOAT64,
  alert_type STRING,
  alert_threshold FLOAT64,
  ingested_at TIMESTAMP,
  ingested_date DATE
)
PARTITION BY ingested_date
CLUSTER BY coin_id, alert_type
OPTIONS (
  partition_expiration_days = 180,
  description = "Event anomali harga (pump/dump) di atas threshold"
);