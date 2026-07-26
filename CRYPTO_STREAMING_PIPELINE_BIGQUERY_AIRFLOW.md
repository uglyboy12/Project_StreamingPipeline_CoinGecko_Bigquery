
# 🚀 Streaming Data Engineering Pipeline — Crypto Price Tracker (Kafka → PySpark → BigQuery → Airflow)
project data engineering pipeline buat nge-track harga crypto (Bitcoin, Ethereum, Solana, dll — 10 coin) secara real-time, dari API publik CoinGecko sampai ke data warehouse (BigQuery) yang siap dianalisis/divisualisasikan.

# Alurnya
CoinGecko API (harga crypto)
    → Python Fetcher (ambil data tiap 30 detik)
    → Kafka (jadi "pipa" buat streaming data)
    → PySpark (proses, bersihin, hitung rata-rata per 5 menit, deteksi lonjakan harga)
    → BigQuery (disimpen permanen, jadi 3 tabel: raw_prices, agg_prices, alerts)
    → Airflow (jaga kesehatan pipeline, bikin rekap harian, cek data kotor, beresin data lama)
    → Analisis/Dashboard (Python/Looker Studio)

# Outoutnya
3 tabel di BigQuery:
1. raw_prices — data mentah tiap kali fetch (harga, market cap, volume, dll)
2. agg_prices — rata-rata harga per 5 menit (buat lihat tren)
3. alerts — event kalau harga naik/turun tajam (≥5% dalam 24 jam, indikasi "pump/dump")
Dari situ bisa di-query pakai SQL atau Python/Pandas buat bikin dashboard (harga terbaru, tren per jam, dll)

# Tujuan Project
1. Streaming architecture — paham cara pisahin ingestion (Kafka) dan processing (Spark), meskipun volume data-nya kecil. Ini sengaja dipilih biar kelihatan "kalau scale naik, arsitekturnya udah siap".
2. Data warehouse design — pakai BigQuery dengan partitioning (per tanggal) & clustering (per coin) buat optimasi biaya & performa query, bukan asal simpan data.
3. Orkestrasi yang realistis — pola umum di production: job streaming jalan sendiri, sementara batch orchestrator (Airflow) ngawasin dari luar via beberapa DAG terjadwal.
4. Data quality mindset — ada DAG khusus buat cek null/duplikat/freshness, bukan cuma "yang penting masuk database".

# 
1. Kenapa Kafka? (bukan langsung API → database)
= Masalah tanpa Kafka: kalau fetcher langsung nulis ke database, dan tiba-tiba database lagi lemot atau down, data hilang atau fetcher-nya ikut nge-hang nungguin.

= Solusi Kafka: Kafka jadi buffer/message queue. Fetcher publish data ke Kafka trus selesai tugasnya — gak peduli siapa yang baca atau kapan dibaca. Producer (fetcher) dan consumer (Spark) jadi decoupled, gak saling nunggu.

- Di project ini throughput-nya kecil banget (~0.3 pesan/detik), jadi sebenernya Kafka agak "overkill". Tapi ini choice yang disengaja: nunjukin kamu paham bahwa kalau nanti scale naik (misal market crash dan mau nge-track 1000 coin tiap detik), arsitektur ini udah siap nge-handle tanpa refactor besar-besaran.

2. Kenapa PySpark? (bukan Python biasa)

Bisa aja fetcher langsung proses datanya pakai Python biasa. Tapi Spark dipilih karena dia punya Structured Streaming — API yang didesain khusus buat data yang terus mengalir (unbounded), dengan fitur built-in kayak:

Windowed aggregation (hitung rata-rata per 5 menit) tanpa kamu harus manage state manual
Scalability — kalau data volume naik, Spark bisa di-scale ke banyak worker/executor tanpa ubah kode

3. Kenapa BigQuery?
4. Kenapa Airflow? (padahal ini streaming, bukan batch)

Ini yang paling sering bikin bingung orang: "streaming kok pake Airflow, kan Airflow buat scheduled batch job?"

Jawabannya: Spark streaming job jalan terus-menerus (long-running process), dia gak butuh "dijadwalkan". Yang butuh dijadwalkan itu tugas-tugas di sekitar streaming itu:

Kelebihannya:

DAG dependency jelas & visual (task order, retry policy, backfill)
UI monitoring (bisa liat histori run, log per task, gampang debug)
Scalable kalau nanti nambah lebih banyak orkestrasi (misal 10+ DAG)
Ini yang paling relevan buat kamu: Airflow itu skill yang sangat dicari di lowongan data engineer — jadi walaupun secara teknis "overkill" buat 4 DAG simpel, ini investasi belajar tool yang emang jadi standar industri   
---

## 📡 Data Source Overview

**CoinGecko API — Simple Price Endpoint**
Kita ambil data dari CoinGecko — situs yang nyediain data harga crypto secara gratis lewat API. Kita pakai endpoint paling simpel mereka, namanya "Simple Price".
```
GET https://api.coingecko.com/api/v3/simple/price
```

**Query Parameters:**

| Parameter(yg diminta)| Contoh Coin | Deskripsi |
|-----------|--------|-----------|
| `ids` | `bitcoin,ethereum,solana` | ID coin yang mau di-track |
| `vs_currencies` | `usd,idr` | Mata uang pembanding |
| `include_market_cap` | `true` | Sertakan market cap |
| `include_24hr_vol` | `true` | Volume 24 jam |
| `include_24hr_change` | `true` | Perubahan harga 24 jam (%) |
| `include_last_updated_at` | `true` | Timestamp terakhir update |

**Contoh Response:**
```json
{
  "bitcoin": {
    "usd": 67500.0,              // harga Bitcoin: $67,500
    "usd_market_cap": 1329000000000,  // total nilai pasar Bitcoin
    "usd_24h_vol": 28500000000,  // volume trading 24 jam terakhir
    "usd_24h_change": 2.35,      // naik 2.35% dalam 24 jam
    "last_updated_at": 1719388800  // kapan data ini terakhir diupdate
  }
}
```

**10 Coins yang di-track (default):**
```
bitcoin, ethereum, solana, binancecoin, ripple,
cardano, avalanche-2, polkadot, chainlink, uniswap
```

> ⚠️ Hati-hati batasannya: CoinGecko versi gratis cuma ngasih jatah 30x request per menit. Makanya pipeline ini sengaja ambil data tiap 30 detik aja (bukan tiap detik) — biar aman gak kena limit/blokir.

---

## 🏗️ Architecture Overview

```
[CoinGecko API]
      │
      ▼
[Python Fetcher]  ◄── Poll setiap 30 detik, flatten JSON ke event per coin
      │
      ▼
[Kafka Producer]
      │
      ▼
[Kafka Topics]
  ├── crypto.prices       ← harga + market data per coin
  └── crypto.alerts       ← trigger jika 24h_change > threshold
      │
      ▼
[PySpark Structured Streaming]
  ├── Parsing & Type Casting
  ├── Feature Engineering (price_range, volatility_flag)
  ├── Windowed Aggregation (avg price per 5 menit)
  └── Sink ke BigQuery (via foreachBatch + spark-bigquery-connector)
      │
      ▼
[Google BigQuery]
  ├── Table: raw_prices        ← data mentah per event (partitioned by DATE, clustered by coin_id)
  ├── Table: agg_prices        ← agregasi windowed
  └── Table: alerts            ← event anomali harga
      │
      ▼
[Apache Airflow]  ◄── Orkestrasi batch job: health-check streaming, agregasi harian,
      │                data quality check, cleanup partisi lama, notifikasi
      ▼
[BI / Looker Studio / Python Analysis] ◄── Visualisasi & dashboard dari BigQuery
```

> 💡 **Kenapa Airflow di sini, padahal ini streaming?**
> Job streaming Spark **jalan terus-menerus (long-running)**, jadi dia **tidak** dijadwalkan oleh Airflow seperti task batch biasa. Airflow di pipeline ini berperan sebagai **orchestrator level "meta"**: memantau kesehatan job streaming, menjalankan agregasi harian/rekap di BigQuery, menjaga data quality, membersihkan partisi lama, dan mengirim notifikasi — semua sebagai DAG terjadwal (misalnya tiap jam / tiap hari), bukan menjalankan streaming itu sendiri.

> ⚡ **Desain & Trade-offs Arsitektur (Portfolio Focus)**
>
> 1. **Why Kafka + Spark for Low Throughput?**
>    Throughput real project ini kecil (~0.3 msg/detik), Kafka+Spark dipilih secara sengaja untuk mendemonstrasikan pemahaman terhadap streaming architecture yang scalable — bukan karena kebutuhan volume saat ini. Di dunia industri, arsitektur ini memisahkan data ingestion (Kafka) dan processing (Spark), sehingga jika load tiba-tiba melonjak (misalnya saat market crash/bull run), Kafka bertindak sebagai buffer/message queue yang andal dan Spark bisa di-scale secara dinamis tanpa mengganggu producer.
> 
> 2. **Why BigQuery over MongoDB?**
>    Meskipun MongoDB sangat baik untuk data dokumen fleksibel, BigQuery (OLAP Data Warehouse) dipilih karena pipeline ini ditujukan untuk kebutuhan analitik historis, visualisasi dashboard, dan agregasi data dalam skala besar. BigQuery mendukung:
>    - **Schema Enforcement:** Mencegah data kotor masuk ke tabel analitik.
>    - **Partitioning & Clustering:** Optimasi biaya query dan performa scan data berukuran terabyte/petabyte dengan query SQL standar.
>    - **Direct BI Integration:** Koneksi native yang sangat efisien dengan Looker Studio atau Python/Pandas untuk analisis data.

---

## 📁 Struktur Folder Project

```bash
crypto-streaming-pipeline-bq/
├── config/
│   └── settings.py               # Kafka broker, GCP project, dataset, coins list, thresholds
├── fetcher/
│   └── coingecko_fetcher.py      # Ambil data dari API, publish ke Kafka
├── kafka/
│   ├── producer.py               # Wrapper KafkaProducer
│   └── consumer.py               # (opsional) test consume manual
├── spark/
│   ├── streaming_job.py          # PySpark Structured Streaming main
│   └── transformations.py        # Parsing, feature engineering, aggregasi
├── bigquery/
│   ├── schemas.py                # Skema tabel BigQuery (raw, agg, alerts)
│   └── ddl.sql                   # DDL CREATE TABLE + partitioning + clustering
├── airflow/
│   ├── dags/
│   │   ├── streaming_healthcheck_dag.py   # Cek job Spark masih hidup
│   │   ├── daily_aggregation_dag.py       # Rekap harian ke BigQuery
│   │   ├── data_quality_dag.py            # Cek null, duplikat, freshness
│   │   └── cleanup_dag.py                 # Hapus partisi lama (>90 hari)
│   └── plugins/
│       └── gcp_alert_slack.py             # Helper notifikasi Slack/email
├
├── tests/
│   └── test_transformations.py
├── requirements.txt
├── .env                           # Kafka broker, GCP credentials path (jangan di-commit!)
├── service-account.json           # GCP service account key (jangan di-commit!)
└── docker-compose.yml             # Kafka + Zookeeper + Airflow (webserver+scheduler+postgres)
```

---

## 📋 Phase 1: Environment Setup

### 1.1 Install Dependencies

```bash
# Step 1: Buat virtual env
 py -3.11 -m venv crypto-pipeline

# Step 2: Aktifkan
crypto-pipeline\Scripts\activate  # Windows

# Step 3: Install
pip install kafka-python==2.0.2 pyspark==3.5.0 google-cloud-bigquery apache-airflow==2.9.0 requests python-dotenv pandas
```

```
# requirements.txt
kafka-python==2.0.2
pyspark==3.5.0
google-cloud-bigquery==3.25.0
google-cloud-storage==2.18.0
apache-airflow==2.9.0
requests==2.31.0
python-dotenv==1.0.0
pandas==2.0.3
```

> ⚠️ **Catatan PySpark + BigQuery Connector:** Spark butuh JAR connector, dipasang lewat `spark.jars.packages` (lihat Phase 3), bukan lewat pip biasa.

> ⚠️ **Catatan Spark di Windows:** Set `HADOOP_HOME` dulu sebelum jalankan Spark:
> ```powershell
> $env:HADOOP_HOME = "C:\hadoop"
> $env:PATH += ";C:\hadoop\bin"
> ```

### 1.2 Setup GCP & BigQuery

```bash
# Login & set project
gcloud auth login
gcloud config set project crypto-pipeline-project-502009

# Enable BigQuery API
gcloud services enable bigquery.googleapis.com --project=crypto-pipeline-project-502009

# Buat dataset BigQuery
bq mk --dataset --location=asia-southeast2 crypto-pipeline-project-502009:crypto_dw

# Buat service account untuk Spark & Airflow
gcloud iam service-accounts create crypto-pipeline-sa \
  --display-name="Crypto Pipeline Service Account"

gcloud projects add-iam-policy-binding crypto-pipeline-project \
  --member="serviceAccount:crypto-pipeline-sa@crypto-pipeline-project.iam.gserviceaccount.com" \
  --role="roles/bigquery Admin"

# Download key JSON
gcloud iam service-accounts keys create service-account.json \
  --iam-account=crypto-pipeline-sa@crypto-pipeline-project.iam.gserviceaccount.com
```

### 1.3 File .env

```env
# .env
COINGECKO_API_KEY=                          # opsional, untuk Pro tier
KAFKA_BROKER=localhost:9092
GCP_PROJECT_ID=crypto-pipeline-project
BQ_DATASET=crypto_dw
GOOGLE_APPLICATION_CREDENTIALS=./service-account.json
GCS_TEMP_BUCKET=crypto-pipeline-spark-temp   # bucket wajib untuk write BigQuery via Spark connector
POLL_INTERVAL_SECONDS=30
PRICE_ALERT_THRESHOLD=5.0                    # alert jika 24h change > 5%
```

### 1.4 Docker Compose — Kafka + Airflow

```yaml
# docker-compose.yml
version: '3.8'

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.4.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181

  kafka:
    image: confluentinc/cp-kafka:7.4.0
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"

  postgres:
    image: postgres:15
    environment:
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: airflow
      POSTGRES_DB: airflow
    volumes:
      - postgres_data:/var/lib/postgresql/data

  airflow-init:
    image: apache/airflow:2.9.0
    depends_on:
      - postgres
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
    entrypoint: bash -c "airflow db init && airflow users create --username admin --password admin --firstname Admin --lastname User --role Admin --email admin@example.com"

  airflow-webserver:
    image: apache/airflow:2.9.0
    depends_on:
      - airflow-init
    ports:
      - "8080:8080"
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
      GOOGLE_APPLICATION_CREDENTIALS: /opt/airflow/service-account.json
    volumes:
      - ./airflow/dags:/opt/airflow/dags
      - ./service-account.json:/opt/airflow/service-account.json
    command: webserver

  airflow-scheduler:
    image: apache/airflow:2.9.0
    depends_on:
      - airflow-init
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
      GOOGLE_APPLICATION_CREDENTIALS: /opt/airflow/service-account.json
    volumes:
      - ./airflow/dags:/opt/airflow/dags
      - ./service-account.json:/opt/airflow/service-account.json
    command: scheduler

volumes:
  postgres_data:
```

```bash
# Jalankan semua service
docker-compose up -d

# Verifikasi Kafka
docker exec -it <kafka_container> kafka-topics --list --bootstrap-server localhost:9092

# Buka Airflow UI
# http://localhost:8080  (admin/admin)
```

---

## 📋 Phase 2: CoinGecko Fetcher + Kafka Producer

> **Konsep:** Fetcher poll API setiap 30 detik → flatten response JSON menjadi 1 event per coin → publish ke Kafka topic `crypto.prices`. Bagian ini **identik** dengan versi MongoDB — sumber datanya sama, yang beda hanya tujuan akhirnya (BigQuery).

### 2.1 Buat Kafka Topics

```bash
# Cek nama container
docker ps   # buat cari nama kafka container

                        # BUAT TOPIC
# Partition = jalur/antrian. Makin banyak jalur, makin cepet datanya diproses bareng-bareng, karena bisa dikerjain paralel bukan satu-satu.
# crypto.prices dikasih 3 jalur (data ramai), crypto.alerts cukup 1 jalur (data jarang).

# Ini jalur buat data harga crypto yang terus-menerus masuk
docker exec -it project_streamingpipeline_coingecko_bigquery-kafka-1 kafka-topics --create --topic crypto.prices --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

# Ini jalur buat notifikasi/alert (misal harga naik/turun drastis).
docker exec -it project_streamingpipeline_coingecko_bigquery-kafka-1 kafka-topics --create --topic crypto.alerts --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# Buat mastiin dua topic tadi berhasil dibikin.Kalau sukses, bakal muncul: crypto.alerts dan crypto.prices
docker exec -it project_streamingpipeline_coingecko_bigquery-kafka-1 kafka-topics --list --bootstrap-server localhost:9092
# Kalau berhasil (topic ke-create dengan benar) = crypto.alerts dan crypto.prices
```

### 2.2 Config

```python
# config/settings.py
import os
from dotenv import load_dotenv

load_dotenv()   # Baca file .env (yang isinya data sensitif kayak project ID, password, dll) biar bisa dipakai di script.

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")  # Alamat Kafka. Kalau gak diset di .env, otomatis pakai localhost:9092.
GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID")        # Info soal Google Cloud
BQ_DATASET = os.getenv("BQ_DATASET", "crypto_dw")   # Info soal Google Cloud
GCS_TEMP_BUCKET = os.getenv("GCS_TEMP_BUCKET")      # Info soal Google Cloud
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL_SECONDS", 30))   # Tiap berapa detik script ngecek harga crypto terbaru dari CoinGecko. Default: 30 detik sekali
ALERT_THRESHOLD = float(os.getenv("PRICE_ALERT_THRESHOLD", 5.0))    # Batas persentase perubahan harga buat mancing alert. Default: kalau harga naik/turun 5%, baru dianggap "alert".

COINS = [   # Daftar coin yang mau dipantau.
    "bitcoin", "ethereum", "solana", "binancecoin", "ripple",
    "cardano", "avalanche-2", "polkadot", "chainlink", "uniswap"
]

VS_CURRENCIES = ["usd"] # Harga-nya mau dibandingin ke mata uang apa (di sini: USD).

COINGECKO_URL = "https://api.coingecko.com/api/v3/simple/price" # Alamat API CoinGecko buat ambil data harga.

#  Kalau nanti mau ganti coin yang dipantau, ganti threshold alert, atau pindah project GCP — cukup ubah coinnya di file ini (di file .env), gak perlu ubek-ubek kode di file lain
```

### 2.3 Fetcher + Producer Script

```python
# fetcher/coingecko_fetcher.py
# ambil data harga crypto dari CoinGecko, terus kirim ke Kafka.
# bash = py -m fetcher.coingecko_fetcher = buat jalanin file ini

# 1. Data mentah dari API CoinGecko 
# Link: https://api.coingecko.com/api/v3/simple/price?ids=bitcoin&vs_currencies=usd&include_market_cap=true&include_24hr_vol=true&include_24hr_change=true&include_last_updated_at=true
# Hasil asli: {"bitcoin":{"usd":64476,"usd_market_cap":1293342840773.2134,"usd_24h_vol":29431228620.477703,"usd_24h_change":4.22094060701413,"last_updated_at":1784053326}}
# Ini variabel `raw_data` di fetch_prices() — sebelum di-flatten.

# 2. Data yang udah masuk Kafka topic `crypto.prices` (BELUM DICOBA, ini masih contoh)
# Command buat cek: docker exec -it project_streamingpipeline_coingecko_bigquery-kafka-1 kafka-console-consumer --topic crypto.prices --bootstrap-server localhost:9092 --from-beginning --max-messages 3
# Contoh bentuknya (bukan hasil asli): {"coin_id": "bitcoin", "currency": "usd", "price": ..., "market_cap": ..., "volume_24h": ..., "change_24h_pct": ..., "last_updated_at": ..., "ingested_at": "..."}
# Ini variabel `event` — hasil flatten dari raw_data, yang beneran dikirim ke Kafka.

# 3. Dua data di atas dipakai buat nentuin kolom:
#    - Data mentah (poin 1) nunjukin field asli dari API, termasuk nama field yang digabung sama currency(usd_market_cap,dll)
#    - Data event (poin 2) nunjukin struktur final yang udah "dirapikan", ini yang jadi basis kolom BigQuery
 
import requests
import json
import time
from datetime import datetime, timezone
from kafka import KafkaProducer
from config.settings import (
    KAFKA_BROKER, COINGECKO_URL, COINS,
    VS_CURRENCIES, POLL_INTERVAL, ALERT_THRESHOLD
)

# Bikin "pengirim" ke Kafka. Data yang dikirim otomatis diubah jadi JSON, terus jadi bytes
producer = KafkaProducer(                   # Bikin objek "pengirim pesan" ke Kafka, nyambung ke 
    boostrap_server_kafka = KAFKA_BROKER     # alamat broker (localhost:9092)
    value_serializer=lambda v: json.dumps(v. defaults=str). encode("utf-8"),  # Kafka cuma bisa kirim bytes, bukan dict Python langsung. Baris ini bikin fungsi otomatis: dict → diubah jadi teks JSON (json.dumps) → diubah jadi bytes (.encode). Ini jalan tiap kali producer.send() dipanggil.
    key_serializer=lambda k: k.encode("utf-8")  # Sama, tapi buat "key" pesan (identitas pesan, di sini pakai coin_id) — diubah jadi bytes juga.
)


def fetch_prices() -> dict:     # Fungsi ini tugasnya cuma satu: manggil API sekali, balikin hasilnya.
    """Hit CoinGecko Simple Price endpoint."""
    params = {
        "ids": ",".join(COINS),     # gabungin jadi satu string:
        "vs_currencies": ",".join(VS_CURRENCIES),   # buat currency
    # Minta data tambahan selain harga: market cap, volume 24 jam, perubahan harga 24 jam, dan timestamp update terakhir.
        "include_market_cap": "true",
        "include_24hr_vol": "true",
        "include_24hr_change": "true",
        "include_last_updated_at": "true"
    }
    response = requests.get(COINGECKO_URL, params=params, timeout=10)   # Kirim request ke API. timeout=10 artinya kalau API gak respon dalam 10 detik, dianggap gagal
    response.raise_for_status() # Kalau response-nya error (misal status 404 atau 500), baris ini bakal raise exception
    return response.json()  # Ubah response API (teks JSON) jadi dict Python, terus dibalikin.

# Catat waktu sekarang (UTC), format ISO (contoh: 2026-07-13T10:30:00+00:00). Ini nandain "jam berapa data ini masuk ke pipeline lo".
def flatten_and_publish(raw_data: dict):
    """Flatten JSON response menjadi event per coin per currency, publish ke Kafka."""
    ingested_at = datetime.now(timezone.utc).isoformat()

    for coin_id, data in raw_data.items(): 
        for currency in VS_CURRENCIES:       # Loop tiap currency yang lo minta (usd, idr, dst) — buat tiap coin.
            event = {                        # Bikin satu "paket data" (event). data.get("usd") ambil harga USD dari dict;
                "coin_id": coin_id,
                "currency": currency,
                "price": data.get(currency),
            # CoinGecko nama field-nya digabung sama currency, contoh: usd_market_cap, idr_24h_vol. f"{currency}_market_cap" itu bikin string dinamis sesuai currency yang lagi diproses.
                "market_cap": data.get(f"{currency}_market_cap"),
                "volume_24h": data.get(f"{currency}_24h_vol"),
                "change_24h_pct": data.get(f"{currency}_24h_change"),
            # Tambahin timestamp dari API dan timestamp pipeline lo sendiri.
                "last_updated_at": data.get("last_updated_at"),
                "ingested_at": ingested_at
            }

            producer.send(topic="crypto.prices", key=coin_id, value=event)  # Kirim event ini ke Kafka, ke topic crypto.prices. key=coin_id dipakai Kafka buat nentuin masuk partition mana (event dengan key sama selalu masuk partition sama, jadi urutannya terjaga per coin).

            change = event.get("change_24h_pct") or 0   # Ambil angka perubahan harga 24 jam dari event. Kalau ternyata gak ada nilainya (None), dianggap 0 — biar gak error pas dihitung nanti.
            if abs(change) >= ALERT_THRESHOLD:  # abs() = nilai absolut (buang tanda minus). Cek: apakah perubahan (naik    ATAU turun) udah nyampe/lewatin threshold (default 5%)?
                alert = {   # Bikin dict baru namanya alert. **event itu artinya copy semua isi event ke dalam alert — jadi gak perlu nulis ulang satu-satu (coin_id, price, dst)
                    **event,
                    "alert_type": "PUMP" if change > 0 else "DUMP", # Tambahin satu field baru = klo naik PUMP, turun DUMP
                    "alert_threshold": ALERT_THRESHOLD  # Tambahin juga info: ambang batas yang dipakai waktu itu
                }
                producer.send(topic="crypto.alerts", key=coin_id, value=alert)  # Kirim data alert ini ke Kafka, tapi ke topic yang beda — crypto.alerts, bukan crypto.prices.
                print(f"[ALERT] {coin_id.upper()} {alert['alert_type']}: {change:.2f}%") # Nampilin pesan di layar terminal. coin_id.upper() bikin nama coin jadi huruf besar semua

    producer.flush()    # Mastiin semua pesan yang tadi dikirim beneran sampai ke Kafka
    print(f"[FETCHER] Published {len(raw_data)} coins at {ingested_at}")  # Nampilin ringkasan: berapa coin yang berhasil diproses, dan jam berapa proses ini kelar. contoh hasil = [FETCHER] Published 3 coins at 2026-07-15T01:40:00.123456+00:00

def run():  # ini yang bikin script jalan terus-menerus
    """Loop utama: fetch → publish → tunggu → repeat."""
    print(f"[FETCHER] Starting. Poll interval: {POLL_INTERVAL}s")
    while True: # Loop tanpa akhir. Bakal terus ngulang isi di dalamnya, selamanya, sampai lo stop manual (Ctrl+C). 
        try:   # Coba jalanin dua hal: ambil data dari API, terus proses & kirim ke Kafka.
            raw_data = fetch_prices()
            flatten_and_publish(raw_data)
        except requests.exceptions.RequestException as e: # Kalau errornya soal koneksi/API (misal internet putus, CoinGecko lagi down), tangkep errornya, tampilin pesan — tapi jangan sampai script mati, lanjut aja ke putaran berikutnya.
            print(f"[FETCHER ERROR] API call failed: {e}")
        except Exception as e:  # Kalau error jenis lain yang gak ketebak (bug, data aneh), tetep ditangkep juga — supaya script tetap jalan, gak crash mendadak.
            print(f"[FETCHER ERROR] Unexpected: {e}")
        time.sleep(POLL_INTERVAL)   # Berhenti sebentar (default 30 detik) sebelum ngulang loop dari atas lagi.

if __name__ == "__main__":  # Trigger buat mulai script
    run()

```
    Ringkasan alur besar pda file fetcherk
run() dipanggil
   ↓
loop selamanya:
   ↓
   ambil data dari API (fetch_prices)
   ↓
   proses & kirim ke Kafka (flatten_and_publish)
        ├─ kirim ke crypto.prices (semua data)
        └─ kalau berubah drastis → kirim juga ke crypto.alerts
   ↓
   tunggu 30 detik
   ↓
   ulang dari atas


---

## 📋 Phase 3: PySpark Structured Streaming → BigQuery

> **Konsep:** Spark baca stream dari Kafka topic `crypto.prices`, parse JSON, transform & aggregasi, lalu sink hasilnya ke BigQuery lewat `spark-bigquery-connector`. Karena connector BigQuery **tidak mendukung sink `writeStream` langsung**, kita pakai pola `foreachBatch` untuk menulis tiap micro-batch sebagai batch write biasa ke BigQuery.

### 3.1 Transformations

```python
# spark/transformations.py
from pyspark.sql import functions as F  #Kumpulan fungsi siap pakai dari PySpark (kayak F.when, F.col, dll) — dipanggil pakai alias F biar singkat. 
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, LongType
)
# Import "kotak-kotak tipe data" yang dipakai buat definisiin skema:
# StructType = wadah besar buat kumpulan kolom
# StructField = satu kolom (nama + tipe)
# StringType = tipe teks
# DoubleType = tipe angka desimal
# LongType = tipe angka bulat besar

PRICE_SCHEMA = StructType([     # kasih tau Spark: "data yang bakal masuk itu punya kolom coin_id (teks), currency (teks), price (angka desimal) dll "
    StructField("coin_id", StringType()),
    StructField("currency", StringType()),
    StructField("price", DoubleType()),         # Kolom price, tipe angka desimal 
    StructField("market_cap", DoubleType()),
    StructField("volume_24h", DoubleType()),
    StructField("change_24h_pct", DoubleType()),
    StructField("last_updated_at", LongType()),     # Tipe LongType (angka bulat besar)
    StructField("ingested_at", StringType()),
])

def parse_kafka_stream(raw_df): #  mengolah dan menstrukturkan data mentah (raw data) yang masuk dari stream Apache Kafka.
    return (
        raw_df
        .select(F.from_json(                  # f. = function
            F.col("value").cast("string"),    # F.col("value") → ambil kolom value (isinya bytes JSON dari Kafka)
            PRICE_SCHEMA                      # .cast("string") → ubah dari bytes jadi teks
        ).alias("data"))
        .select("data.*")
        .withColumn("ingested_at", F.to_timestamp("ingested_at"))   # .withColumn(nama_kolom, nilai): Digunakan untuk membuat kolom baru atau menimpa kolom yang sudah ada. F.to_timestamp("ingested_at"): Mengubah tipe data kolom "ingested_at" (yang awalnya mungkin berupa teks/string tanggal) menjadi tipe data Timestamp
        .withColumn("event_time", F.to_timestamp(   # F.from_unixtime("last_updated_at"): Mengubah angka Unix timestamp (angka detik panjang seperti 1700000000)menjadi format string tanggal/waktu standar (YYYY-MM-DD HH:mm:ss).
            F.from_unixtime("last_updated_at")
        ))
        .withColumn("ingested_date", F.to_date("ingested_at"))  # # F.to_date("ingested_at"): Mengambil bagian tanggalnya saja (tanpa jam, menit, detik) dari kolom "ingested_at"
    )

def add_features(df):
    """Feature engineering tambahan."""
    # "feature engineering" = proses nambahin kolom baru hasil olahan/analisis,
    # bukan sekadar copy data mentah apa adanya

    return (
        df
        # df = input fungsi ini, DataFrame yang udah diproses sama parse_kafka_stream()
        # sebelumnya. Di titik ini, kolom yang udah ada: coin_id, currency, price,
        # market_cap, volume_24h, change_24h_pct, last_updated_at, ingested_at,
        # event_time, ingested_date

        .withColumn("is_volatile",
        # .withColumn(nama_kolom, logika) = perintah PySpark buat BIKIN kolom baru
        # (atau timpa kolom lama kalau namanya sama). Di sini bikin kolom baru
        # bernama "is_volatile"

            F.when(F.abs(F.col("change_24h_pct")) > 5.0, True).otherwise(False)
            # F.col("change_24h_pct") -> ambil isi kolom change_24h_pct dari tiap baris
            # F.abs(...) -> ubah jadi nilai absolut (buang tanda minus)
            #    contoh: -7.5 jadi 7.5, dan 7.5 tetap 7.5
            #    ini penting karena kita mau tau APAKAH harga berubah drastis,
            #    gak peduli arahnya naik atau turun
            # F.when(kondisi, nilai_kalau_benar) -> ini logika IF di PySpark
            # .otherwise(nilai_kalau_salah) -> ini ELSE-nya
            # jadi kalau abs(change_24h_pct) > 5.0 -> True
            #    kalau enggak -> False
            # hasilnya: setiap baris data sekarang punya kolom is_volatile (True/False)
        )

        .withColumn("market_cap_tier",
        # bikin kolom baru lagi, namanya "market_cap_tier"

            F.when(F.col("market_cap") > 1e11, "large_cap")
             .when(F.col("market_cap") > 1e9, "mid_cap")
             .otherwise("small_cap")
            # ini pola IF - ELSE IF - ELSE (dicek berurutan dari atas ke bawah):
            #
            # 1e11 -> notasi ilmiah Python, artinya 1 x 10^11 = 100.000.000.000
            #         (seratus miliar)
            # 1e9  -> 1 x 10^9 = 1.000.000.000 (satu miliar)
            #
            # urutan pengecekan:
            #   - kalau market_cap > 100 miliar         -> isi "large_cap"
            #   - kalau enggak, tapi > 1 miliar          -> isi "mid_cap"
            #   - kalau dua-duanya gak kena (< 1 miliar) -> isi "small_cap"
            #
            # PENTING: urutan .when() ini menentukan hasil. Karena dicek berurutan,
            # begitu satu kondisi ketemu benar, langsung dipakai, gak lanjut cek
            # kondisi berikutnya
        )

        .withColumn("price_idr", F.col("price") * 16000)
        # bikin kolom baru "price_idr"
        # ambil kolom price (harga asli, biasanya USD), dikali angka tetap 16000
        # 16000 ini KURS HARDCODE -- angka mati yang ditulis langsung di kode,
        # bukan diambil dari sumber data real-time
        # RISIKONYA: kalau kurs asli USD-IDR berubah (naik/turun),
        # angka 16000 ini TETAP dipakai terus sampai kodenya diedit manual
        # -> makanya kurang akurat dibanding ambil harga IDR
        #    langsung dari API CoinGecko (yang selalu update real-time)
    )
    # tanda kurung tutup ini menutup keseluruhan return(...) yang dimulai di atas
    # method chaining (rangkaian .withColumn().withColumn()...) berakhir di sini


def aggregate_windowed(df):
    """Agregasi rata-rata harga per coin per window 5 menit (event_time based)."""
    # "agregasi" = proses meringkas banyak baris data jadi satu angka ringkasan
    # (contoh: banyak data harga per detik diringkas jadi 1 rata-rata per 5 menit)

    return (
        df
        # df di sini adalah hasil dari parse_kafka_stream() (BUKAN hasil add_features(),
        # dipanggil terpisah di streaming_job.py -- lihat baris:
        # agg_df = aggregate_windowed(parsed)  -- bukan dari "enriched")

        .withWatermark("event_time", "2 minutes")
        # withWatermark = fitur KHUSUS untuk STREAMING data (data yang terus mengalir,
        # bukan data yang udah lengkap dari awal)
        #
        # masalahnya: di sistem streaming, data bisa "telat sampai" karena macam-macam
        # sebab (jaringan lambat, dll). Spark harus tau kapan boleh berhenti nunggu
        # dan mulai proses hasil window itu
        #
        # "event_time" -> patokan waktu yang dipakai (waktu asli data, dari API)
        # "2 minutes" -> toleransi keterlambatan. Kalau data yang event_time-nya
        #                udah lewat lebih dari 2 menit dari waktu "sekarang" versi
        #                Spark, data itu DIABAIKAN (dianggap terlalu telat)

        .groupBy(
        # groupBy = kelompokin baris-baris data yang punya kesamaan tertentu,
        # supaya bisa dihitung ringkasannya per kelompok (bukan per baris individual)

            F.window("event_time", "5 minutes"),
            # F.window(kolom_waktu, durasi) = bikin "kotak waktu" per 5 menit
            # berdasarkan kolom event_time
            # contoh kotak: 10:00:00 - 10:05:00, lalu 10:05:00 - 10:10:00, dst
            # data yang event_time-nya masuk rentang itu, dikelompokkan bareng

            F.col("coin_id"),
            # selain dikelompokkan per window waktu, dipecah lagi per coin_id
            # jadi data bitcoin dan data ethereum TIDAK digabung jadi satu angka

            F.col("currency")
            # dipecah lagi per currency
            # jadi data bitcoin-usd dan bitcoin-idr juga TIDAK digabung
        )
        # hasil akhir groupBy: tiap kombinasi unik (window waktu + coin_id + currency)
        # jadi satu "kelompok" tersendiri yang akan dihitung ringkasannya

        .agg(
        # .agg() = hitung nilai ringkasan dari isi tiap kelompok yang udah dibikin groupBy

            F.avg("price").alias("avg_price"),
            # F.avg("price") -> hitung rata-rata dari semua nilai price DALAM kelompok itu
            # .alias("avg_price") -> kasih nama kolom hasil hitungan ini "avg_price"

            F.max("price").alias("max_price"),
            # cari nilai price PALING BESAR dalam kelompok itu

            F.min("price").alias("min_price"),
            # cari nilai price PALING KECIL dalam kelompok itu

            F.avg("change_24h_pct").alias("avg_change_24h"),
            # rata-rata dari change_24h_pct dalam kelompok itu

            F.sum("volume_24h").alias("total_volume"),
            # F.sum() -> jumlahkan (bukan rata-rata) semua volume_24h dalam kelompok itu

            F.count("*").alias("event_count")
            # F.count("*") -> hitung ADA BERAPA BARIS (event) dalam kelompok itu
            # berguna buat validasi -- misal harusnya ada ~10 event per 5 menit
            # (kalau poll tiap 30 detik), kalau ternyata cuma 2, ada yang gak beres
        )

        .select(
        # .select() = pilih/susun ulang kolom mana aja yang mau ditampilkan
        # di hasil akhir DataFrame ini

            F.col("window.start").alias("window_start"),
            # hasil dari F.window(...) di atas otomatis membuat SATU kolom
            # bernama "window", tapi isinya NESTED (bersarang), berupa
            # dua sub-bagian: window.start dan window.end
            # baris ini "keluarin" sub-bagian window.start jadi kolom
            # tersendiri, dan dikasih nama baru "window_start"

            F.col("window.end").alias("window_end"),
            # sama, tapi buat window.end -> jadi kolom "window_end"

            "coin_id", "currency",
            # kolom ini ditulis sebagai STRING BIASA (bukan F.col(...))
            # karena kolom ini sudah ada dan sudah rapi -- tinggal dipilih
            # apa adanya, tidak perlu diproses ulang

            "avg_price", "max_price", "min_price",
            "avg_change_24h", "total_volume", "event_count"
            # sama, ini semua hasil dari .agg() sebelumnya, tinggal disertakan
        )

        .withColumn("window_date", F.to_date("window_start"))
        # bikin SATU kolom baru lagi bernama "window_date"
        # F.to_date(...) -> ambil dari kolom window_start, tapi BUANG bagian jam,
        # sisain cuma tanggalnya aja (misal dari "2026-07-14 10:00:00"
        # jadi cuma "2026-07-14")
        # KENAPA perlu ini: supaya tabel agg_prices di BigQuery bisa di-PARTITION
        # berdasarkan tanggal ini -- partisi tanggal jauh lebih efisien buat
        # query cepat & murah, dibanding partisi berdasarkan timestamp lengkap
    )
    # tanda kurung tutup ini menutup return(...) yang dimulai di paling atas
    # fungsi ini sekarang selesai, hasilnya adalah DataFrame ringkasan per 5 menit
```

### 3.2 Main Streaming Job

```python
from pyspark.sql import SparkSession
from spark.transformation import parse_kafka_stream, add_features, aggregate_windowed
from config.settings import KAFKA_BROKER, GCP_PROJECT_ID, BQ_DATASET, GCS_TEMP_BUCKET

spark = SparkSession.builder \
    .appName("CryptoStreamingPipelineBQ") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
            "com.google.cloud.spark:spark-bigquery-with-dependencies_2.12:0.36.1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 1. Baca dari Kafka
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", "crypto.prices") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

# 2. Parse + Transform
parsed = parse_kafka_stream(raw_stream)
enriched = add_features(parsed)

RAW_TABLE = f"{GCP_PROJECT_ID}.{BQ_DATASET}.raw_prices"
AGG_TABLE = f"{GCP_PROJECT_ID}.{BQ_DATASET}.agg_prices"

# 3. Sink raw ke BigQuery (table: raw_prices) — pakai Direct Write, gak lewat GCS
def write_to_bq_raw(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return
    batch_df.write \
        .format("bigquery") \
        .option("table", RAW_TABLE) \
        .option("writeMethod", "direct") \
        .option("partitionField", "ingested_date") \
        .mode("append") \
        .save()
    print(f"[SPARK] Batch {batch_id}: wrote raw records to BigQuery")

raw_query = enriched.writeStream \
    .foreachBatch(write_to_bq_raw) \
    .option("checkpointLocation", "/tmp/checkpoints/raw_prices") \
    .trigger(processingTime="10 seconds") \
    .start()

# 4. Aggregasi windowed → BigQuery (table: agg_prices) — pakai Direct Write juga
agg_df = aggregate_windowed(parsed)

def write_to_bq_agg(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return
    batch_df.write \
        .format("bigquery") \
        .option("table", AGG_TABLE) \
        .option("writeMethod", "direct") \
        .option("partitionField", "window_date") \
        .mode("append") \
        .save()
    print(f"[SPARK] Batch {batch_id}: wrote aggregated records to BigQuery")

agg_query = agg_df.writeStream \
    .foreachBatch(write_to_bq_agg) \
    .option("checkpointLocation", "/tmp/checkpoints/agg_prices") \
    .trigger(processingTime="30 seconds") \
    .outputMode("update") \
    .start()

spark.streams.awaitAnyTermination()
```

> ⚠️ **Catatan penting:** `spark-bigquery-connector` **wajib** pakai GCS bucket sementara (`temporaryGcsBucket`) untuk staging data sebelum load ke BigQuery — beda dari MongoDB connector yang bisa langsung tulis. Pastikan service account punya izin `roles/storage.objectAdmin` di bucket tersebut.

---

## 📋 Phase 4: BigQuery Schema Design

> **Konsep:** Tabel BigQuery dirancang **partitioned by date** (biar query & biaya scan efisien) dan **clustered by coin_id** (biar filter per coin cepat) — beda pendekatan dari index MongoDB, tapi tujuannya sama: query cepat & murah.

### 4.1 DDL — Buat Tabel

```sql
-- bigquery/ddl.sql
-- Jalankan lewat bq CLI, BigQuery Console, atau Airflow BigQueryInsertJobOperator
-- perintah SQL buat bikin struktur tabel di BigQuery, sebelum data mulai masuk.
-- Sebelum data bisa masuk, tabelnya harus punya struktur jelas: nama kolom apa aja, tipe datanya apa. DDL ini yang nentuin struktur itu di awal, sekali jalan.

-- --- Table: raw_prices ---
-- Satu baris per event (per coin per poll)
CREATE TABLE IF NOT EXISTS `crypto-pipeline-project.crypto_dw.raw_prices` (     -- bikin 3 tabel buat data mentah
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
  partition_expiration_days = 90,           -- setara TTL index MongoDB
  description = "Data harga crypto mentah per event dari CoinGecko"
);

-- --- Table: agg_prices ---
-- Satu baris per window 5 menit per coin
CREATE TABLE IF NOT EXISTS `crypto-pipeline-project.crypto_dw.agg_prices` (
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
-- Pump/dump events
CREATE TABLE IF NOT EXISTS `crypto-pipeline-project.crypto_dw.alerts` (
  coin_id STRING,
  currency STRING,
  price FLOAT64,
  change_24h_pct FLOAT64,
  alert_type STRING,          -- PUMP / DUMP
  alert_threshold FLOAT64,
  ingested_at TIMESTAMP,
  ingested_date DATE
)
PARTITION BY ingested_date
CLUSTER BY coin_id, alert_type
OPTIONS (
  description = "Event anomali harga (pump/dump) di atas threshold"
);
```

### 4.2 Query Berguna
Query Berguna — Ini Buat Apa?

Ini contoh-contoh cara "manggil" data yang udah disimpen tadi, buat kebutuhan analisis sehari-hari:

Query pertama → "Harga terbaru semua coin sekarang berapa?" (buat dashboard real-time)
Query kedua → "Coin mana yang lagi liar/volatile 1 jam terakhir?" (buat deteksi peluang trading atau risiko)
Query ketiga → "Gimana tren harga Bitcoin hari ini?" (buat lihat grafik naik-turun)

```sql
-- Harga terbaru untuk semua koin
SELECT coin_id, ANY_VALUE(price HAVING MAX ingested_at) AS latest_price,
       MAX(ingested_at) AS latest_time
FROM `crypto-pipeline-project.crypto_dw.raw_prices`
WHERE ingested_date = CURRENT_DATE()
GROUP BY coin_id;

-- Koin yang volatile (>5%) dalam 1 jam terakhir
SELECT *
FROM `crypto-pipeline-project.crypto_dw.raw_prices`
WHERE is_volatile = TRUE
  AND ingested_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
ORDER BY ingested_at DESC;

-- Tren rata-rata Bitcoin hari ini (partition pruning otomatis via window_date)
SELECT window_start, avg_price, max_price, min_price
FROM `crypto-pipeline-project.crypto_dw.agg_prices`
WHERE coin_id = 'bitcoin'
  AND window_date = CURRENT_DATE()
ORDER BY window_start;
```
---

## 📋 Phase 5: Orkestrasi dengan Apache Airflow

> **Konsep:** Airflow **tidak** menjalankan Spark streaming job (itu proses long-running terpisah). Airflow menjalankan 4 DAG terjadwal untuk menjaga pipeline tetap sehat dan datanya berkualitas.

### Connection airflow to bigquery
1. Buka Airflow di browser (http://localhost:8080)
2. Klik menu Admin → Connections
3. Klik tombol + (tambah connection baru)
4. Isi:
       Connection Id: google_cloud_default
       Connection Type: Google Cloud
       Keyfile Path: isi path ke service-account.json (misal ./service-account.json)

### 5.1 DAG 1 — Streaming Health Check (tiap 15 menit)

```python
# airflow/dags/streaming_healthcheck_dag.py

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
```

### 5.2 DAG 2 — Rekap Harian (jam 00:05 setiap hari)

```python
# airflow/dags/daily_aggregation_dag.py
from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
# BEDA dari DAG 1 -- ini BigQueryInsertJobOperator, bukan PythonOperator
# operator ini KHUSUS buat jalanin QUERY SQL langsung di BigQuery,
# tanpa perlu nulis fungsi Python custom kayak DAG 1

from datetime import datetime

with DAG(
    dag_id="daily_crypto_summary",
    schedule_interval="5 0 * * *",
    # format cron "5 0 * * *" = menit ke-5, jam ke-0 (tengah malam), tiap hari
    # artinya: jalan SEKALI SEHARI, jam 00:05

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
                    `crypto-pipeline-project.crypto_dw.daily_summary`
                    PARTITION BY summary_date AS
                    SELECT
                      ingested_date AS summary_date,
                      coin_id,
                      AVG(price) AS avg_price,
                      MAX(price) AS max_price,
                      MIN(price) AS min_price,
                      COUNTIF(is_volatile) AS volatile_events
                    FROM `crypto-pipeline-project.crypto_dw.raw_prices`
                    WHERE ingested_date = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
                    GROUP BY summary_date, coin_id
                """,
                # ini SQL murni, dieksekusi langsung di BigQuery:
                #
                # CREATE OR REPLACE TABLE ... = bikin tabel BARU bernama daily_summary
                #   kalau tabel ini udah ada dari hari sebelumnya, DITIMPA/diganti total
                #   (bukan ditambahin -- makanya "REPLACE", bukan "IF NOT EXISTS")
                #
                # PARTITION BY summary_date = tabel hasil ini juga dipartisi per tanggal
                #
                # SELECT ... FROM raw_prices = ambil data dari tabel raw_prices,
                #   tapi CUMA data KEMARIN (DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY))
                #   -- karena job ini jalan jam 00:05, jadi "kemarin" udah pasti
                #   datanya lengkap semua (gak ada lagi event yang nyusul masuk)
                #
                # AVG/MAX/MIN(price) = rata-rata, tertinggi, terendah harga per coin
                #   dalam SATU HARI PENUH (beda dari agg_prices yang per 5 menit)
                #
                # COUNTIF(is_volatile) = hitung berapa KALI coin itu "volatile"
                #   (is_volatile = True) sepanjang hari itu
                #
                # GROUP BY summary_date, coin_id = kelompokin per tanggal + per coin

                "useLegacySql": False,
                # pakai SQL versi STANDARD (bukan versi lama BigQuery "Legacy SQL")
                # ini standar yang harus selalu diisi False buat query modern
            }
        },
    )
```

### 5.3 DAG 3 — Data Quality Check (tiap jam)

```python
# airflow/dags/data_quality_dag.py
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from datetime import datetime, timedelta

def check_null_prices():
    # fungsi buat ngecek apakah ada data "cacat" (harga kosong/NULL)

    hook = BigQueryHook(gcp_conn_id="google_cloud_default")
    query = """
        SELECT COUNT(*) AS null_count
        FROM `crypto-pipeline-project.crypto_dw.raw_prices`
        WHERE price IS NULL AND ingested_date = CURRENT_DATE()
    """
    # hitung BERAPA BANYAK baris yang kolom price-nya NULL (kosong)
    # CUMA cek data hari ini (WHERE ingested_date = CURRENT_DATE())

    df = hook.get_pandas_df(query)
    if df["null_count"].iloc[0] > 0:
        raise ValueError(f"[DQ] Ditemukan {df['null_count'].iloc[0]} baris dengan price NULL!")
        # kalau jumlahnya LEBIH DARI 0 (ada minimal 1 baris rusak) -> GAGALIN task ini
        # ini nandain ada masalah di pipeline (misal fetcher ngirim data cacat,
        # atau ada bug di parsing Spark)

    print("[DQ] OK. Tidak ada null price.")
    # kalau aman (0 baris null), print konfirmasi


with DAG(
    dag_id="crypto_data_quality",
    schedule_interval="0 * * * *",
    # cron "0 * * * *" = menit ke-0, tiap jam
    # artinya: jalan SETIAP JAM, pas jam bulat (13:00, 14:00, dst)

    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    # sama kayak DAG 1, tapi retry_delay-nya beda: 5 menit (bukan 2 menit)

    tags=["crypto", "data-quality"],
) as dag:
    null_check = PythonOperator(
        task_id="check_null_prices",
        python_callable=check_null_prices,
    )
```


> 💡 **Setup koneksi GCP di Airflow:** buat Airflow Connection `google_cloud_default` (tipe *Google Cloud*) yang menunjuk ke `service-account.json`, via UI Admin → Connections, atau `airflow connections add`.

---

## 📋 Phase 6: Analisis dari BigQuery (SQL)
bagian buat "lihat hasil" dari semua pipeline yang udah dibangun. Kalau fase-fase sebelumnya itu soal "gimana data masuk & disimpen", fase ini soal "gimana cara kita ngintip data yang udah kekumpul".
1. nampilin harga terbaru semua coin
2. nampilin tren harga 1 coin per 5 menitan

Tinggal copy-paste ke BigQuery Console → New Query, klik Run, langsung keliatan hasilnya dalam bentuk tabel.

```SQL

# Harga terbaru semua coin:
SELECT coin_id,
       ARRAY_AGG(STRUCT(price, change_24h_pct, ingested_at) ORDER BY ingested_at DESC LIMIT 1)[OFFSET(0)].*
FROM `crypto-pipeline-project.crypto_dw.raw_prices`
WHERE ingested_date = CURRENT_DATE()
GROUP BY coin_id
ORDER BY coin_id

# Tren harga Bitcoin 1 jam terakhir:
SELECT window_start, avg_price, max_price, min_price
FROM `crypto-pipeline-project.crypto_dw.agg_prices`
WHERE coin_id = 'bitcoin' AND window_date = CURRENT_DATE()
ORDER BY window_start DESC
LIMIT 12
```

---

## 📋 Phase 7: Cara Menjalankan Pipeline

```bash
## Step 1: Jalankan Docker (Kafka + Airflow)
docker-compose up -d
# Tunggu sampai semua service healthy, buka Airflow di http://localhost:8080
```

```bash
## Step 2: Buat Kafka Topics (sekali saja)
docker exec -it <kafka_container> kafka-topics --create --topic crypto.prices \
  --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec -it <kafka_container> kafka-topics --create --topic crypto.alerts \
  --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

```bash
## Step 3: Jalankan DDL BigQuery (sekali saja)
bq query --use_legacy_sql=false < bigquery/ddl.sql
```

```powershell
## Step 4: Jalankan PySpark Streaming (Terminal 1 — biarkan jalan terus)
$env:SPARK_LOCAL_IP = "127.0.0.1"
$env:PYSPARK_PYTHON = "python"
$env:PYSPARK_DRIVER_PYTHON = "python"
$env:PYSPARK_SUBMIT_ARGS = "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,com.google.cloud.spark:spark-bigquery-with-dependencies_2.12:0.36.1 pyspark-shell"
$env:GOOGLE_APPLICATION_CREDENTIALS = ".\service-account.json"
$env:GCP_PROJECT_ID = "crypto-pipeline-project-502009"
#lalu
python -m spark.streaming_job
```

```powershell
## Step 5: Jalankan Fetcher (Terminal 2 — biarkan jalan terus)
python -m fetcher.coingecko_fetcher
# Output: [FETCHER] Published 10 coins at 2026-07-02T10:00:00+00:00
```
```bash

```bash
## Step 6: Aktifkan DAG di Airflow UI
# Toggle ON: streaming_healthcheck, daily_crypto_summary, crypto_data_quality, 
```


```

### Kalau Buka Laptop Lagi

```powershell
docker-compose up -d
py spark/streaming_job.py       # Terminal 1
py fetcher/coingecko_fetcher.py # Terminal 2
sql analisis di big query       # Terminal 3 (opsional)
# Airflow DAG akan otomatis jalan sesuai schedule masing-masing
```

---

## 📋 Phase 8: Expected Output & Success Metrics

| Metric | Target |
|--------|--------|
| Fetch interval | Setiap 30 detik (stay under rate limit) |
| Latency end-to-end (API → BigQuery) | < 45 detik (lebih lama dari Mongo karena GCS staging) |
| Coins di-track | 10 coins minimum |
| Data quality: null price | 0% (dicek otomatis oleh DAG `crypto_data_quality`) |
| Windowed aggregation accuracy | ± 0.01% dari raw average |
| Alert trigger jika `change_24h_pct` | ≥ ±5% |
| Streaming healthcheck lag | < 5 menit (dicek DAG `streaming_healthcheck`) |
| Daily summary generated | Otomatis via DAG `daily_crypto_summary` jam 00:05 |
| Partition expiration `raw_prices` | 90 hari (auto, tanpa job tambahan) |

---

## 🎯 Deliverables Checklist

```
[ ] docker-compose.yml berjalan (Kafka + Airflow + Postgres)
[ ] Kafka topics: crypto.prices + crypto.alerts terbuat
[ ] BigQuery dataset & 3 tabel terbuat (raw_prices, agg_prices, alerts) via ddl.sql
[ ] Service account GCP punya role bigquery.dataEditor + bigquery.jobUser + storage.objectAdmin
[ ] Fetcher berhasil hit CoinGecko API & publish ke Kafka
[ ] PySpark baca stream & tulis ke BigQuery raw_prices (via GCS staging bucket)
[ ] Aggregasi windowed 5 menit tersimpan di agg_prices
[ ] Alert pump/dump masuk ke tabel alerts
[ ] 4 Airflow DAG aktif: healthcheck, daily_summary, data_quality, cleanup
[ ] Airflow connection google_cloud_default terkonfigurasi
[ ] Partitioning & clustering BigQuery terverifikasi lewat query plan
[ ] README.md di GitHub menjelaskan setup & cara run
[ ] Schema diagram (raw_prices → agg_prices → daily_summary) di dbdiagram.io / draw.io
```

---

## 📚 Referensi

- [CoinGecko API Docs — Simple Price](https://docs.coingecko.com/reference/simple-price)
- [Kafka Python Docs](https://kafka-python.readthedocs.io/)
- [PySpark Structured Streaming Guide](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)
- [spark-bigquery-connector (GitHub)](https://github.com/GoogleCloudDataproc/spark-bigquery-connector)
- [BigQuery Partitioned & Clustered Tables](https://cloud.google.com/bigquery/docs/partitioned-tables)
- [Apache Airflow Docs](https://airflow.apache.org/docs/)
- [Airflow Google Provider (BigQuery Operators)](https://airflow.apache.org/docs/apache-airflow-providers-google/stable/index.html)
- [pandas Docs](https://pandas.pydata.org/docs/)

---

> 💡 **Mentor Tip:** Perbedaan paling krusial dibanding versi MongoDB ada di dua tempat: (1) Spark **tidak bisa** `writeStream` langsung ke BigQuery — wajib lewat `foreachBatch` + GCS staging bucket, jangan lupa izin IAM-nya; (2) Airflow di sini **bukan** menjalankan streaming job, tapi menjaga kesehatannya (healthcheck), merapikan data (daily summary, cleanup), dan menjaga kualitasnya (DQ check) — pola umum di real production: **streaming job jalan sendiri, batch orchestrator mengawasi dari luar**. Good luck! 🚀
