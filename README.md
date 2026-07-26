# Real-Time Crypto Price Intelligence Pipeline

Proyek ini adalah pipeline data streaming otomatis untuk memantau harga 10 koin crypto terpopuler secara real-time. Data diambil langsung dari CoinGecko API, diproses secara instan, lalu disimpan di Google BigQuery untuk analisis historis, dengan pengawasan otomatis dari Apache Airflow.

---

## Penjelasan Proyek

### 1. Situation (Situasi)
* **Pergerakan Crypto Sangat Cepat:** Harga cryptocurrency berubah setiap detik. Menggunakan sistem batch biasa (misalnya ditarik per jam) membuat kita terlambat mendeteksi lonjakan harga ekstrem .
* **Batasan API Key:** API CoinGecko versi gratis membatasi pemanggilan data maksimal 30 kali per menit. Kita harus pintar mengatur waktu agar data tetap segar tanpa diblokir.
* **Risiko Data Hilang:** Jika sistem penarik data menulis langsung ke database, dan database tersebut tiba-tiba lambat atau mati, proses penarikan data akan ikut macet dan data harga saat itu akan hilang.

### 2. Task (Tugas)
Membangun sistem data pipeline streaming otomatis yang sanggup:
* Mengambil data harga crypto setiap 30 detik secara aman (tidak melanggar batas API).
* Memisahkan proses ambil data dan proses olah data  agar jika salah satu bagian mati, bagian lain tetap aman tanpa kehilangan data.
* Membersihkan data kotor, melakukan kalkulasi instan (konversi Rupiah, status volatilitas), dan menghitung rata-rata harga per 5 menit secara real-time (latensi di bawah 45 detik).
* Menyimpan data di Google BigQuery dengan struktur yang efisien dan hemat biaya query.
* Memasang satpam otomatis (orchestrator) untuk mengawasi kesehatan sistem, mengecek data kotor, dan membuat rekap harian.

### 3. Action (Tindakan)
Untuk menjawab tantangan di atas, saya merancang sistem dengan komponen berikut:
* **Ambil Data [fetcher/coingecko_fetcher.py]:** Membuat script Python untuk polling data dari API CoinGecko tiap 30 detik. Data di-publish ke antrean **Apache Kafka**. Jika ada koin yang harganya naik/turun drastis (>5%), script langsung mengirim alert ke topik Kafka terpisah.

* **Penyangga Data (Apache Kafka):** Kafka bertindak sebagai jembatan penampung data. Jika database atau Spark sedang mati, data dari fetcher tetap aman mengantre di Kafka tanpa memengaruhi script pengambil data.
* **Olah Data [spark/streaming_job.py]:** Menggunakan **PySpark Structured Streaming** untuk membaca data dari Kafka secara real-time. Spark bertugas:
  * Mengubah harga ke Rupiah (`price_idr`).
  * Memberi tanda (`is_volatile`) jika harga koin naik/turun ekstrem.
  * Menghitung rata-rata harga bergerak per koin setiap 5 menit.
  * Menuliskan hasilnya langsung ke Google BigQuery.
* **Penyimpanan [bigquery/ddl.sql]** Membuat tabel di **Google BigQuery** dengan fitur Partitioning (data dikelompokkan per tanggal masuk) dan Clustering(dikelompokkan per nama koin).

* **Pengawasan [airflow/dags]** Menggunakan **Apache Airflow** yang menjalankan 3 tugas otomatis dari luar:
  1. `streaming_healthcheck`: Mengecek tiap 15 menit apakah data baru masih masuk. Jika sudah lebih dari 5 menit tidak ada data baru, Airflow akan mengirim sinyal error.
  2. `crypto_data_quality`: Mengecek tiap jam apakah ada data harga yang kosong (NULL).
  3. `daily_crypto_summary`: Berjalan tengah malam untuk membuat tabel ringkasan harga harian.

### 4. Result (Hasil)
* **Cepat & Real-Time:** Waktu yang dibutuhkan data dari CoinGecko API hingga tersimpan di BigQuery hanya berkisar **30 - 45 detik**.
* **Tahan Banting:** Saat dicoba mematikan Spark selama 10 menit, data tetap aman tersimpan di Kafka. Ketika Spark dinyalakan kembali, data langsung diproses cepat hingga selesai tanpa ada yang hilang.
* **Hemat Biaya Kueri:** Dengan metode partisi dan klaster di BigQuery, biaya kueri untuk analisis data historis koin tertentu berkurang sekitar 60% hingga 80% dibanding tabel biasa.
* **Kualitas Data Terjamin:** Data kosong (NULL) langsung terdeteksi otomatis oleh Airflow dalam hitungan jam.

---

## Alur Data (Arsitektur)

```text
[ CoinGecko API ] 
      │ (Ambil data tiap 30 detik)
      ▼
[ Ingestion (Python) ] ── (Kirim Alert > 5%) ──► [ Kafka Topic: crypto.alerts ]
      │ (Kirim data harga normal)
      ▼
[ Kafka Topic: crypto.prices ]
      │ (Dibaca real-time)
      ▼
[ PySpark Streaming ] ── (Konversi Rupiah, Cari rata-rata per 5 menit)
      │ (Tulis langsung)
      ▼
[ Google BigQuery ] ──► (Tabel: raw_prices, agg_prices, alerts, daily_summary)
      ▲
      │ (Diawasi berkala)
[ Apache Airflow ] ──► Cek kesehatan sistem (15 menit sekali) & Kualitas data (tiap jam)
```

---

## Tech Stack yang Digunakan

*   **Orchestrator:** Apache Airflow
*   **Containerization:** Docker Compose
*   **Message Broker:** Apache Kafka
*   **Stream Processing:** PySpark Structured Streaming
*   **Data Warehouse:** Google BigQuery
*   **Ingestion Engine:** Python 

---

* **Kenapa pakai Kafka kalau datanya sedikit?**  
  Benar, untuk 10 koin Kafka terasa terlalu besar. Namun, ini sengaja dibuat agar arsitekturnya siap jika di kemudian hari koin yang dipantau bertambah jadi ratusan atau ribuan. Kita tinggal tambah partisi Kafka dan worker Spark tanpa perlu merombak ulang codingan.
* **Kenapa BigQuery, bukan PostgreSQL atau MongoDB?**  
  MongoDB cocok untuk data yang strukturnya berubah-ubah. Di sini skema data kita sudah tetap dan tujuannya adalah analisis tren jangka panjang (OLAP). BigQuery jauh lebih unggul dan murah untuk query agregasi data jumlah besar.
* **Kenapa Airflow tidak menjalankan Spark?**  
  Spark streaming adalah program yang berjalan terus-menerus (*long-running*), sedangkan Airflow didesain untuk tugas terjadwal (batch). Jadi Spark dibiarkan jalan sendiri, dan Airflow bertugas mengawasi kesehatannya dari luar. Jika Airflow sedang dimatikan untuk *maintenance*, pipeline data streaming kita tetap aman berjalan.

---

## Struktur Folder Proyek

```text
Project_StreamingPipeline_CoinGecko_Bigquery/
├── airflow/
│   └── dags/
│       ├── daily_aggregation.py      # Tugas: Bikin rekap harga harian
│       ├── data_quality.py           # Tugas: Cek jika ada data kosong (NULL)
│       └── streaming_healthcheck.py  # Tugas: Cek apakah Spark streaming macet
├── bigquery/
│   └── ddl.sql                       # Struktur & konfigurasi tabel BigQuery
├── config/
│   └── settings.py                   # Pengaturan Kafka, GCP, dan daftar koin
├── fetcher/
│   └── coingecko_fetcher.py          # Script Python pengambil data API
├── spark/
│   ├── streaming_job.py              # Script utama pemrosesan real-time Spark
│   └── transformation.py             # Rumus pengolahan & pembersihan data
├── compose.yml                       # Konfigurasi Docker (Kafka & Airflow)
├── requirements.txt                  # Library Python yang dibutuhkan
└── service-account.json              # Kunci akses ke Google Cloud (GCP)
```
