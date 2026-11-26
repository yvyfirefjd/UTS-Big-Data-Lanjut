# UTS-1 — ST153 Big Data & Predictive Analytics Lanjut
Pemantauan Edit Wikipedia Real-Time (Kafka + Spark). Topologi: **PC Master** (Kafka, Spark Master, Worker, driver) + **PC Worker** (Spark Worker).

## Struktur
```
notebooks/ soal1_kafka_ingestion  soal2_spark_rdd  soal3_dataframe_sql  soal4_structured_streaming (.ipynb)
src/      config.py schema.py spark_common.py producer.py kafka_stats.py consumer_test.py
          export_topic.py soal2_rdd.py soal3_sql.py soal4_streaming.py verify_streaming.py
scripts/  env.cmd 01..09_*.cmd
data/raw  wiki_snapshot.jsonl (hasil ekspor)     data/processed  log, benchmark.csv, dashboard/, checkpoint/
LAPORAN.md  kerangka laporan + tabel keputusan desain
```

## Persiapan (sekali)
1. Edit `scripts\env.cmd` (path KAFKA_HOME, SPARK_HOME). `pip install -r requirements.txt` di **Master**.
2. **Kafka agar bisa diakses Worker** — di `config\server.properties` (KRaft, Kafka 4.x tanpa ZooKeeper):
   `listeners=PLAINTEXT://:9092,CONTROLLER://:9093` dan `advertised.listeners=PLAINTEXT://192.168.100.244:9092`
   (jangan `localhost`, kalau tidak executor di Worker gagal konek).
3. Firewall Windows Master: buka TCP 9092, 7077, 8080, 4040-4045 dan port driver; Worker: izinkan koneksi masuk dari Master.
4. Worker memakai Python & versi Spark yang **sama** dengan Master. Panel Lab: Nyalakan Spark Master + Kafka di Master; jalankan Worker di kedua PC.
5. Snapshot JSONL & checkpoint streaming harus terbaca oleh kedua PC (lihat komentar di `env.cmd`).

## Urutan pengerjaan
| Langkah | Perintah | Bukti untuk laporan |
|---|---|---|
| Soal 1a | `01_create_topic.cmd` | output `--describe` |
| Soal 1b | `02_run_producer.cmd` (biarkan **berjam-jam**: 200.000 pesan ≈ 1–2 jam pada ±30–60 pesan/dtk), `03_kafka_stats.cmd` | jumlah, laju, offset per partisi, `producer.log` |
| Soal 1c | `04_consumer.cmd` → Ctrl+C ±2 mnt → ulang → `04_consumer.cmd analyze` | output `analyze` (hilang / ganda) |
| Ekspor | hentikan producer → `05_export.cmd` → salin ke Worker | jumlah baris |
| Soal 2 | `06_rdd.cmd` (biarkan terbuka, screenshot UI :4040 Stages/Jobs/Storage) | output konsol + tabel Job-Stage-Task |
| Soal 3 | `07_sql.cmd` (screenshot tab SQL + Stages) | output konsol |
| Soal 4a/b | `08_stream.cmd 10 run10 5` lalu `08_stream.cmd 30 run30 5` | `data\processed\stream_metrics_*.jsonl` |
| Soal 4c | `08_stream.cmd 10 run10 3` → hentikan → ulang nama sama → hentikan producer → `spark-submit ... verify_streaming.py --ckpt run10` | output verify |
| Benchmark | `09_benchmark.cmd`, 07_sql dengan 1 dan 2 worker | `data\processed\benchmark.csv` |

## Risiko yang perlu dicek lebih dulu
- **Python 3.14 + PySpark 4.1.3**: bila worker Python error saat pickle/cloudpickle, pakai Python 3.12/3.13 untuk `PYSPARK_PYTHON`.
- **Konektor Kafka** (`spark-sql-kafka-0-10_2.13:4.1.3`) diunduh via `--packages` (butuh internet di Master). Offline: letakkan jar-nya di `%SPARK_HOME%\jars` di kedua PC. Jika gagal total, soal 4 boleh micro-batch manual (lihat catatan soal).
- **Checkpoint multi-PC**: state store ditulis executor → pakai folder SMB bersama (`CHECKPOINT_BASE`). Bila UNC bermasalah di Hadoop/Windows, jalankan Soal 4 hanya dengan executor di Master dan jelaskan sebagai keterbatasan.
- Aliran Wikimedia tidak bisa diakses dari jaringan lab → lapor dosen (sesuai soal).
