"""Konfigurasi terpusat. Ubah lewat environment variable, bukan edit kode, supaya
sama di PC Master dan PC Worker."""
import os
from pathlib import Path

MASTER_IP = os.getenv("MASTER_IP", "192.168.100.244")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", f"{MASTER_IP}:9092")
TOPIC = os.getenv("TOPIC", "wiki.recentchange.raw")
SPARK_MASTER = os.getenv("SPARK_MASTER", f"spark://{MASTER_IP}:7077")

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"
PROC = ROOT / "data" / "processed"
JSONL = RAW / "wiki_snapshot.jsonl"

# Worker harus bisa membaca snapshot. Opsi: (a) salin file ke path yang SAMA di
# kedua PC, atau (b) set SNAPSHOT_URI ke folder bersama, mis. file:////192.168.100.244/UTS1/wiki_snapshot.jsonl
SNAPSHOT_URI = os.getenv("SNAPSHOT_URI", JSONL.as_uri())

# State store streaming ditulis EXECUTOR -> pada 2 PC wajib folder bersama (UNC/SMB)
CHECKPOINT_BASE = os.getenv("CHECKPOINT_BASE", (PROC / "checkpoint").as_uri())

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
USER_AGENT = os.getenv(
    "WIKI_UA",
    "UTS153-BigData-Amikom/1.0 (mahasiswa S1 Informatika Amikom Yogyakarta; tugas UTS Big Data; contoh@students.amikom.ac.id)",
)
HASH_SALT = os.getenv("HASH_SALT", "uts153-ganti-salt-ini")
CONSUMER_GROUP = "wiki-monitor"
