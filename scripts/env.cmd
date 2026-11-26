@echo off
REM === SESUAIKAN path ini dengan instalasi di PC kamu (jalankan di MASTER dan WORKER) ===
set MASTER_IP=192.168.100.244
set KAFKA_HOME=C:\BigData\kafka
set SPARK_HOME=C:\BigData\spark
set PROJ=%~dp0..
set PYTHONPATH=%PROJ%\src
set PYSPARK_PYTHON=python
set HASH_SALT=ganti-salt-kelompok-ini
REM Folder bersama (opsional) agar worker bisa baca snapshot / checkpoint:
REM set SNAPSHOT_URI=file:////192.168.100.244/UTS1/wiki_snapshot.jsonl
REM set CHECKPOINT_BASE=file:////192.168.100.244/UTS1/checkpoint
