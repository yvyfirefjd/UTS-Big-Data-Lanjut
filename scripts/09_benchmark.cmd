@echo off
call "%~dp0env.cmd"
REM Standalone vs terdistribusi. Hasil tercatat otomatis di data\processed\benchmark.csv
REM (1) local[*] di Master saja
set SPARK_MASTER=local[*]
"%SPARK_HOME%\bin\spark-submit.cmd" --master local[*] "%PROJ%\src\soal3_sql.py"
REM (2) cluster: ubah jumlah worker di Panel Lab (1 lalu 2 worker), jalankan 07_sql.cmd tiap kondisi
echo Selanjutnya jalankan 07_sql.cmd dengan 1 worker, lalu dengan 2 worker. Bandingkan benchmark.csv.
