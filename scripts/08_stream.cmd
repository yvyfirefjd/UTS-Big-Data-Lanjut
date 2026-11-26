@echo off
call "%~dp0env.cmd"
REM 08_stream.cmd <trigger_detik> <nama_checkpoint> <menit>
REM  4b: 08_stream.cmd 10 run10 5   lalu   08_stream.cmd 30 run30 5
REM  4c: jalankan 08_stream.cmd 10 run10 3, hentikan, lalu ULANGI dengan nama checkpoint yang SAMA
set T=%1& if "%T%"=="" set T=10
set C=%2& if "%C%"=="" set C=run10
set M=%3& if "%M%"=="" set M=5
"%SPARK_HOME%\bin\spark-submit.cmd" --master spark://%MASTER_IP%:7077 --conf spark.driver.host=%MASTER_IP% ^
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3 "%PROJ%\src\soal4_streaming.py" --trigger %T% --ckpt %C% --minutes %M%
