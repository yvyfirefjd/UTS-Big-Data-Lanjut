@echo off
call "%~dp0env.cmd"
REM key = wiki:title -> 6 partisi, replikasi 1 (broker tunggal), retensi 7 hari
"%KAFKA_HOME%\bin\windows\kafka-topics.bat" --bootstrap-server %MASTER_IP%:9092 --create --if-not-exists ^
  --topic wiki.recentchange.raw --partitions 6 --replication-factor 1 --config retention.ms=604800000
"%KAFKA_HOME%\bin\windows\kafka-topics.bat" --bootstrap-server %MASTER_IP%:9092 --describe --topic wiki.recentchange.raw
