@echo off
call "%~dp0env.cmd"
python "%PROJ%\src\kafka_stats.py" --interval 30
echo.
echo --- perintah bawaan Kafka (offset per partisi) ---
"%KAFKA_HOME%\bin\windows\kafka-get-offsets.bat" --bootstrap-server %MASTER_IP%:9092 --topic wiki.recentchange.raw --time -1
"%KAFKA_HOME%\bin\windows\kafka-consumer-groups.bat" --bootstrap-server %MASTER_IP%:9092 --describe --group wiki-monitor
