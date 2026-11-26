@echo off
call "%~dp0env.cmd"
REM "04_consumer.cmd" = jalankan; "04_consumer.cmd analyze" = hitung hilang/ganda
python "%PROJ%\src\consumer_test.py" %1
