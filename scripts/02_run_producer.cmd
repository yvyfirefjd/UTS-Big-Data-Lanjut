@echo off
call "%~dp0env.cmd"
REM Argumen opsional: durasi menit. Contoh: 02_run_producer.cmd 120   (kosong = sampai Ctrl+C)
if "%1"=="" (python "%PROJ%\src\producer.py") else (python "%PROJ%\src\producer.py" --minutes %1)
