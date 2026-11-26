@echo off
call "%~dp0env.cmd"
python "%PROJ%\src\export_topic.py"
for /f %%A in ('find /c /v "" ^< "%PROJ%\data\raw\wiki_snapshot.jsonl"') do echo baris: %%A
echo Salin data\raw\wiki_snapshot.jsonl ke path YANG SAMA di PC Worker (atau pakai folder bersama).
