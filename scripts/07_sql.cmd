@echo off
call "%~dp0env.cmd"
"%SPARK_HOME%\bin\spark-submit.cmd" --master spark://%MASTER_IP%:7077 --conf spark.driver.host=%MASTER_IP% "%PROJ%\src\soal3_sql.py"
