@echo off
setlocal

REM Windows runner for the Python distributed MapReduce demo.
REM Put this file in the python directory and run it from Anaconda Prompt/CMD.

set MASTER_URL=http://127.0.0.1:8000

echo [1/6] Save mapper.pkl and reducer.pkl...
python -S save.py
if errorlevel 1 goto error

echo [2/6] Clean old output files...
if exist mr-tmp rmdir /s /q mr-tmp
if exist ..\output_distributed.txt del /q ..\output_distributed.txt

echo [3/6] Start master...
start "mapreduce-master" cmd /k python -S master.py --host 127.0.0.1 --port 8000 --base-dir . --task-timeout 10 --max-attempts 3

echo [4/6] Start workers...
start "mapreduce-worker-1" cmd /k python -S worker.py --master %MASTER_URL% --worker-id worker-1 --host 127.0.0.1 --port 9001
start "mapreduce-worker-2" cmd /k python -S worker.py --master %MASTER_URL% --worker-id worker-2 --host 127.0.0.1 --port 9002

echo Waiting for services to start...
timeout /t 3 /nobreak > nul

echo [5/6] Submit wordcount job...
python -S client.py --master %MASTER_URL% submit ^
  --input ..\input.txt ^
  --output ..\output_distributed.txt ^
  --mapper .\mapper.pkl ^
  --reducer .\reducer.pkl ^
  --num-mappers 3 ^
  --num-reducers 2 ^
  --enable-combine ^
  --combiner .\combiner.pkl ^
  --compress-shuffle ^
  --wait
if errorlevel 1 goto error

echo [6/6] Show result...
echo.
echo ===== output_distributed.txt =====
type ..\output_distributed.txt

echo.
echo Done. You can close the master and worker CMD windows manually.
pause
exit /b 0

:error
echo.
echo Failed. Please check master/worker windows or log output.
pause
exit /b 1
