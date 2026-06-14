@echo off
chcp 65001 >nul
setlocal
cd /d "%~dp0"
set MASTER_URL=http://127.0.0.1:8000

echo ================================================
echo MapReduce Performance Benchmark
echo ================================================
echo.

echo [1/4] Starting master...
start "mapreduce-master" cmd /c python -S master.py --host 127.0.0.1 --port 8000 --base-dir . --task-timeout 30 --max-attempts 3
echo Waiting for master to start...
timeout /t 3 /nobreak >nul

echo [2/4] Starting worker-1...
start "worker-1" cmd /c python -S worker.py --master %MASTER_URL% --worker-id worker-1 --port 9001
echo [3/4] Starting worker-2...
start "worker-2" cmd /c python -S worker.py --master %MASTER_URL% --worker-id worker-2 --port 9002
echo Waiting for workers to start...
timeout /t 2 /nobreak >nul

echo [4/4] Running benchmark...
echo.
python -S benchmark.py --master %MASTER_URL% --input ..\input_medium.txt --output-prefix ..\benchmark --num-mappers 4 --num-reducers 2

echo.
echo ================================================
echo Benchmark complete!
echo Report: ..\benchmark_report.md
echo.
echo Dashboard: http://127.0.0.1:8000/dashboard
echo ================================================
echo.
echo Press any key to stop master and workers...
pause >nul

taskkill /f /fi "WINDOWTITLE eq mapreduce-master" 2>nul
taskkill /f /fi "WINDOWTITLE eq worker-1" 2>nul
taskkill /f /fi "WINDOWTITLE eq worker-2" 2>nul