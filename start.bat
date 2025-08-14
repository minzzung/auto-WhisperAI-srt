@echo off
cd /d C:\Users\mj\Desktop\auto-srt
title Whisper Subtitle Generator

echo [1/4] Activating virtual environment...
call venv\Scripts\activate

echo [2/4] Starting Celery worker...
start "Celery Worker" cmd /k celery -A app.tasks worker --pool=solo --loglevel=DEBUG -n w1@%h

echo [3/4] Starting FastAPI server...
start "FastAPI Server" cmd /k uvicorn app.main:app --reload

timeout /t 2 > nul
echo [4/4] Running auto subtitle watcher...
python auto_srt_celery.py

pause
