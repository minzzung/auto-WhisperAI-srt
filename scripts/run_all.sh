#!/usr/bin/env bash
export PYTHONPATH="$(cd "$(dirname "$0")"/.. && pwd)"
# 터미널 2개 추천: 아래 두 줄을 각기 실행
uvicorn app.main:app --reload --port 8000
# 다른 터미널:
# celery -A app.tasks.celery_app worker -l info
