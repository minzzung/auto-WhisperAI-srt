"""
config.py - 프로젝트 공통 설정
--------------------------------
- 경로, 환경변수, 네트워크 타임아웃, 모델명 등
- main.py, tasks.py, utils.py에서 공통으로 참조
- 운영환경에서는 .env 또는 환경변수로 덮어쓰기를 권장
"""

import os
from pathlib import Path

# ============================================================
# 1) 기본 경로 설정
# ============================================================
# BASE_DIR: 프로젝트 루트 경로 (config.py 기준으로 2단계 위)
BASE_DIR = Path(__file__).resolve().parent.parent

# DATA_DIR: 데이터 저장 루트 (원본/출력/상태 JSON 모두 여기에)
#           필요 시 환경변수로 외부 경로로 변경 가능
DATA_DIR = BASE_DIR

# ============================================================
# 2) 주요 디렉터리
# ============================================================
INPUT_DIR  = DATA_DIR / "input"    # 다운로드 또는 업로드된 원본 파일
OUTPUT_DIR = DATA_DIR / "output"   # 변환 완료된 SRT 파일
STATUS_DIR = DATA_DIR / "status"   # 작업 상태/메타 JSON

# 디렉터리 미리 생성 (존재하지 않아도 자동 생성)
for d in (INPUT_DIR, OUTPUT_DIR, STATUS_DIR):
    d.mkdir(parents=True, exist_ok=True)

# ============================================================
# 3) Celery / Redis 설정
# ============================================================
# Redis URL (브로커 + 백엔드로 함께 사용)
# 예시: redis://localhost:6379/0
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

# ============================================================
# 4) Whisper 모델 설정
# ============================================================
# tiny / base / small / medium / large
# - 모델이 클수록 정확도 ↑, 속도/메모리 ↓
WHISPER_MODEL = os.getenv("WHISPER_MODEL", "tiny")

# ============================================================
# 5) 스트리밍 서버 연동 설정
# ============================================================
# - 특정 videoId의 원본을 다운로드할 때 사용
# - main.py → utils.build_streaming_url()에서 합성
#
# STREAMING_BASE_URL: 스트리밍 서버 베이스 URL
# 예: http://127.0.0.1:9001
#
# STREAMING_DOWNLOAD_PATH: videoId를 포함하는 경로 템플릿
# 예: /media/{videoId} → http://127.0.0.1:9001/media/VIDEO123
STREAMING_BASE_URL       = os.getenv("STREAMING_BASE_URL", "http://127.0.0.1:9001")
STREAMING_DOWNLOAD_PATH  = os.getenv("STREAMING_DOWNLOAD_PATH", "/media/{videoId}")

# ============================================================
# 6) 네트워크 타임아웃 / 재시도 설정
# ============================================================
# FETCH_TIMEOUT: 원본 파일 다운로드 최대 대기 시간(초)
# FETCH_RETRY: 다운로드 실패 시 재시도 횟수
# CALLBACK_TIMEOUT: 콜백 요청 최대 대기 시간(초)
# CALLBACK_RETRY: 콜백 실패 시 재시도 횟수
FETCH_TIMEOUT    = int(os.getenv("FETCH_TIMEOUT", "600"))
FETCH_RETRY      = int(os.getenv("FETCH_RETRY", "2"))
CALLBACK_TIMEOUT = int(os.getenv("CALLBACK_TIMEOUT", "10"))
CALLBACK_RETRY   = int(os.getenv("CALLBACK_RETRY", "3"))
