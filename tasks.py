# tasks.py
# Celery Task: mp4 파일을 srt로 변환하고, 상태 파일로 기록

from celery import Celery
from whisper import load_model
from pathlib import Path
import json

# Celery 앱 설정 (broker: redis, backend: redis)
celery_app = Celery(
    "tasks",
    broker="redis://localhost:6379/0",
    backend="redis://localhost:6379/0",
)

# Whisper 모델 미리 로딩 (medium 권장)
model = load_model("medium")

# SRT 타임코드 포맷팅 함수
def format_srt_time(seconds):
    h = int(seconds // 3600)
    m = int((seconds % 3600) // 60)
    s = int(seconds % 60)
    ms = int((seconds - int(seconds)) * 1000)
    return f"{h:02}:{m:02}:{s:02},{ms:03}"

# 상태파일(json) 기록 함수
def write_status(status_dir, filename, state, progress, msg):
    status = {
        "filename": filename,
        "state": state,        # STARTED, TRANSCRIBED, SUCCESS, FAILURE 등
        "progress": progress,  # 0~100%
        "msg": msg
    }
    status_path = status_dir / f"{Path(filename).stem}.json"
    with open(status_path, "w", encoding="utf-8") as f:
        json.dump(status, f, ensure_ascii=False, indent=2)

# 실제 변환(비동기 Task) 함수
@celery_app.task
def transcribe_to_srt(mp4_path, output_dir, status_dir):
    """
    mp4_path: 변환할 영상 경로(str)
    output_dir: SRT 저장 폴더(str)
    status_dir: 상태파일 저장 폴더(str)
    """
    mp4_path = Path(mp4_path)
    output_dir = Path(output_dir)
    status_dir = Path(status_dir)
    base_name = mp4_path.stem
    srt_path = output_dir / f"{base_name}.srt"
    idx = 1
    # 중복 방지: 동일 이름 SRT 이미 있으면 뒤에 번호 붙임
    while srt_path.exists():
        srt_path = output_dir / f"{base_name}_{idx}.srt"
        idx += 1

    try:
        # 상태: 시작
        write_status(status_dir, mp4_path.name, "STARTED", 10, "자막 변환 시작")
        # Whisper 모델로 mp4 → 텍스트 변환
        result = model.transcribe(str(mp4_path), language="ko")
        # 상태: 변환 완료(SRT 생성 직전)
        write_status(status_dir, mp4_path.name, "TRANSCRIBED", 70, "자막 변환 완료, SRT 파일 생성 중")
        # SRT 파일로 저장
        with open(srt_path, "w", encoding="utf-8") as f:
            for segment in result["segments"]:
                f.write(f"{segment['id'] + 1}\n")
                f.write(f"{format_srt_time(segment['start'])} --> {format_srt_time(segment['end'])}\n")
                f.write(segment['text'].strip() + "\n\n")
        # 상태: 성공
        write_status(status_dir, mp4_path.name, "SUCCESS", 100, f"SRT 저장 완료: {srt_path.name}")
    except Exception as e:
        # 상태: 실패
        write_status(status_dir, mp4_path.name, "FAILURE", 0, f"에러 발생: {e}")
        raise
