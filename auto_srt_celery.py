# auto_srt_celery.py
# input 폴더를 주기적으로 감시하고, 새로운 mp4 발견시 Celery 작업 등록

import time
from pathlib import Path
from tasks import transcribe_to_srt

# 폴더 경로 설정
INPUT_DIR = Path("input")         # 변환할 mp4 넣는 폴더
OUTPUT_DIR = Path("output")       # SRT 저장 폴더
STATUS_DIR = OUTPUT_DIR / "status"  # 상태파일 저장 폴더
PROCESSED_FILES = set()           # 처리 완료된 파일 이름 집합(메모리)

def main():
    # 폴더 없으면 생성
    INPUT_DIR.mkdir(exist_ok=True)
    OUTPUT_DIR.mkdir(exist_ok=True)
    STATUS_DIR.mkdir(exist_ok=True)
    print("폴더 감시 및 자동 자막 변환 시작!")

    while True:
        # input 폴더의 모든 mp4 파일을 순회
        for mp4_file in INPUT_DIR.glob("*.mp4"):
            status_path = STATUS_DIR / f"{mp4_file.stem}.json"
            # ① 이미 처리했거나 상태파일이 존재하면 스킵(중복 변환 방지)
            if mp4_file.name in PROCESSED_FILES or status_path.exists():
                continue
            # ② Celery Task 등록 (비동기 변환)
            transcribe_to_srt.delay(str(mp4_file), str(OUTPUT_DIR), str(STATUS_DIR))
            PROCESSED_FILES.add(mp4_file.name)
            print(f"[등록] {mp4_file.name} → SRT 변환 요청")

        time.sleep(3)  # 3초마다 폴더 재확인(폴링)

if __name__ == "__main__":
    main()
