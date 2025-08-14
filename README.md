# 🎬 Auto-SRT Backend (FastAPI + Celery + Whisper)
> **영상 파일(스트리밍/로컬/URL)을 받아 자동으로 한국어/영어 SRT 자막을 생성하는 백엔드 서비스**  
> FastAPI + Celery + Redis + OpenAI Whisper 기반

---

## 📌 기능
- **스트리밍 서버 연동**: `videoId`를 기반으로 다운로드
- **로컬/URL 업로드 지원**: `file:///` 또는 `http(s)://` 형식
- **한국어 자막 생성** + **영어 번역 자막 생성**
- **작업 상태 조회**, **진행률 조회**
- **자막 / 원본 파일 다운로드**
- **완료 콜백 전송** (TG 스타일 호환)
- **TG API 호환 엔드포인트** 제공 (`/api/apiVodEncUpload.do`, `/api/apiStatus.do`, `/api/apiPercent.do`, `/api/apiFileDownload.do`)

---

## 📂 프로젝트 구조
```plaintext
auto-srt/
│
├── app/
│   ├── main.py         # FastAPI 백엔드
│   ├── tasks.py        # Celery 비동기 자막 생성 작업
│   ├── utils.py        # 공통 유틸 함수
│   ├── config.py       # 환경변수(.env) 불러오기
│   └── __init__.py
│
├── input/              # 다운로드된 원본 파일 저장
├── output/             # 생성된 SRT 저장
├── status/             # 상태 JSON 저장
│
├── .env.example        # 환경변수 예시 파일
├── requirements.txt    # 의존성 목록
└── README.md
```

---

## 🛠 설치

### 1) 저장소 클론
```bash
git clone https://github.com/yourname/auto-srt.git
cd auto-srt
```

### 2) 가상환경 생성 & 패키지 설치
```bash
python -m venv venv
source venv/bin/activate     # Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### 3) `.env` 설정
```bash
cp .env.example .env
# 필요에 맞게 REDIS_URL, STREAMING_BASE_URL, 인증정보 등 수정
```

---

## 🚀 실행

### 1) Redis 실행
```bash
docker run -d --name redis -p 6379:6379 redis
```

### 2) Celery 워커 실행
```bash
celery -A app.tasks.celery_app worker --loglevel=INFO
```
Windows에서는:
```bash
celery -A app.tasks.celery_app worker --loglevel=INFO --pool=solo
```

### 3) FastAPI 서버 실행
```bash
uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
```

---

## 📡 API 사용법

### 1) TG 스타일 업로드 & 작업 시작
```bash
curl "http://localhost:8000/api/apiVodEncUpload.do?apiFilePath=file:///C:/videos/test.mp4&apiFileName=test.mp4&apiId=TEST-001&encType=video&apiReturnUrl=http://127.0.0.1:5001/callback"
```
- `apiFilePath`: 원본 파일 위치 (`http(s)://` 또는 `file:///` 또는 절대경로)
- `apiFileName`: 표시용 파일명
- `apiId`: 외부 시스템 매칭 키
- `encType`: 미디어 타입
- `apiReturnUrl`: 작업 완료 시 콜백 받을 URL

---

### 2) 상태 조회
```bash
curl "http://localhost:8000/api/apiStatus.do?apiId=TEST-001"
```
응답 예:
```json
{
  "mediaId": "1bf7d516",
  "apiId": "TEST-001",
  "originalFileName": "test.mp4",
  "status": "PROGRESS",
  "percent": 35,
  "step": "ko_transcribe",
  "stepStatus": "한국어 트랜스크립션 중"
}
```

---

### 3) 진행률 조회
```bash
curl "http://localhost:8000/api/apiPercent.do?apiId=TEST-001"
```
```json
{"percent": 80}
```

---

### 4) 자막 다운로드
```bash
# 한국어 SRT
curl -OJ "http://localhost:8000/api/apiFileDownload.do?apiId=TEST-001&type=subtitle&lang=ko"

# 영어 SRT
curl -OJ "http://localhost:8000/api/apiFileDownload.do?apiId=TEST-001&type=subtitle&lang=en"
```

다운로드 파일명 예:
```
test_ko.srt
test_en.srt
```

---

### 5) 웹 미리보기
```plaintext
http://localhost:8000/a/TEST-001
```
- HTML `<video>` 플레이어와 자막 `<track>` 자동 로드

---

## 🔄 콜백 예시
작업 완료 시 `apiReturnUrl`로 POST 요청:
```json
{
  "mediaId": "1bf7d516",
  "taskId": "ad8202a0-b39a-4ba1-b1bc-14741f871621",
  "fileName": "test.mp4",
  "status": "SUCCESS",
  "outputs": {
    "ko": "test_ko.srt",
    "en": "test_en.srt"
  }
}
```

---

## ⚙ 환경변수 (.env.example)
```env
REDIS_URL=redis://localhost:6379/0
WHISPER_MODEL=tiny
STREAMING_BASE_URL=http://127.0.0.1:9001
STREAMING_DOWNLOAD_PATH=/media/{videoId}
FETCH_TIMEOUT=600
FETCH_RETRY=2
CALLBACK_TIMEOUT=10
CALLBACK_RETRY=3
STREAMING_COOKIE=key1=val; key2=val
STREAMING_AUTH=Authorization: Bearer xxx; X-Org: myteam
```

---

## 📄 라이선스
MIT License
