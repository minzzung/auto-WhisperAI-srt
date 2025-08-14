"""
tasks.py - Celery worker for Auto SRT
-------------------------------------
- Whisper 모델로 동영상/음성 파일을 받아 자막(SRT)을 생성한다.
- 한국어 SRT(원문) + 영어 SRT(번역) 둘 다(또는 일부) 생성 가능.
- 진행률/단계를 Celery backend와 status/*.json 에 모두 반영하여
  API 폴링(/api/v1/status, /api/apiStatus.do 등) 시 바로 확인 가능.

운영 팁:
- Windows 환경에서는 Celery prefork가 불안정할 수 있어 'solo' 풀 권장.
- GPU가 있으면 자동으로 CUDA를 사용, 없으면 CPU(FP32)로 폴백.
"""

from __future__ import annotations

import json
import logging
import os
import time
from pathlib import Path
from typing import Dict, Any, Optional

from celery import Celery

# Whisper 모델 로더 (openai/whisper)
from whisper import load_model

# (선택) GPU/CPU 자동 선택을 위해 torch 사용
try:
    import torch
except Exception:  # torch 미설치 시에도 CPU로 동작하도록 폴백
    torch = None

from . import config as CFG
from .utils import srt_time, http_post_json

# ============================================================
# Celery 앱 인스턴스 + Windows 안정화 옵션
# ============================================================
celery_app = Celery("tasks", broker=CFG.REDIS_URL, backend=CFG.REDIS_URL)

# Windows에서 prefork 문제/권한 오류 회피 + 부팅 재시도 경고 해결
if os.name == "nt":
    # CLI에서 --pool=solo 와 동일(프로세스 1개, 스레드/동기 실행)
    celery_app.conf.worker_pool = "solo"
    celery_app.conf.broker_connection_retry_on_startup = True

# ============================================================
# 로깅 설정 (Celery --loglevel=info/DEBUG 와 연동)
# ============================================================
logger = logging.getLogger(__name__)
if not logger.handlers:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
    )

def _log(msg: str, **kwargs):
    """일관된 포맷으로 로그 출력(키-값 페어를 한 줄에)."""
    if kwargs:
        logger.info("%s | %s", msg, {k: v for k, v in kwargs.items()})
    else:
        logger.info(msg)

# ============================================================
# Whisper 모델 로딩 (워커 프로세스당 1회)
# - GPU 사용 가능 시 CUDA, 아니면 CPU
# - 환경변수로 강제 가능: WHISPER_DEVICE, WHISPER_FP16
# ============================================================
_model = None
def _select_device() -> str:
    """
    사용 장치 선택:
    - 환경변수 WHISPER_DEVICE가 있으면 그대로 사용 (e.g. 'cuda', 'cpu')
    - 없고 torch.cuda 가능하면 'cuda', 아니면 'cpu'
    """
    env_dev = os.getenv("WHISPER_DEVICE")
    if env_dev:
        return env_dev
    if torch is not None and getattr(torch, "cuda", None) and torch.cuda.is_available():
        return "cuda"
    return "cpu"

def get_model():
    """Whisper 모델을 캐시하여 1회만 로드."""
    global _model
    if _model is None:
        model_name = getattr(CFG, "WHISPER_MODEL", "tiny")   # tiny/base/small/medium/large
        device = _select_device()
        fp16_env = os.getenv("WHISPER_FP16")  # "1"/"0" 등
        # fp16 사용 결정: 기본은 GPU일 때 True, CPU일 때 False
        fp16_default = (device == "cuda")
        use_fp16 = fp16_default if fp16_env is None else (fp16_env not in {"0", "false", "False"})
        _log(">>> Whisper 모델 로드 시작", model=model_name, device=device, fp16=use_fp16)
        t0 = time.perf_counter()
        # load_model은 device 를 인자로 받을 수 있음
        _model = load_model(model_name, device=device)
        _log(">>> Whisper 모델 로드 완료", secs=round(time.perf_counter() - t0, 2))
    return _model

# ============================================================
# 상태 파일 보조: 진행률/단계가 안 보일 때 빠르게 파악용
# ============================================================
def _status_path(media_id: str) -> Path:
    return CFG.STATUS_DIR / f"{media_id}.json"

def _merge_status(media_id: str, patch: Dict[str, Any]) -> Dict[str, Any]:
    """
    상태 파일(status/<media_id>.json)을 읽어 patch 병합 후 저장.
    - 파일이 없거나 손상되어도 안전하게 병합.
    """
    p = _status_path(media_id)
    base: Dict[str, Any] = {}
    if p.exists():
        try:
            base = json.loads(p.read_text("utf-8"))
        except Exception:
            base = {}
    base.update(patch or {})
    p.write_text(json.dumps(base, ensure_ascii=False, indent=2), "utf-8")
    return base

# ============================================================
# 진행 상태를 Celery backend와 status/*.json 둘 다에 반영
# ============================================================
def _bump(self, media_id: str, step: str, pct: Optional[int], msg: str):
    """
    - Celery backend(update_state)와 status 파일을 동시에 갱신.
    - pct가 None일 수 있으므로 조건부로만 percent를 반영.
    """
    # Celery 메타 갱신
    meta: Dict[str, Any] = {"step": step, "status": msg}
    if pct is not None:
        meta["percent"] = int(pct)
    self.update_state(state="PROGRESS", meta=meta)

    # status 파일 동기화
    patch = {"step": step, "stepStatus": msg, "status": "PROGRESS"}
    if pct is not None:
        patch["percent"] = int(pct)
    _merge_status(media_id, patch)

# ============================================================
# 음성/영상 → SRT 변환 태스크
# - 한국어 SRT: transcribe(language="ko")
# - 영어 SRT(번역): translate(task="translate")   ✅ 중요 수정
# ============================================================
@celery_app.task(bind=True, name="app.tasks.transcribe_task")
def transcribe_task(
    self,
    media_id: str,
    src_path: str,
    want_ko: bool = True,
    want_en: bool = True,
    srt_name_base: str | None = None,   # (옵션) SRT 파일명 베이스 강제 (예: 'js111')
):
    """
    Args:
        media_id: 상태/파일 묶음 식별자 (8자리)
        src_path: 다운로드된 원본 파일 경로
        want_ko: 한국어 SRT 생성 여부
        want_en: 영어 SRT 생성 여부(번역)
        srt_name_base: 출력 SRT 파일명의 베이스를 외부에서 고정하고 싶을 때 사용
                       (예: 'js111' → js111_ko.srt, js111_en.srt)

    동작 흐름(요약):
      1) 입력 검증(파일 존재/크기 확인) → start
      2) Whisper 모델 로드(1회 캐시)
      3) 한국어 SRT 생성 (옵션)
      4) 영어 SRT 생성(번역) (옵션)  ← task="translate" 사용
      5) 상태 파일 갱신 + 콜백 POST (옵션)
    """
    src = Path(src_path)

    # --- 0) 입력 검증 -------------------------------------------------
    if not src.exists():
        err = f"원본 파일을 찾을 수 없음: {src}"
        _log("!!! 입력 파일 없음", src=str(src))
        self.update_state(state="FAILURE", meta={"status": "error", "detail": err})
        raise FileNotFoundError(err)

    try:
        size_mb = round(src.stat().st_size / (1024 * 1024), 2)
    except Exception:
        size_mb = -1

    _log("=== transcribe_task 시작 ===", media_id=media_id, src=str(src), size_mb=size_mb, want_ko=want_ko, want_en=want_en)
    _bump(self, media_id, "start", 1, "작업 시작")

    # 출력 디렉토리 보장
    CFG.OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    try:
        # --- 1) 모델 로드 ---------------------------------------------
        t0 = time.perf_counter()
        _bump(self, media_id, "model_load", 3, "모델 로드 중")
        model = get_model()
        _log("모델 준비 완료", load_secs=round(time.perf_counter() - t0, 2))

        # SRT 파일명 베이스 계산
        original_name = src.name.split("_", 1)[1] if "_" in src.name else src.name
        srt_base = srt_name_base or Path(original_name).stem
        srt_ko = CFG.OUTPUT_DIR / f"{srt_base}_ko.srt"
        srt_en = CFG.OUTPUT_DIR / f"{srt_base}_en.srt"

        # --- 2) 한국어 SRT --------------------------------------------
        if want_ko:
            _bump(self, media_id, "ko_transcribe", 10, "한국어 트랜스크립션 중")
            t1 = time.perf_counter()
            _log("한국어 transcribe 시작")
            # 한국어로 강제 인식 → 한국어 자막
            r = model.transcribe(str(src), language="ko")
            _log("한국어 transcribe 종료", secs=round(time.perf_counter() - t1, 2))

            _log("한국어 SRT 쓰기 시작", path=str(srt_ko))
            with open(srt_ko, "w", encoding="utf-8") as f:
                for seg in r.get("segments", []):
                    i = seg["id"] + 1
                    f.write(f"{i}\n{srt_time(seg['start'])} --> {srt_time(seg['end'])}\n{seg['text'].strip()}\n\n")
            _bump(self, media_id, "ko_done", 60, "한국어 SRT 완료")
            _log("한국어 SRT 완료", path=str(srt_ko), exists=srt_ko.exists())

        # --- 3) 영어 SRT (번역) ---------------------------------------
        if want_en:
            # ✅ 번역 모드로 영어 생성 (원문이 한국어/일본어 등 어떤 언어든 영어로 번역)
            _bump(self, media_id, "en_translate", 70, "영어 번역 SRT 생성 중")
            t2 = time.perf_counter()
            _log("영어 translate 시작")
            # whisper는 task='translate' 를 주면 영어로 번역 생성
            r = model.transcribe(str(src), task="translate")
            _log("영어 translate 종료", secs=round(time.perf_counter() - t2, 2))

            _log("영어 SRT 쓰기 시작", path=str(srt_en))
            with open(srt_en, "w", encoding="utf-8") as f:
                for seg in r.get("segments", []):
                    i = seg["id"] + 1
                    f.write(f"{i}\n{srt_time(seg['start'])} --> {srt_time(seg['end'])}\n{seg['text'].strip()}\n\n")
            _bump(self, media_id, "en_done", 90, "영어 SRT 완료")
            _log("영어 SRT 완료", path=str(srt_en), exists=srt_en.exists())

        # --- 4) 상태 파일 병합 ----------------------------------------
        meta = _merge_status(media_id, {
            "mediaId": media_id,
            "fileName": original_name,
            "done": True,
            "status": "SUCCESS",
            "step": "finalize",
            "stepStatus": "완료",
            "percent": 100,
            "outputs": {
                "ko": srt_ko.name if want_ko and srt_ko.exists() else None,
                "en": srt_en.name if want_en and srt_en.exists() else None,
            },
        })

        # --- 5) 콜백 POST (선택) --------------------------------------
        api_return = meta.get("apiReturnUrl")
        if api_return:
            _log("콜백 전송 시도", url=api_return)
            try:
                http_post_json(
                    api_return,
                    {
                        "mediaId": media_id,
                        "taskId": meta.get("taskId"),
                        "fileName": meta.get("fileName"),
                        "status": "SUCCESS",
                        "outputs": meta.get("outputs"),
                    },
                    timeout=CFG.CALLBACK_TIMEOUT,
                    retry=CFG.CALLBACK_RETRY,
                )
                _log("콜백 전송 완료")
            except Exception as e:
                # 콜백 실패는 작업 자체의 성공/실패와 무관(로깅만)
                _log("콜백 전송 실패 (무시)", error=str(e))

        _bump(self, media_id, "finalize", 100, "완료")
        _log("=== transcribe_task 완료 ===", media_id=media_id)
        return {"ok": True, "percent": 100}

    except Exception as e:
        # 워커 예외 → Celery 메타 + status 파일에 실패 기록
        detail = str(e)
        _log("!!! 작업 실패", error=detail)
        self.update_state(state="FAILURE", meta={"status": "error", "detail": detail})
        _merge_status(media_id, {"status": "FAILURE", "step": "error", "stepStatus": detail})
        raise
