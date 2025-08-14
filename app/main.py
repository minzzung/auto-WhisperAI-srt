"""
main.py - FastAPI backend for Auto SRT
--------------------------------------
- 입력(원본 동영상)을 스트리밍 서버/로컬 경로/HTTP URL 등에서 확보
- Whisper 기반 자막(SRT) 생성은 Celery 워커로 비동기 처리
- 상태 조회/다운로드/미리보기/삭제 API 제공
- 기존 TG 서버와의 하위호환(alias) 엔드포인트 제공

핵심 개념:
- mediaId: 백엔드가 발급하는 8자리 식별자(상태/파일 묶음 단위)
- apiId: 외부 시스템(TG 등)이 넘겨주는 매칭키(요청마다 유니크 권장)
- status/*.json: 진행 상황을 저장하는 메타 파일(폴링/복구/디버깅에 활용)
"""

from __future__ import annotations

import json
import re
import shutil
import time
import uuid
from pathlib import Path
from typing import Optional
from urllib.parse import urlparse, unquote

from fastapi import FastAPI, Form, HTTPException, Query
from fastapi.responses import FileResponse, HTMLResponse
from celery.result import AsyncResult

# 프로젝트 설정/태스크/유틸 ----------------------------
from . import config as CFG
from .tasks import celery_app, transcribe_task
from .utils import build_streaming_url, download_to_file, find_src_by_media_id

# (선택) 스트리밍 서버 접근에 인증이 필요한 경우의 헤더 생성기
# utils에 없으면 빈 dict를 반환하는 폴백으로 동작
try:
    from .utils import build_streaming_headers  # type: ignore
except Exception:  # pragma: no cover
    def build_streaming_headers() -> dict:
        """스트리밍 서버 인증 헤더/쿠키 구성(없으면 빈 헤더)."""
        return {}

# -----------------------------------------------------
# FastAPI Application
# -----------------------------------------------------
app = FastAPI(title="Auto SRT Backend (Streaming-Integrated)")


# =====================================================================
# 내부 헬퍼: 상태 메타 파일 로드/저장/병합, 파일명 sanitize, 삭제검사
# =====================================================================

def _meta_path(media_id: str) -> Path:
    """주어진 media_id의 상태 JSON 파일 경로를 반환."""
    return CFG.STATUS_DIR / f"{media_id}.json"


def _read_meta(media_id: str) -> dict:
    """
    상태 JSON을 읽어 dict로 반환.
    - 파일이 없으면 404
    - JSON 파싱 실패 시 500
    """
    p = _meta_path(media_id)
    if not p.exists():
        raise HTTPException(404, "not found")
    try:
        return json.loads(p.read_text("utf-8"))
    except Exception as e:
        raise HTTPException(500, f"status file broken: {e}")


def _write_meta(media_id: str, meta: dict) -> None:
    """상태 JSON을 보기 좋게 저장(UTF-8, 들여쓰기)."""
    _meta_path(media_id).write_text(json.dumps(meta, ensure_ascii=False, indent=2), "utf-8")


def _merge_meta(media_id: str, patch: dict) -> dict:
    """
    기존 메타를 읽어와 patch를 병합 후 저장하고 결과를 반환.
    - 메타 파일이 없거나 깨진 경우에도 안전하게 병합.
    """
    base = {}
    p = _meta_path(media_id)
    if p.exists():
        try:
            base = json.loads(p.read_text("utf-8"))
        except Exception:
            base = {}
    base.update(patch or {})
    _write_meta(media_id, base)
    return base


def _load_meta_by_media_or_api(media_id: Optional[str], api_id: Optional[str]) -> dict:
    """
    mediaId 또는 apiId로 상태 메타를 찾아 반환.
    우선순위:
    1) mediaId가 주어지면 무조건 그걸 사용
    2) apiId만 주어지면 status/*.json 중 해당 apiId의 '최신' 항목을 선택
       - createdAt 필드가 있으면 그 값(Unix epoch sec)을 사용
       - 없으면 파일의 mtime(수정 시각)을 사용
    """
    if media_id:
        return _read_meta(media_id)
    if api_id:
        candidates = []
        for p in CFG.STATUS_DIR.glob("*.json"):
            try:
                meta = json.loads(p.read_text("utf-8"))
            except Exception:
                continue
            if meta.get("apiId") == api_id:
                ts = meta.get("createdAt")
                if not isinstance(ts, (int, float)):
                    try:
                        ts = p.stat().st_mtime
                    except Exception:
                        ts = 0
                candidates.append((ts, meta))
        if candidates:
            candidates.sort(key=lambda x: x[0], reverse=True)
            return candidates[0][1]  # 가장 최신
    raise HTTPException(404, "not found")


def _safe_filename(name: str) -> str:
    """
    저장/표시용 파일명 안전화:
    - 경로 구분자 제거
    - 허용되지 않는 문자는 '_'로 치환
    - 비어 있으면 기본값 'media.mp4'
    """
    name = name.replace("\\", "/").split("/")[-1]  # 경로 제거
    name = re.sub(r'[^\w.\-()\[\] ]+', "_", name, flags=re.UNICODE)  # 안전 문자만 허용
    return name or "media.mp4"


def _ensure_not_deleted(meta: dict):
    """
    논리 삭제 플래그가 켜진 작업에 대한 접근을 차단.
    - 물리 삭제가 아닌 '숨김/접근불가' 처리
    """
    if meta.get("deleted"):
        raise HTTPException(410, "gone (logically deleted)")


# =====================================================================
# 1) 작업 시작: 원본 다운로드 → Celery 태스크 큐 투입
#    (스트리밍 서버를 직접 두드리는 표준 엔드포인트)
# =====================================================================
@app.post("/api/v1/enc/start-job")
def start_job(
    videoId: str = Form(...),                 # 스트리밍 서버의 영상 식별자(필수)
    fileName: Optional[str] = Form(None),     # 표시용 원본 파일명(미지정 시 'videoId.mp4')
    wantKo: bool = Form(True),                # 한국어 SRT 생성 여부
    wantEn: bool = Form(True),                # 영어 번역 SRT 생성 여부
    apiReturnUrl: Optional[str] = Form(None), # 완료 콜백 받을 URL(옵션)
    apiId: Optional[str] = Form(None),        # 외부 시스템 매칭키(옵션, TG 호환)
):
    # 1) mediaId 발급: 이 백엔드 내부 식별자 (8자리)
    media_id = uuid.uuid4().hex[:8]

    # 2) 저장 파일명 결정 & 안전화
    save_name = _safe_filename(fileName or f"{videoId}.mp4")
    dst = CFG.INPUT_DIR / f"{media_id}_{save_name}"

    # 3) 스트리밍 서버의 실제 다운로드 URL 생성
    #    ⚠️ build_streaming_url은 config의 템플릿을 사용(프로젝트별로 구현)
    url = build_streaming_url(videoId)

    # 4) 상태 초기화(다운로드 준비)
    _write_meta(media_id, {
        "mediaId": media_id,
        "apiId": apiId,
        "taskId": None,                # 아직 Celery 태스크 없음
        "fileName": save_name,         # 표시용 파일명
        "encType": "video",
        "wantKo": wantKo,
        "wantEn": wantEn,
        "apiReturnUrl": apiReturnUrl,
        "streamingUrl": url,
        "status": "PROGRESS",
        "step": "download",
        "stepStatus": "다운로드 준비",
        "percent": 0,
        "createdAt": int(time.time())  # 최신판 구분 기준
    })

    # 5) 다운로드(진행률 콜백이 지원되면 1~99% 반영)
    def _progress_cb(done: int, total: int):
        pct = int(done * 100 / total) if total else None
        patch = {"status": "PROGRESS", "step": "download", "stepStatus": "다운로드 중"}
        if pct is not None:
            patch["percent"] = min(99, pct)  # 다운로드는 99%까지만(태스크 시작 여지)
        _merge_meta(media_id, patch)

    try:
        headers = build_streaming_headers()  # ⚠️ 필요 시 인증/쿠키 주입
        try:
            download_to_file(
                url, dst,
                timeout=CFG.FETCH_TIMEOUT,
                retry=CFG.FETCH_RETRY,
                headers=headers,           # utils 최신 버전일 때만 사용
                progress_cb=_progress_cb   # utils 최신 버전일 때만 사용
            )
        except TypeError:
            # utils가 구버전이면 헤더/진행률 없이 단순 다운로드 수행
            download_to_file(url, dst, timeout=CFG.FETCH_TIMEOUT, retry=CFG.FETCH_RETRY)
    except Exception as e:
        _merge_meta(media_id, {"status": "FAILURE", "stepStatus": f"다운로드 실패: {e}"})
        raise HTTPException(502, f"streaming fetch failed: {e}")

    # 6) Celery 비동기 태스크 투입(워커가 Whisper 추론 수행)
    task = transcribe_task.delay(
        media_id=media_id,
        src_path=str(dst),
        want_ko=wantKo,
        want_en=wantEn
    )

    # 7) 태스크 ID 반영 & 상태 갱신
    meta = _merge_meta(media_id, {
        "taskId": task.id,
        "status": "PENDING",
        "step": "queue",
        "stepStatus": "작업 대기 중",
    })

    # 클라이언트는 mediaId/taskId를 저장해 두고 /api/v1/status 로 폴링
    return {"mediaId": media_id, "taskId": task.id, "status": meta.get("status", "queued")}


# =====================================================================
# 2) 상태 조회: mediaId 또는 apiId로 확인
#    - Celery 메타가 있으면 병합하여 최신 상태 반환
#    - taskId가 없다면 파일 존재로 상태를 '추정'
# =====================================================================
@app.get("/api/v1/status")
def status(mediaId: Optional[str] = Query(None), apiId: Optional[str] = Query(None)):
    if not mediaId and not apiId:
        raise HTTPException(400, "mediaId or apiId required")

    meta = _load_meta_by_media_or_api(mediaId, apiId)
    _ensure_not_deleted(meta)

    task_id = meta.get("taskId")
    if task_id:
        # Celery 상태 조회(PENDING/STARTED/PROGRESS/SUCCESS/FAILURE 등)
        ar = AsyncResult(task_id, app=celery_app)

        # 워커가 올린 진행 정보(meta={step,status,percent}) 병합
        if isinstance(ar.info, dict):
            step = ar.info.get("step")
            step_status = ar.info.get("status")
            percent = ar.info.get("percent")
            if step is not None:        meta["step"] = step
            if step_status is not None: meta["stepStatus"] = step_status
            if percent is not None:     meta["percent"] = percent

        meta["status"] = ar.state
        _write_meta(meta["mediaId"], meta)  # 디스크에도 동기화(선택)
        return meta

    # (예외) taskId가 없으면 파일 존재로 상태 추정(복구/수동 처리 케이스)
    file_name = meta.get("fileName", meta["mediaId"])
    srt_base = Path(file_name).stem
    have_ko = (CFG.OUTPUT_DIR / f"{srt_base}_ko.srt").exists()
    have_en = (CFG.OUTPUT_DIR / f"{srt_base}_en.srt").exists()

    if have_ko and have_en:
        meta.update({"status": "SUCCESS", "step": "finalize", "stepStatus": "완료", "percent": 100})
    elif have_ko or have_en:
        meta.update({
            "status": "PROGRESS",
            "step": "ko_done" if have_ko else "en_done",
            "stepStatus": "자막 일부 완료",
            "percent": max(meta.get("percent", 0), 80)
        })
    else:
        meta.update({"status": "RECEIVED", "step": "start", "stepStatus": "대기/시작", "percent": meta.get("percent", 0)})

    _write_meta(meta["mediaId"], meta)
    return meta


# =====================================================================
# 3) 미리보기: <video> + <track>
#    - 단순 브라우저 테스트용 HTML 반환(템플릿 엔진 사용 X)
# =====================================================================
@app.get("/b/{mediaId}", response_class=HTMLResponse)
def player(mediaId: str):
    meta = _read_meta(mediaId)
    _ensure_not_deleted(meta)

    src = find_src_by_media_id(CFG.INPUT_DIR, mediaId)
    if not src:
        raise HTTPException(404, "not found")

    # 화면에 보여줄 이름(표시용). 실제 SRT 베이스는 sourceFileName 우선.
    fn = meta.get("fileName", src.name)
    base_name = meta.get("sourceFileName") or fn
    srt_base = Path(base_name).stem

    ko = CFG.OUTPUT_DIR / f"{srt_base}_ko.srt"
    en = CFG.OUTPUT_DIR / f"{srt_base}_en.srt"

    tracks = ""
    if ko.exists():
        tracks += f'<track kind="subtitles" srclang="ko" src="/api/v1/download?mediaId={mediaId}&type=subtitle&lang=ko" label="Korean">'
    if en.exists():
        tracks += f'<track kind="subtitles" srclang="en" src="/api/v1/download?mediaId={mediaId}&type=subtitle&lang=en" label="English">'

    # 심플 HTML(운영 서비스라면 정적 페이지/프론트엔드로 대체 권장)
    return f"""
    <html><body style="background:#111;color:#eee">
      <h3>Media: {fn}</h3>
      <video controls width="960" src="/api/v1/download?mediaId={mediaId}&type=original">{tracks}</video>
    </body></html>
    """


# =====================================================================
# 4) 파일 다운로드
#    - type=original: 원본 동영상(다운로드/스트리밍)
#    - type=subtitle|srt|encoding(alias): 생성된 SRT(ko|en)
# =====================================================================
@app.get("/api/v1/download")
def download(
    mediaId: str,
    type: str,
    lang: Optional[str] = None
):
    meta = _read_meta(mediaId)
    _ensure_not_deleted(meta)

    src = find_src_by_media_id(CFG.INPUT_DIR, mediaId)
    if not src:
        raise HTTPException(404, "not found")

    t = type.lower()
    if t == "original":
        # 원본 동영상 그대로 전송
        return FileResponse(src, filename=src.name, media_type="application/octet-stream")

    if t in {"encoding", "subtitle", "srt"}:
        # SRT 다운로드(lang=ko|en 필수)
        if lang not in {"ko", "en"}:
            raise HTTPException(400, "lang=ko|en required for subtitle")

        # ✅ SRT 파일명 베이스: sourceFileName > fileName > src.name
        base_name = meta.get("sourceFileName") or meta.get("fileName") or src.name
        srt_base = Path(base_name).stem
        target = CFG.OUTPUT_DIR / f"{srt_base}_{lang}.srt"
        if not target.exists():
            raise HTTPException(404, "SRT not ready")

        return FileResponse(target, filename=target.name, media_type="text/plain; charset=utf-8")

    # 잘못된 요청
    raise HTTPException(400, "type=original|subtitle|srt (encoding is alias)")


# =====================================================================
# 5) 삭제 API
#    - mode=logical : 논리 삭제(복구 가능, 접근 시 410 반환)
#    - mode=physical: 물리 삭제(원본/SRT/상태 파일 삭제)
# =====================================================================
@app.get("/api/v1/delete")
def delete(mediaId: str, mode: str = "logical"):
    meta = _read_meta(mediaId)

    if mode == "logical":
        meta["deleted"] = True
        _write_meta(mediaId, meta)
        return {"status": "OK", "msg": "logical deleted"}

    if mode == "physical":
        # 원본
        src = find_src_by_media_id(CFG.INPUT_DIR, mediaId)
        if src and src.exists():
            src.unlink(missing_ok=True)

        # SRT(ko/en)
        srt_base = Path(meta.get("fileName", "")).stem
        for lang in ("ko", "en"):
            (CFG.OUTPUT_DIR / f"{srt_base}_{lang}.srt").unlink(missing_ok=True)

        # 상태 메타
        _meta_path(mediaId).unlink(missing_ok=True)
        return {"status": "OK", "msg": "physical deleted"}

    raise HTTPException(400, "mode=logical|physical")


# =====================================================================
# 6) TG 호환 alias 엔드포인트
#    - 기존 TG 서버의 호출 패턴을 최대한 유지
# =====================================================================

@app.get("/api/apiStatus.do")
def api_status(mediaId: Optional[str] = Query(None), apiId: Optional[str] = Query(None)):
    """
    상태 조회(TG 호환). mediaId 또는 apiId로 조회.
    - 같은 apiId의 작업이 여러 개면 '최신' 작업을 반환.
    """
    meta = _load_meta_by_media_or_api(mediaId, apiId)
    _ensure_not_deleted(meta)
    return {
        "mediaId": meta.get("mediaId"),
        "apiId": meta.get("apiId"),
        "originalFileName": meta.get("fileName"),
        "status": meta.get("status"),
        "percent": meta.get("percent"),
        "step": meta.get("step"),
        "stepStatus": meta.get("stepStatus"),
    }


@app.get("/api/apiPercent.do")
def api_percent(mediaId: Optional[str] = Query(None), apiId: Optional[str] = Query(None)):
    """
    퍼센트 조회(TG 호환). mediaId 또는 apiId로 조회.
    - Celery 워커가 제공한 percent가 있으면 우선 사용.
    - 없으면 status 파일의 percent를 반환.
    """
    meta = _load_meta_by_media_or_api(mediaId, apiId)
    _ensure_not_deleted(meta)

    task_id = meta.get("taskId")
    if task_id:
        ar = AsyncResult(task_id, app=celery_app)
        if isinstance(ar.info, dict):
            pct = ar.info.get("percent")
            if isinstance(pct, (int, float)):
                return {"percent": int(pct)}

    return {"percent": int(meta.get("percent", 0))}


@app.get("/api/apiFileDownload.do")
def api_file_download(
    mediaId: Optional[str] = Query(None),
    apiId: Optional[str] = Query(None),
    type: str = Query(...),               # original | subtitle
    lang: Optional[str] = Query(None)     # ko | en (subtitle일 때)
):
    """
    파일 다운로드(TG 호환). 내부 download()를 재사용.
    - mediaId 혹은 apiId를 받아 최종적으로 mediaId 기준으로 라우팅
    """
    meta = _load_meta_by_media_or_api(mediaId, apiId)
    _ensure_not_deleted(meta)
    return download(meta["mediaId"], type=type, lang=lang)


@app.get("/a/{apiId}", response_class=HTMLResponse)
def player_by_api_id(apiId: str):
    """
    미리보기(TG 호환). apiId로 최신 작업을 찾아 내부 /b/{mediaId} 뷰를 재사용.
    """
    meta = _load_meta_by_media_or_api(None, apiId)
    _ensure_not_deleted(meta)
    return player(meta["mediaId"])


# =====================================================================
# 7) TG 업로드/시작 호환 엔드포인트
#    - 스트리밍 서버 없이도 동작(로컬 파일/HTTP URL 지원)
#    - 기존 TG의 /api/apiVodEncUpload.do 호출 형식을 그대로 수용
# =====================================================================
@app.get("/api/apiVodEncUpload.do")
def api_vod_enc_upload(
    apiFilePath: str = Query(..., description="원본 위치: http(s):// | file:/// | OS 절대경로"),
    apiFileName: Optional[str] = Query(None, description="표시용 파일명(확장자 포함)"),
    apiId: Optional[str] = Query(None, description="외부 매칭 키"),
    encType: Optional[str] = Query("video", description="미디어 타입(표시용)"),
    apiReturnUrl: Optional[str] = Query(None, description="완료 콜백 URL"),
    wantKo: bool = Query(True, description="한국어 SRT 생성 여부"),
    wantEn: bool = Query(True, description="영어 SRT 생성 여부(번역)"),
):
    """
    TG 스타일 '업로드/인코딩 시작' 호환 엔드포인트.
    - apiFilePath:
        * http(s)://... → 직접 다운로드
        * file:///...   → 로컬 파일 복사(Windows 경로 보정 포함)
        * /absolute/... 또는 C:\... → OS 절대경로 허용
    """
    media_id = uuid.uuid4().hex[:8]

    # 표시/저장용 파일명(안전화)
    safe_name = _safe_filename(apiFileName or Path(urlparse(apiFilePath).path).name or "media.mp4")
    dst = CFG.INPUT_DIR / f"{media_id}_{safe_name}"

    # 실제 원본 파일명 추출(콜백/다운로드 시 SRT 베이스로 사용)
    parsed = urlparse(apiFilePath)
    if parsed.scheme in ("http", "https"):
        source_name = _safe_filename(Path(parsed.path).name or (apiFileName or "media.mp4"))
    elif (
        parsed.scheme == "file"
        or apiFilePath.startswith("/")
        or re.match(r"^[A-Za-z]:[\\/]", apiFilePath)
    ):
        if parsed.scheme == "file":
            raw_path = unquote(parsed.path or "")
            if re.match(r"^/[A-Za-z]:/", raw_path):  # "/C:/..." → "C:/..."
                raw_path = raw_path[1:]
            source_name = _safe_filename(Path(raw_path).name or (apiFileName or "media.mp4"))
        else:
            source_name = _safe_filename(Path(apiFilePath).name or (apiFileName or "media.mp4"))
    else:
        raise HTTPException(400, "apiFilePath must be http(s):// or file:/// or absolute path")

    # 원본 확보(다운로드/복사)
    try:
        if parsed.scheme in ("http", "https"):
            try:
                download_to_file(
                    apiFilePath, dst,
                    timeout=CFG.FETCH_TIMEOUT, retry=CFG.FETCH_RETRY,
                    headers=build_streaming_headers(), progress_cb=None
                )
            except TypeError:
                download_to_file(apiFilePath, dst, timeout=CFG.FETCH_TIMEOUT, retry=CFG.FETCH_RETRY)

        elif (
            parsed.scheme == "file"
            or apiFilePath.startswith("/")
            or re.match(r"^[A-Za-z]:[\\/]", apiFilePath)
        ):
            # 로컬 파일 복사(Windows/macOS/Linux)
            if parsed.scheme == "file":
                raw_path = unquote(parsed.path or "")
                if re.match(r"^/[A-Za-z]:/", raw_path):
                    raw_path = raw_path[1:]
                src_path = Path(raw_path)
            else:
                src_path = Path(apiFilePath)

            if not src_path.exists():
                raise HTTPException(404, f"local file not found: {src_path}")

            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(src_path, dst)
        else:
            raise HTTPException(400, "apiFilePath must be http(s):// or file:/// or absolute path")
    except Exception as e:
        raise HTTPException(502, f"source fetch failed: {e}")

    # 상태 초기화 저장(PENDING/queue)
    _write_meta(media_id, {
        "mediaId": media_id,
        "apiId": apiId,
        "taskId": None,
        "fileName": source_name,          # 표시용
        "sourceFileName": source_name,    # ✅ 실제 원본명(js111.mp4) - SRT 베이스
        "encType": encType or "video",
        "wantKo": wantKo,
        "wantEn": wantEn,
        "apiReturnUrl": apiReturnUrl,
        "streamingUrl": apiFilePath,
        "status": "PENDING",
        "step": "queue",
        "stepStatus": "작업 대기 중",
        "percent": 0,
        "createdAt": int(time.time())
    })

    # Celery 태스크 큐 투입(워커에서 Whisper 실행)
    task = transcribe_task.delay(
        media_id=media_id,
        src_path=str(dst),
        want_ko=wantKo,
        want_en=wantEn,
        srt_name_base=Path(source_name).stem,  # ✅ 예: js111 → js111_ko.srt/js111_en.srt
    )
    _merge_meta(media_id, {"taskId": task.id})

    # TG 호환 응답(JSON)
    return {
        "ok": True,
        "mediaId": media_id,
        "apiId": apiId,
        "taskId": task.id,
        "fileName": safe_name,
        "status": "queued"
    }
