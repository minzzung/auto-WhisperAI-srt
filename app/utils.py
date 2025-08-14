"""
utils.py
- 네트워크/파일/시간 포맷 등 공통 유틸 모음
- main.py/tasks.py에서 공통으로 사용
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Callable, Optional, Dict
from urllib.request import urlopen, Request
from urllib.error import URLError, HTTPError

from . import config as CFG

# ============================================================
# 1) SRT 타임스탬프 포맷터
#    - 00:00:00,000 형태
#    - 59.999 → 60.000로 넘어갈 때 반올림 보정 포함
# ============================================================
def srt_time(seconds: float) -> str:
    import math
    if seconds < 0:
        seconds = 0.0
    h = int(seconds // 3600)
    m = int((seconds % 3600) // 60)
    s = int(seconds % 60)
    ms = int(round((seconds - math.floor(seconds)) * 1000))

    # 59.999 → 60.000 경계 보정
    if ms == 1000:
        s += 1
        ms = 0
        if s == 60:
            m += 1
            s = 0
            if m == 60:
                h += 1
                m = 0
    return f"{h:02}:{m:02}:{s:02},{ms:03}"


# ============================================================
# 2) 스트리밍 URL 구성
#    - config의 BASE_URL + PATH 템플릿을 합성
#    - PATH는 {videoId} 플레이스홀더를 가짐
# ============================================================
def build_streaming_url(video_id: str) -> str:
    base = CFG.STREAMING_BASE_URL.rstrip("/")
    path = CFG.STREAMING_DOWNLOAD_PATH.format(videoId=video_id)
    return f"{base}{path}"


# ============================================================
# 3) (옵션) 스트리밍/사내망 인증 헤더 구성
#    - ENV로 쿠키/토큰을 주입할 수 있게 함
#      * STREAMING_COOKIE="key1=val; key2=val"
#      * STREAMING_AUTH="Header1: v1; Header2: v2"
# ============================================================
def build_streaming_headers() -> Dict[str, str]:
    headers: Dict[str, str] = {}
    if os.getenv("STREAMING_COOKIE"):
        headers["Cookie"] = os.getenv("STREAMING_COOKIE")  # 쿠키 전체 문자열
    auth = os.getenv("STREAMING_AUTH")
    if auth:
        for item in auth.split(";"):
            if ":" in item:
                k, v = item.split(":", 1)
                k, v = k.strip(), v.strip()
                if k and v:
                    headers[k] = v
    return headers


# ============================================================
# 4) 안전 다운로드(청크) + 진행률 콜백 + 재시도(지수 백오프)
#    - 대용량 파일도 메모리에 올리지 않고 바로 디스크에 씀
#    - progress_cb(done, total)를 통해 진행률(%) 갱신 가능
# ============================================================
def download_to_file(
    url: str,
    dst: Path,
    timeout: int,
    retry: int,
    backoff: float = 0.5,
    headers: Optional[Dict[str, str]] = None,
    progress_cb: Optional[Callable[[int, int], None]] = None,
) -> None:
    """
    Args:
        url: 다운로드 URL
        dst: 저장 경로
        timeout: 요청 타임아웃(초)
        retry: 실패 시 재시도 횟수
        backoff: 지수 백오프 초기 지연(초)
        headers: 추가 헤더(쿠키/토큰)
        progress_cb: 진행 콜백(누적 바이트, 전체 바이트)
    Raises:
        URLError/HTTPError: 재시도 후에도 실패 시 마지막 예외를 그대로 올림
    """
    dst.parent.mkdir(parents=True, exist_ok=True)
    last_err: Optional[Exception] = None

    for i in range(retry + 1):
        try:
            req = Request(url, method="GET")
            if headers:
                for k, v in headers.items():
                    req.add_header(k, v)

            with urlopen(req, timeout=timeout) as resp, open(dst, "wb") as f:
                total = int(resp.headers.get("Content-Length") or 0)
                done = 0
                # 1MB 단위로 읽기
                while True:
                    chunk = resp.read(1024 * 1024)
                    if not chunk:
                        break
                    f.write(chunk)
                    done += len(chunk)
                    if total and progress_cb:
                        progress_cb(done, total)
            return  # 성공 시 종료

        except (URLError, HTTPError) as e:
            last_err = e
            # 재시도 가능하면 백오프 후 재시도
            if i < retry:
                time.sleep(backoff * (2 ** i))

    # 모든 재시도 실패
    if last_err:
        raise last_err


# ============================================================
# 5) mediaId로 원본 파일 찾기
#    - input/ 폴더에서 "mediaId_..." 프리픽스 파일을 검색
# ============================================================
def find_src_by_media_id(input_dir: Path, media_id: str) -> Optional[Path]:
    for p in input_dir.iterdir():
        if p.is_file() and p.name.startswith(f"{media_id}_"):
            return p
    return None


# ============================================================
# 6) 콜백 POST(JSON) - 재시도(지수 백오프)
#    - 실패해도 호출부에서 치명적으로 보지 않는 정책(로그만)
# ============================================================
def http_post_json(url: str, payload: dict, timeout: int, retry: int, backoff: float = 0.5) -> None:
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = Request(url, data=data, method="POST")
    req.add_header("Content-Type", "application/json; charset=utf-8")

    last_err: Optional[Exception] = None
    for i in range(retry + 1):
        try:
            with urlopen(req, timeout=timeout) as resp:
                _ = resp.read()
            return
        except (URLError, HTTPError) as e:
            last_err = e
            if i < retry:
                time.sleep(backoff * (2 ** i))
    # 마지막 실패는 조용히 무시(정책에 따라 로깅은 상위에서)
    return
