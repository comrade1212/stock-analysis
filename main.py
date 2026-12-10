from contextlib import asynccontextmanager
from pathlib import Path
from fastapi import FastAPI, HTTPException, Query, Header
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware
from pykrx import stock
import pandas as pd
import numpy as np
from datetime import datetime, timedelta, timezone
from io import StringIO
import asyncio
import concurrent.futures
import threading
import queue
import urllib.request
import urllib.parse
import json
import re
import os
import math
import sys
import time

UPDATE_SECRET = os.environ.get("UPDATE_SECRET", "")
# DATA_DIR: 배포 환경에서는 영구 볼륨 경로를 DATA_DIR 환경변수로 주입한다.
# (Railway Volume 마운트 경로 예: /app/data). 미설정 시 로컬 data/ 폴더.
DATA_DIR = Path(os.environ.get("DATA_DIR") or Path(__file__).parent / "data")
import requests as _requests  # Naver 스크래핑용
DATA_DIR.mkdir(parents=True, exist_ok=True)

# 정적 파일은 실행 위치(cwd)와 무관하게 찾는다.
# PyInstaller 로 묶인 실행파일에서는 리소스가 sys._MEIPASS 아래에 풀린다.
BASE_DIR = Path(getattr(sys, "_MEIPASS", Path(__file__).resolve().parent))
STATIC_DIR = BASE_DIR / "static"

# LOCAL_MODE=1: 개인 PC 실행 모드 (local_app.py 가 설정).
#  - 127.0.0.1 에만 바인딩되므로 관리용 엔드포인트를 시크릿 없이 허용
#  - 서버의 GitHub Actions cron 대신 앱이 직접 장 마감 후 수급 업데이트 수행
LOCAL_MODE = os.environ.get("LOCAL_MODE") == "1"
AUTO_UPDATE = os.environ.get("AUTO_UPDATE", "1") != "0"
AUTO_UPDATE_TIME = os.environ.get("AUTO_UPDATE_TIME", "18:40")  # KST, 평일
LOCAL_STATE_FILE = DATA_DIR / "local_state.json"
TICKER_CACHE_FILE = DATA_DIR / "ticker_cache.json"

ticker_cache: dict = {}
cache_ready = False
KRX_SEARCH_URL = "http://data.krx.co.kr/comm/bldAttendant/getJsonData.cmd"

# 기관계 구성 세부 투자주체 (합산용)
INSTITUTION_COLS = ["금융투자", "보험", "투신", "사모", "은행", "기타금융", "연기금등"]
# detail=True 컬럼 순서
INV_ORDER = ["개인", "외국인", "기관계"] + INSTITUTION_COLS + ["기타법인", "기타외국인"]

# 서버(Railway 등)는 UTC로 돌므로 날짜 계산은 반드시 KST 기준으로 한다.
KST = timezone(timedelta(hours=9))

def now_kst() -> datetime:
    return datetime.now(KST)

def today_kst_str() -> str:
    return now_kst().strftime("%Y%m%d")


# 장중에 받은 '오늘' 일봉·수급은 진행 중인 잠정치다. 이 시각(KST) 이후에만 오늘 행을
# 확정값으로 보고 parquet 에 저장한다 (정규장 15:30 마감, 시간외 단일가 18:00 종료).
# 그 전의 오늘 행은 화면에만 보여 주고 저장하지 않는다.
CONFIRM_TIME = os.environ.get("CONFIRM_TIME", "18:00")


def _parse_hm(value: str, default: tuple[int, int]) -> tuple[int, int]:
    try:
        hh, mm = value.split(":")
        return int(hh), int(mm)
    except Exception:
        return default


def confirmed_until(now: datetime | None = None) -> pd.Timestamp:
    """이 날짜(포함)까지의 일봉·수급을 확정값으로 본다 (KST).
    오늘은 CONFIRM_TIME 이후에만 확정이고, 그 전에는 어제까지만 확정이다."""
    now = now or now_kst()
    today = pd.Timestamp(now.date())
    if (now.hour, now.minute) >= _parse_hm(CONFIRM_TIME, (18, 0)):
        return today
    return today - timedelta(days=1)


# ─────────────────────────────────────────────
# KRX(pykrx) 호출 보호
# KRX는 해외 데이터센터 IP를 차단하는 경우가 많아, pykrx 호출이 응답 없이
# 매달리면 이벤트 루프/스레드가 잠기고 Railway CPU 과금만 쌓인다.
# 타임아웃을 강제하고, 연속 실패 시 1시간 동안 KRX 호출을 건너뛴다.
# ─────────────────────────────────────────────
krx_pool = concurrent.futures.ThreadPoolExecutor(max_workers=2)
_krx_state = {"fails": 0, "disabled_until": 0.0}
_KRX_FAIL_LIMIT = 3
_KRX_COOLDOWN_SEC = 3600
# pykrx 1.2+ 는 KRX 데이터 조회에 로그인(KRX_ID/KRX_PW 환경변수)이 필요하다.
# 로컬 모드에서 계정이 없으면 KRX 호출 자체를 생략해 매 조회마다 타임아웃을 기다리지 않는다.
KRX_ENABLED = (not LOCAL_MODE) or bool(os.environ.get("KRX_ID") and os.environ.get("KRX_PW"))

def krx_call(fn, timeout_sec: float = 8.0):
    """pykrx 호출을 타임아웃과 함께 실행. 실패/타임아웃 시 None 반환."""
    if not KRX_ENABLED:
        return None
    if time.time() < _krx_state["disabled_until"]:
        return None
    fut = krx_pool.submit(fn)
    try:
        result = fut.result(timeout=timeout_sec)
        _krx_state["fails"] = 0
        return result
    except Exception:
        fut.cancel()
        _krx_state["fails"] += 1
        if _krx_state["fails"] >= _KRX_FAIL_LIMIT:
            _krx_state["disabled_until"] = time.time() + _KRX_COOLDOWN_SEC
            print(f"[KRX] 연속 {_krx_state['fails']}회 실패 → {_KRX_COOLDOWN_SEC // 60}분간 KRX 호출 생략 (Naver 폴백 사용)")
        return None


# ─────────────────────────────────────────────
# 종목 캐시
# ─────────────────────────────────────────────
def build_cache():
    global ticker_cache, cache_ready
    result = {}
    try:
        params = urllib.parse.urlencode({
            "bld": "dbms/comm/finder/finder_stkisu",
            "locale": "ko_KR",
            "pagePath": "/contents/COM/FinderStkIsu.jsp",
            "isuSrtCd": "",
            "mktId": "ALL",
            "sortRule": "D",
            "pageSize": "5000",
            "currentPageSize": "5000",
            "page": "1",
        })
        req = urllib.request.Request(
            KRX_SEARCH_URL, data=params.encode(),
            headers={"Content-Type": "application/x-www-form-urlencoded",
                     "User-Agent": "Mozilla/5.0",
                     "Referer": "http://data.krx.co.kr/"})
        with urllib.request.urlopen(req, timeout=15) as r:
            data = json.loads(r.read().decode("utf-8"))
        for item in data.get("block1", []):
            market = "KOSPI" if item.get("marketEngName") == "KOSPI" else "KOSDAQ"
            result[item["short_code"]] = {"name": item["codeName"], "market": market}
    except Exception as e:
        print(f"[Cache] KRX 종목검색 오류: {e}")

    # KRX 가 로그인을 요구하는 경우: pykrx 로그인 세션으로 같은 목록을 조회
    if not result and KRX_ENABLED and os.environ.get("KRX_ID"):
        df = krx_call(_fetch_ticker_list_pykrx, timeout_sec=20)
        if df is not None and not df.empty:
            for _, item in df.iterrows():
                market = "KOSPI" if item.get("marketEngName") == "KOSPI" else "KOSDAQ"
                result[str(item["short_code"])] = {"name": item["codeName"], "market": market}

    if result:
        # 다음 실행 때 KRX 가 응답하지 않아도 검색이 되도록 디스크에 보관
        try:
            TICKER_CACHE_FILE.write_text(json.dumps(result, ensure_ascii=False), encoding="utf-8")
        except Exception as e:
            print(f"[Cache] 종목 목록 저장 실패: {e}")
    elif TICKER_CACHE_FILE.exists():
        try:
            result = json.loads(TICKER_CACHE_FILE.read_text(encoding="utf-8"))
            print("[Cache] KRX 응답 없음 → 저장된 종목 목록 사용")
        except Exception as e:
            print(f"[Cache] 저장된 종목 목록 읽기 실패: {e}")

    ticker_cache = result
    cache_ready = True
    print(f"[Cache] 종목 {len(ticker_cache)}개 로드 완료")


def _fetch_ticker_list_pykrx() -> pd.DataFrame:
    from pykrx.website.krx.market.core import 상장종목검색
    return 상장종목검색().fetch(mktsel="ALL")


@asynccontextmanager
async def lifespan(app: FastAPI):
    threading.Thread(target=build_cache, daemon=True).start()
    if LOCAL_MODE:
        threading.Thread(target=_auto_update_loop, daemon=True).start()
    yield


app = FastAPI(title="한국 주식 수급분석", lifespan=lifespan)
if not LOCAL_MODE:
    # 로컬 모드는 UI 와 API 가 같은 출처라 CORS 가 필요 없다.
    # 열어 두면 사용자가 방문한 임의의 웹페이지가 127.0.0.1 API 를 호출할 수 있다.
    app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
# CPU 스파이크(=Railway 과금)를 줄이기 위해 워커 수를 보수적으로 유지
pool = concurrent.futures.ThreadPoolExecutor(max_workers=4)


# ─────────────────────────────────────────────
# 로컬 파일 캐시
# ─────────────────────────────────────────────
def price_path(ticker: str) -> Path:
    return DATA_DIR / f"{ticker}_price.parquet"

def inv_path(ticker: str) -> Path:
    return DATA_DIR / f"{ticker}_inv.parquet"

def load_price(ticker: str) -> pd.DataFrame:
    p = price_path(ticker)
    return pd.read_parquet(p) if p.exists() else pd.DataFrame()

def load_inv(ticker: str) -> pd.DataFrame:
    p = inv_path(ticker)
    return _repair_split_institution(pd.read_parquet(p)) if p.exists() else pd.DataFrame()


def _repair_split_institution(df: pd.DataFrame) -> pd.DataFrame:
    """이전 버전 업데이트 버그 복구: 기존 행은 '기관계', Naver 로 추가된 행은 '기관' 에
    값이 들어가 기관 수급이 두 컬럼으로 쪼개진 파일을 하나('기관계')로 합친다.
    (한 행에서 두 컬럼이 동시에 값을 갖는 경우는 없으므로 합산이 곧 복원)"""
    if "기관" in df.columns and "기관계" in df.columns:
        df = df.copy()
        df["기관계"] = df["기관계"].fillna(0) + df["기관"].fillna(0)
        df = df.drop(columns=["기관"])
    return df

def _atomic_parquet(df: pd.DataFrame, path: Path):
    """임시 파일에 쓴 뒤 교체한다. 쓰는 도중 프로그램이 종료돼도 기존 파일이 깨지지 않는다."""
    tmp = path.with_name(path.name + ".tmp")
    df.to_parquet(tmp)
    os.replace(tmp, path)

def confirmed_rows(df: pd.DataFrame) -> pd.DataFrame:
    """확정된 날짜의 행만 남긴다 (장중 미확정 '오늘' 행 제외)."""
    if df.empty:
        return df
    return df[pd.to_datetime(df.index).normalize() <= confirmed_until()]

def _save_confirmed(df: pd.DataFrame, path: Path, prev: pd.DataFrame | None) -> int:
    """확정된 행만 저장하고, 저장된(파일에 남는) 행 수를 돌려준다.
    미확정 행을 저장하면 이후 증분 업데이트가 그 날짜를 '이미 있음'으로 보고 건너뛰어
    잠정치(종가·거래량·수급)가 영구히 남는다. prev(현재 파일 내용)와 같으면 다시 쓰지 않는다."""
    df = confirmed_rows(df)
    if not df.empty and (prev is None or not df.equals(prev)):
        _atomic_parquet(df, path)
    return len(df)

def save_price(ticker: str, df: pd.DataFrame, prev: pd.DataFrame | None = None) -> int:
    return _save_confirmed(df, price_path(ticker), prev)

def save_inv(ticker: str, df: pd.DataFrame, prev: pd.DataFrame | None = None) -> int:
    return _save_confirmed(df, inv_path(ticker), prev)


def merge_rows(old: pd.DataFrame, new: pd.DataFrame) -> pd.DataFrame:
    """저장된 데이터(old)에 새로 받은 데이터(new)를 병합한다.
    - 같은 날짜는 new 값으로 교체 → 다시 받은 마지막 저장일의 잠정치가 확정치로 바뀐다
    - new 에 없는 컬럼은 old 값을 유지 (예: Naver 2컬럼으로 다시 받은 행의 KRX 세부 주체 수급)
    - 한쪽에만 있는 컬럼의 빈 칸은 0"""
    if old.empty:
        return new.sort_index()
    if new.empty:
        return old
    old = old[~old.index.duplicated(keep="last")]
    new = new[~new.index.duplicated(keep="last")]
    cols = list(old.columns) + [c for c in new.columns if c not in old.columns]
    merged = new.combine_first(old).reindex(columns=cols).fillna(0)
    # 날짜 합집합으로 생긴 빈 칸 때문에 float 로 바뀐 정수 컬럼을 원래 형으로 되돌린다
    for c in cols:
        src = old[c] if c in old.columns else new[c]
        if pd.api.types.is_integer_dtype(src.dtype) and not pd.api.types.is_integer_dtype(merged[c].dtype):
            merged[c] = merged[c].round().astype(src.dtype)
    merged.index.name = old.index.name
    return merged.sort_index()


def refresh_start(df: pd.DataFrame) -> str | None:
    """조회 시 증분 업데이트 시작일(YYYYMMDD). 마지막 저장일을 '포함'해 다시 받아 덮어쓴다.
    → 이전에 장중 잠정치로 저장된 마지막 행이 있어도 다음 조회에서 확정치로 교체된다.
    오늘의 확정 행까지 이미 저장돼 있으면 None (다시 받을 것 없음)."""
    if df.empty:
        return None
    ld = pd.Timestamp(pd.to_datetime(df.index).max()).normalize()
    today = pd.Timestamp(now_kst().date())
    if ld == today and confirmed_until() == today:
        return None
    return ld.strftime("%Y%m%d")


# ─────────────────────────────────────────────
# OHLCV 수집
# ─────────────────────────────────────────────
def fetch_ohlcv_full_naver(ticker: str) -> pd.DataFrame:
    """Naver siseJson: 상장일~현재 전체 이력 (한 번에 수신, 가장 빠름)"""
    today = today_kst_str()
    url = (
        f"https://fchart.stock.naver.com/siseJson.nhn"
        f"?symbol={ticker}&requestType=1"
        f"&startTime=19900101&endTime={today}&timeframe=day"
    )
    req = urllib.request.Request(
        url, headers={"User-Agent": "Mozilla/5.0", "Referer": "https://finance.naver.com/"})
    with urllib.request.urlopen(req, timeout=20) as r:
        raw = r.read().decode("utf-8")
    rows = re.findall(r'\["(\d{8})",\s*(\d+),\s*(\d+),\s*(\d+),\s*(\d+),\s*(\d+)', raw)
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows, columns=["date", "시가", "고가", "저가", "종가", "거래량"])
    df["date"] = pd.to_datetime(df["date"])
    for col in ["시가", "고가", "저가", "종가", "거래량"]:
        df[col] = pd.to_numeric(df[col])
    return df.set_index("date").sort_index()


def fetch_ohlcv_pykrx(ticker: str, from_date: str, to_date: str) -> pd.DataFrame:
    """pykrx: 지정 기간 OHLCV (증분 업데이트용)"""
    df = stock.get_market_ohlcv_by_date(from_date, to_date, ticker)
    if df is None or df.empty:
        return pd.DataFrame()
    df.index = pd.to_datetime(df.index)
    rename = {}
    for col in df.columns:
        if "시가" in col: rename[col] = "시가"
        elif "고가" in col: rename[col] = "고가"
        elif "저가" in col: rename[col] = "저가"
        elif "종가" in col: rename[col] = "종가"
        elif "거래량" in col: rename[col] = "거래량"
    if rename:
        df = df.rename(columns=rename)
    keep = [c for c in ["시가", "고가", "저가", "종가", "거래량"] if c in df.columns]
    return df[keep].sort_index()


# ─────────────────────────────────────────────
# 수급 데이터 수집 (Naver Finance 스크래핑)
# ─────────────────────────────────────────────
_NAV_HDR = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Referer": "https://finance.naver.com/",
}

def _parse_frgn_page(html: str) -> pd.DataFrame:
    """frgn.nhn HTML → DataFrame (날짜, 기관, 외국인)"""
    try:
        # pandas 2.1+ 는 문자열 직접 전달을 지원하지 않으므로 StringIO로 감싼다
        tables = pd.read_html(StringIO(html), flavor="lxml")
    except Exception:
        return pd.DataFrame()
    if len(tables) < 4:
        return pd.DataFrame()
    t = tables[3]
    # 멀티 헤더: level(0)=기관/외국인, level(1)=순매매량
    if t.columns.nlevels > 1:
        # 컬럼명: (기관,순매매량) → 기관, (외국인,순매매량) → 외국인
        new_cols = []
        for lv0, lv1 in zip(t.columns.get_level_values(0), t.columns.get_level_values(1)):
            if lv0 in ("기관", "외국인") and lv1 == "순매매량":
                new_cols.append(lv0)
            else:
                new_cols.append(lv1)
        t.columns = new_cols
    else:
        # 단일 헤더일 때 (날짜, 종가, ..., 순매매량, 순매매량, ...)
        t.columns = t.columns.get_level_values(-1)

    if "날짜" not in t.columns:
        return pd.DataFrame()
    t = t.dropna(subset=["날짜"])
    t = t[t["날짜"].astype(str).str.match(r"\d{4}\.\d{2}\.\d{2}", na=False)]
    if t.empty:
        return pd.DataFrame()

    t["date"] = pd.to_datetime(t["날짜"].str.replace(".", "-"))
    t = t.set_index("date")
    out = pd.DataFrame(index=t.index)
    if "기관" in t.columns:
        out["기관"] = pd.to_numeric(t["기관"], errors="coerce").fillna(0).astype("int64")
    if "외국인" in t.columns:
        out["외국인"] = pd.to_numeric(t["외국인"], errors="coerce").fillna(0).astype("int64")
    return out


def _frgn_total_pages(ticker: str) -> int:
    """frgn.nhn 마지막 페이지 번호 조회"""
    try:
        r = _requests.get(
            f"https://finance.naver.com/item/frgn.nhn?code={ticker}&page=1",
            headers=_NAV_HDR, timeout=10)
        # "맨뒤" 링크에서 직접 추출
        m = re.search(r"href=['\"][^'\"]*page=(\d+)[^'\"]*['\"][^>]*>맨뒤", r.text)
        if m:
            return int(m.group(1))
        # fallback: 모든 page= 숫자 중 최대값
        nums = re.findall(r"page=(\d+)", r.text)
        return max(int(n) for n in nums) if nums else 1
    except Exception:
        pass
    return 1


def fetch_investor_naver_pages(ticker: str, pages: list[int]) -> pd.DataFrame:
    """지정 페이지 목록 병렬 수집 → 합쳐서 반환"""
    session = _requests.Session()
    session.headers.update(_NAV_HDR)

    def get_page(p):
        try:
            r = session.get(
                f"https://finance.naver.com/item/frgn.nhn?code={ticker}&page={p}",
                timeout=12)
            return _parse_frgn_page(r.text)
        except Exception:
            return pd.DataFrame()

    results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
        for df in ex.map(get_page, pages):
            if not df.empty:
                results.append(df)

    if not results:
        return pd.DataFrame()
    df_all = pd.concat(results).sort_index()
    return df_all[~df_all.index.duplicated(keep="last")]


def fetch_investor_range(ticker: str, from_date: str, to_date: str) -> tuple[pd.DataFrame, list]:
    """수급 데이터 수집. KRX 상세(타임아웃 보호) 우선, Naver 폴백."""
    # 1순위: KRX 상세 시도 (타임아웃 보호 - KRX가 응답 안 하면 즉시 폴백)
    df = krx_call(lambda: stock.get_market_trading_value_by_date(
        from_date, to_date, ticker, detail=True), timeout_sec=8)
    if df is not None and not df.empty:
        inst_present = [c for c in INSTITUTION_COLS if c in df.columns]
        if inst_present and "기관계" not in df.columns:
            df["기관계"] = df[inst_present].sum(axis=1)
        cols = [c for c in INV_ORDER if c in df.columns]
        extra = [c for c in df.columns if c not in cols and c != "전체"]
        cols += extra
        return df[cols], cols
    df = krx_call(lambda: stock.get_market_trading_value_by_date(
        from_date, to_date, ticker), timeout_sec=8)
    if df is not None and not df.empty:
        cols = [c for c in df.columns if c != "전체"]
        return df[cols], cols

    # 2순위: Naver 스크래핑 (기관 + 외국인, 항상 동작)
    try:
        # 날짜 필터 대신 page=1 (최근 20일) - 증분 업데이트용
        df = fetch_investor_naver_pages(ticker, [1, 2])
        if not df.empty:
            # 날짜 범위 필터
            fd = pd.to_datetime(from_date)
            td = pd.to_datetime(to_date)
            df = df[(df.index >= fd) & (df.index <= td)]
            cols = [c for c in df.columns if c in ("기관", "외국인")]
            return df[cols], cols
    except Exception:
        pass

    return pd.DataFrame(), []


# ─────────────────────────────────────────────
# 전체 다운로드 (SSE 스트리밍)
# ─────────────────────────────────────────────
def _sse(msg: str, pct: int = -1, done: bool = False) -> str:
    payload = {"msg": msg, "done": done}
    if pct >= 0:
        payload["pct"] = pct
    return f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"


def _unconfirmed_note(df: pd.DataFrame, saved: int) -> str:
    return " · 장중 미확정 행은 저장하지 않음" if len(df) > saved else ""


def do_full_download(ticker: str):
    """제너레이터: SSE 메시지를 yield 하며 전체 이력 다운로드"""
    today = today_kst_str()

    # ── 1. OHLCV (Naver siseJson, 한 번에)
    yield _sse("📥 OHLCV 전체 이력 다운로드 중...", 5)
    try:
        df_price = fetch_ohlcv_full_naver(ticker)
        if df_price.empty:
            yield _sse("⚠️ OHLCV 데이터를 가져오지 못했습니다.", done=True)
            return
        saved = save_price(ticker, df_price)
        yield _sse(f"✅ OHLCV {saved:,}행 저장 완료 (시작: {df_price.index[0].date()})"
                   f"{_unconfirmed_note(df_price, saved)}", 30)
    except Exception as e:
        yield _sse(f"❌ OHLCV 오류: {e}", done=True)
        return

    # ── 2. 수급 (Naver frgn 전체 페이지 스크래핑)
    yield _sse("📥 수급 데이터 다운로드 중 (Naver, 기관·외국인)...", 35)
    try:
        total_pages = _frgn_total_pages(ticker)
        yield _sse(f"  총 {total_pages}페이지 병렬 수집 시작...", 38)

        all_inv = []
        BATCH = 20  # 한 번에 20페이지씩
        page_batches = [list(range(i, min(i + BATCH, total_pages + 1)))
                        for i in range(1, total_pages + 1, BATCH)]

        for bi, batch in enumerate(page_batches):
            pct = 38 + int((bi / len(page_batches)) * 55)
            yield _sse(f"  페이지 {batch[0]}~{batch[-1]} / {total_pages} 수집 중...", pct)
            df_batch = fetch_investor_naver_pages(ticker, batch)
            if not df_batch.empty:
                all_inv.append(df_batch)

        if all_inv:
            df_inv = pd.concat(all_inv).sort_index()
            df_inv = df_inv[~df_inv.index.duplicated(keep="last")]
            saved = save_inv(ticker, df_inv)
            inv_cols = list(df_inv.columns)
            yield _sse(f"✅ 수급 {saved:,}행 저장 완료 ({', '.join(inv_cols)})"
                       f"{_unconfirmed_note(df_inv, saved)}", 95)
        else:
            yield _sse("⚠️ 수급 데이터를 가져오지 못했습니다.", 95)
    except Exception as e:
        yield _sse(f"⚠️ 수급 오류: {e}", 95)

    yield _sse("🎉 전체 다운로드 완료!", 100, done=True)


# ─────────────────────────────────────────────
# 서버 수급 업데이트 (pykrx 13컬럼, 컬럼 업그레이드)
# ─────────────────────────────────────────────
def merge_inv(df_inv: pd.DataFrame, new_df: pd.DataFrame) -> pd.DataFrame:
    """기존 수급에 새 수급을 병합한다 (merge_rows: 같은 날짜는 새 값, 새 소스에 없는 컬럼은 기존 값 유지).
    - 새 데이터가 KRX(기관계 포함)면 기존 Naver '기관' → '기관계' 로 업그레이드
    - 새 데이터가 Naver('기관')인데 기존이 '기관계' 체계면 새 데이터 쪽을 '기관계' 로 맞춤
      (이 처리가 없으면 기관 수급이 '기관계'/'기관' 두 컬럼으로 쪼개진다)
    - 한쪽에만 있는 컬럼은 0 으로 채움
    """
    if "기관계" in new_df.columns and "기관" in df_inv.columns and "기관계" not in df_inv.columns:
        df_inv = df_inv.rename(columns={"기관": "기관계"})
    if "기관" in new_df.columns and "기관계" in df_inv.columns and "기관계" not in new_df.columns:
        new_df = new_df.rename(columns={"기관": "기관계"})
    return merge_rows(df_inv, new_df)


def _estimate_pages_for_dates(missing_dates: list, today_dt: pd.Timestamp) -> list[int]:
    """Naver frgn 페이지 번호 계산 (20행/페이지, 오늘 기준 역순)"""
    if not missing_dates:
        return []
    pages = set()
    for dt in missing_dates:
        bdays = len(pd.bdate_range(dt, today_dt))
        page = max(1, math.ceil(bdays / 20))
        pages.update([max(1, page - 1), page, page + 1])
    return sorted(pages)


def _server_fetch_inv(ticker: str, from_date: str, to_date: str) -> pd.DataFrame:
    """서버 전용: pykrx 13컬럼 시도(타임아웃 보호) → Naver 폴백 (기관계+외국인)"""
    # 1순위: pykrx detail
    df = krx_call(lambda: stock.get_market_trading_value_by_date(
        from_date, to_date, ticker, detail=True), timeout_sec=8)
    if df is not None and not df.empty:
        inst_present = [c for c in INSTITUTION_COLS if c in df.columns]
        if inst_present and "기관계" not in df.columns:
            df["기관계"] = df[inst_present].sum(axis=1)
        cols = [c for c in INV_ORDER if c in df.columns]
        return df[cols]
    # 2순위: pykrx 기본
    df = krx_call(lambda: stock.get_market_trading_value_by_date(
        from_date, to_date, ticker), timeout_sec=8)
    if df is not None and not df.empty:
        return df[[c for c in df.columns if c != "전체"]]
    # 3순위: Naver frgn
    try:
        today_dt = pd.Timestamp(now_kst().date())
        missing_approx = list(pd.bdate_range(from_date, to_date))
        pages = _estimate_pages_for_dates(missing_approx, today_dt)
        pages = pages[:10]  # 최대 10페이지
        naver_df = fetch_investor_naver_pages(ticker, pages)
        if not naver_df.empty:
            fd, td = pd.Timestamp(from_date), pd.Timestamp(to_date)
            return naver_df[(naver_df.index >= fd) & (naver_df.index <= td)]
    except Exception:
        pass
    return pd.DataFrame()


def server_update_ticker(ticker: str) -> tuple[str, int, bool]:
    """한 종목 수급 업데이트. (메시지, 추가된 행 수, 성공 여부) 반환"""
    inv_file = inv_path(ticker)
    price_file = price_path(ticker)
    if not inv_file.exists() or not price_file.exists():
        return f"[{ticker}] 파일 없음", 0, False

    df_inv = load_inv(ticker)
    df_pr = load_price(ticker)
    if df_inv.empty or df_pr.empty:
        return f"[{ticker}] 데이터 없음", 0, False

    df_inv.index = pd.to_datetime(df_inv.index).normalize()
    df_pr.index = pd.to_datetime(df_pr.index).normalize()

    # 확정된 날짜까지만 대상: 장중(CONFIRM_TIME 전)에 실행하면 오늘은 잠정치라 받지 않는다
    cu = confirmed_until()
    inv_start = df_inv.index.min()
    inv_end = df_inv.index.max()

    # 거래일 후보: price 기준 + inv 마지막 이후 영업일 추정
    # (price 파일은 종목을 조회할 때만 갱신되므로 최근 거래일이 빠져 있을 수 있다)
    trading = df_pr.index[(df_pr.index >= inv_start) & (df_pr.index <= cu)]
    if inv_end < cu:
        estimated = pd.DatetimeIndex(
            pd.bdate_range(inv_end + timedelta(days=1), cu)
        ).normalize()
        trading = pd.DatetimeIndex(sorted(set(trading) | set(estimated)))

    missing = sorted(set(trading) - set(df_inv.index))
    if not missing:
        return f"[{ticker}] 최신 상태", 0, True

    # 마지막 저장일도 함께 다시 받아 덮어쓴다: 이전에 장중 잠정치로 저장된 행이 남아 있어도
    # 확정치로 교체된다 (누락일을 받는 같은 범위라 추가 요청은 거의 없다)
    targets = sorted(set(missing) | {inv_end})
    from_str = targets[0].strftime("%Y%m%d")
    to_str = targets[-1].strftime("%Y%m%d")

    new_df = _server_fetch_inv(ticker, from_str, to_str)
    if new_df.empty:
        return f"[{ticker}] 수집 실패 ({len(missing)}일 누락)", 0, False

    new_df.index = pd.to_datetime(new_df.index).normalize()
    new_df = new_df[new_df.index.isin(targets)]
    if new_df.empty:
        return f"[{ticker}] 해당 기간 거래 없음", 0, True

    added = int(new_df.index.isin(missing).sum())
    # 컬럼 체계 정합 (Naver 2컬럼 ↔ pykrx 13컬럼) + 확정된 행만 저장
    total = save_inv(ticker, merge_inv(df_inv, new_df), prev=df_inv)

    if not added:
        return f"[{ticker}] 해당 기간 거래 없음", 0, True
    return f"[{ticker}] {added}일 추가 (총 {total}행)", added, True


def do_server_update_all(tickers: list[str] | None = None, stats: dict | None = None):
    """SSE 제너레이터: 모든 종목(또는 지정 종목) 수급 업데이트.
    stats 를 넘기면 total/ok/fail/added 집계를 채운다."""
    if stats is None:
        stats = {}
    if tickers is None:
        tickers = sorted(
            p.stem.replace("_inv", "")
            for p in DATA_DIR.glob("*_inv.parquet")
        )
    stats.update(total=len(tickers), ok=0, fail=0, added=0)
    if not tickers:
        yield _sse("업데이트할 종목 없음", done=True)
        return

    total = len(tickers)
    yield _sse(f"수급 업데이트 시작: {total}개 종목", 0)

    for i, ticker in enumerate(tickers):
        pct = int((i / total) * 100)
        try:
            msg, added, ok = server_update_ticker(ticker)
            stats["added"] += added
            stats["ok" if ok else "fail"] += 1
            yield _sse(msg, pct)
        except Exception as e:
            stats["fail"] += 1
            yield _sse(f"[{ticker}] 오류: {e}", pct)
        time.sleep(0.2)

    # 형식 주의: GitHub Actions 워크플로가 "완료: ... N일 추가" 를 파싱한다
    tail = f" (실패 {stats['fail']}개)" if stats["fail"] else ""
    yield _sse(f"완료: {total}개 종목, {stats['added']}일 추가{tail}", 100, done=True)


# ─────────────────────────────────────────────
# 수급 분석 계산
# ─────────────────────────────────────────────
def calc_supply_analysis(df: pd.DataFrame, inv_cols: list):
    summary = {}
    dist_series = {}
    for col in inv_cols:
        daily = df[col].fillna(0)
        cum = daily.cumsum()
        peak = cum.cummax()
        dist = (cum / peak.replace(0, np.nan) * 100).fillna(0).clip(0, 100)
        buy_only = daily.clip(lower=0)
        total_buy = buy_only.sum()
        avg_p = float((df["종가"] * buy_only).sum() / total_buy) if total_buy > 0 else 0
        summary[col] = {
            "current_hold": int(cum.iloc[-1]),
            "peak_accum": int(peak.iloc[-1]),
            "dist_ratio": round(float(dist.iloc[-1]), 1),
            "avg_price": round(avg_p),
        }
        dist_series[col] = dist.round(1).tolist()
    pos_total = sum(max(0, v["current_hold"]) for v in summary.values())
    for col in inv_cols:
        hold = max(0, summary[col]["current_hold"])
        summary[col]["leadership_pct"] = round(hold / pos_total * 100, 1) if pos_total > 0 else 0
    return {"summary": summary, "dist_series": dist_series}


# ─────────────────────────────────────────────
# KRX 종목 검색
# ─────────────────────────────────────────────
def krx_search_by_code(code: str) -> list:
    params = urllib.parse.urlencode({
        "bld": "dbms/comm/finder/finder_stkisu",
        "locale": "ko_KR",
        "pagePath": "/contents/COM/FinderStkIsu.jsp",
        "isuSrtCd": code,
        "mktId": "ALL",
        "sortRule": "D",
        "pageSize": "15",
        "currentPageSize": "15",
        "page": "1",
    })
    req = urllib.request.Request(
        KRX_SEARCH_URL, data=params.encode(),
        headers={"Content-Type": "application/x-www-form-urlencoded",
                 "User-Agent": "Mozilla/5.0",
                 "Referer": "http://data.krx.co.kr/"})
    with urllib.request.urlopen(req, timeout=8) as r:
        data = json.loads(r.read().decode("utf-8"))
    results = []
    q_up = code.upper()
    for item in data.get("block1", []):
        if q_up in item["short_code"] or q_up.lower() in item["codeName"].lower():
            market = "KOSPI" if item.get("marketEngName") == "KOSPI" else "KOSDAQ"
            results.append({"ticker": item["short_code"], "name": item["codeName"], "market": market})
            if len(results) >= 15:
                break
    return results


# ─────────────────────────────────────────────
# API 엔드포인트
# ─────────────────────────────────────────────
@app.get("/api/cache-status")
def cache_status():
    return {"ready": cache_ready, "count": len(ticker_cache)}


@app.get("/api/search")
def search(q: str = Query(..., min_length=1)):
    if ticker_cache:
        q_up = q.upper()
        q_lo = q.lower()
        results = []
        for ticker, info in ticker_cache.items():
            if q_up in ticker or q_lo in info["name"].lower():
                results.append({"ticker": ticker, "name": info["name"], "market": info["market"]})
                if len(results) >= 15:
                    break
        if results:
            return results
    try:
        return krx_search_by_code(q)
    except Exception as e:
        # KRX 미응답은 '결과 없음'으로 처리 (화면에서 6자리 코드 직접 조회 가능)
        print(f"[Search] KRX 검색 실패: {e}")
        return []


# 업데이트 진행 상태 (중복 실행 방지 + 상태 조회용)
_update_state = {"running": False, "started_at": None, "started_ts": 0.0,
                 "finished_at": None, "last_message": None,
                 "trigger": None, "pct": 0, "log": []}
_update_lock = threading.Lock()
# running 이 이 시간보다 오래 유지되면 죽은 실행으로 보고 새 실행을 허용한다
_UPDATE_STALE_SEC = 2 * 60 * 60
_UPDATE_LOG_MAX = 1000


def _record_progress(msg: str):
    """SSE 메시지를 상태에 기록 (로컬 UI 는 이것을 폴링해 진행 상황을 표시)"""
    _update_state["last_message"] = msg
    try:
        payload = json.loads(msg[len("data: "):].strip())
    except Exception:
        return
    if "pct" in payload:
        _update_state["pct"] = payload["pct"]
    log = _update_state["log"]
    log.append(payload.get("msg", ""))
    if len(log) > _UPDATE_LOG_MAX:
        del log[:len(log) - _UPDATE_LOG_MAX]


def _run_update_thread(ticker_list, q: queue.Queue | None):
    """백그라운드 스레드에서 전체 업데이트 실행.
    클라이언트(cron/브라우저)가 연결을 끊어도 업데이트는 끝까지 진행된다."""
    stats: dict = {}
    completed = False
    try:
        for msg in do_server_update_all(ticker_list, stats):
            _record_progress(msg)
            if q is not None:
                q.put(msg)
        completed = True
    except Exception as e:
        err = _sse(f"업데이트 스레드 오류: {e}", done=True)
        _record_progress(err)
        if q is not None:
            q.put(err)
    finally:
        _update_state["running"] = False
        _update_state["finished_at"] = now_kst().isoformat()
        # 로컬 모드: 전체 업데이트가 (전 종목 실패가 아닌 상태로) 끝났으면 기록 → 자동 업데이트 판단에 사용
        if (LOCAL_MODE and completed and ticker_list is None
                and (stats.get("total", 0) == 0 or stats.get("fail", 0) < stats.get("total", 0))):
            _write_local_state({"last_update_finished": now_kst().isoformat()})
        if q is not None:
            q.put(None)


def _start_update(ticker_list: list[str] | None, q: queue.Queue | None = None,
                  trigger: str = "manual") -> bool:
    """업데이트 스레드 기동. 이미 실행 중이면 False."""
    with _update_lock:
        if _update_state["running"]:
            # 워커가 죽어 running 이 남아버린 경우까지 영구히 막지는 않는다.
            started_ts = _update_state.get("started_ts") or 0
            if time.time() - started_ts < _UPDATE_STALE_SEC:
                return False
        _update_state["running"] = True
        _update_state["started_at"] = now_kst().isoformat()
        _update_state["started_ts"] = time.time()
        _update_state["finished_at"] = None
        _update_state["trigger"] = trigger
        _update_state["pct"] = 0
        _update_state["log"] = []

    try:
        threading.Thread(target=_run_update_thread, args=(ticker_list, q), daemon=True).start()
    except Exception:
        # 스레드 기동 실패 시 running 을 되돌리지 않으면 이후 모든 요청이 409로 영구히 막힌다
        with _update_lock:
            _update_state["running"] = False
            _update_state["finished_at"] = now_kst().isoformat()
        raise
    return True


def _require_admin(x_update_secret: str | None):
    if LOCAL_MODE:
        return  # 127.0.0.1 전용 실행이므로 시크릿 불필요
    if not UPDATE_SECRET:
        raise HTTPException(
            status_code=503,
            detail="UPDATE_SECRET 환경변수가 설정되지 않았습니다. Railway 대시보드에서 설정하세요.")
    if x_update_secret != UPDATE_SECRET:
        raise HTTPException(status_code=401, detail="Unauthorized")


@app.get("/api/admin/update-all")
async def admin_update_all(
    tickers: str = Query(None, description="쉼표 구분 종목코드. 없으면 전체"),
    x_update_secret: str | None = Header(None),
):
    """수급 업데이트 (SSE 스트리밍, 백그라운드 실행).
    서버 모드: X-Update-Secret 헤더가 UPDATE_SECRET 환경변수와 일치해야 한다.
    """
    _require_admin(x_update_secret)

    ticker_list = [t.strip() for t in tickers.split(",")] if tickers else None
    q: queue.Queue = queue.Queue()
    try:
        started = _start_update(ticker_list, q, trigger="api")
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"업데이트 스레드 기동 실패: {e}")
    if not started:
        raise HTTPException(status_code=409, detail="이미 업데이트가 진행 중입니다")

    async def async_generate():
        loop = asyncio.get_event_loop()
        while True:
            msg = await loop.run_in_executor(None, q.get)
            if msg is None:
                break
            yield msg

    return StreamingResponse(
        async_generate(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.get("/api/admin/status")
def admin_status(x_update_secret: str | None = Header(None)):
    """데이터 디렉터리/업데이트 상태 점검용 (볼륨 마운트·데이터 최신성 확인)"""
    if not LOCAL_MODE and UPDATE_SECRET and x_update_secret != UPDATE_SECRET:
        raise HTTPException(status_code=401, detail="Unauthorized")

    inv_files = sorted(DATA_DIR.glob("*_inv.parquet"))
    price_files = sorted(DATA_DIR.glob("*_price.parquet"))
    samples = {}
    for p in inv_files[:20]:
        try:
            idx = pd.read_parquet(p, columns=[]).index
            samples[p.stem.replace("_inv", "")] = str(pd.to_datetime(idx).max().date()) if len(idx) else None
        except Exception as e:
            samples[p.stem.replace("_inv", "")] = f"오류: {e}"
    return {
        "data_dir": str(DATA_DIR),
        "data_dir_env": os.environ.get("DATA_DIR"),
        "inv_files": len(inv_files),
        "price_files": len(price_files),
        "update_secret_set": bool(UPDATE_SECRET),
        "update_state": {k: v for k, v in _update_state.items() if k != "log"},
        "krx_disabled": time.time() < _krx_state["disabled_until"],
        "server_time_kst": now_kst().isoformat(),
        "inv_last_dates_sample": samples,
    }


@app.get("/api/download/status/{ticker}")
def download_status(ticker: str):
    """로컬 캐시 상태 조회"""
    p = load_price(ticker)
    i = load_inv(ticker)
    return {
        "has_price": not p.empty,
        "price_rows": len(p),
        "price_start": str(p.index[0].date()) if not p.empty else None,
        "price_end": str(p.index[-1].date()) if not p.empty else None,
        "has_inv": not i.empty,
        "inv_rows": len(i),
        "inv_cols": list(i.columns) if not i.empty else [],
    }


@app.get("/api/download/{ticker}")
async def download_stock(ticker: str):
    """SSE 스트리밍으로 전체 이력 다운로드"""
    loop = asyncio.get_event_loop()

    async def async_generate():
        gen = do_full_download(ticker)
        while True:
            # 동기 제너레이터를 스레드에서 돌려 이벤트 루프 블로킹 방지
            msg = await loop.run_in_executor(pool, lambda: next(gen, None))
            if msg is None:
                break
            yield msg

    return StreamingResponse(async_generate(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@app.get("/api/stock/{ticker}")
async def get_stock(ticker: str):
    today = today_kst_str()

    def fetch():
        # 종목명: 캐시 우선 (pykrx 호출은 KRX 차단 시 매달릴 수 있음)
        name = ticker_cache.get(ticker, {}).get("name")
        if not name:
            name = krx_call(lambda: stock.get_market_ticker_name(ticker), timeout_sec=5) or ticker

        # ── OHLCV 로드/업데이트
        df_price = load_price(ticker)
        if df_price.empty:
            # 캐시 없음: Naver 전체 이력 (요청 1번, KRX 차단과 무관하게 동작)
            net_err = None
            try:
                df_price = fetch_ohlcv_full_naver(ticker)
            except Exception as e:
                net_err, df_price = e, pd.DataFrame()
            if df_price is None or df_price.empty:
                df_price = krx_call(
                    lambda: fetch_ohlcv_pykrx(ticker, "19900101", today), timeout_sec=15)
            if df_price is None or df_price.empty:
                hint = f" (Naver 접속 실패: {net_err})" if net_err else ""
                raise ValueError(f"종목 데이터 없음: {ticker}{hint}")
            save_price(ticker, df_price)
            cached = False
        else:
            cached = True
            # 증분 업데이트: 마지막 저장일부터(포함) 다시 받아 덮어쓴다.
            # 장중 '오늘' 행은 화면에만 쓰고 저장하지 않는다(save_price 가 확정 행만 저장).
            start = refresh_start(df_price)
            if start:
                new_p = krx_call(
                    lambda: fetch_ohlcv_pykrx(ticker, start, today), timeout_sec=10)
                if new_p is None or new_p.empty:
                    # KRX 실패 시 Naver 전체 이력으로 대체 (한 번의 요청으로 최신까지 확보)
                    # 네트워크가 끊겨도 저장된 데이터는 그대로 보여준다
                    try:
                        naver_full = fetch_ohlcv_full_naver(ticker)
                    except Exception as e:
                        print(f"[{ticker}] OHLCV 갱신 실패 (저장된 데이터 사용): {e}")
                        naver_full = pd.DataFrame()
                    if not naver_full.empty:
                        new_p = naver_full[naver_full.index >= pd.Timestamp(start)]
                if new_p is not None and not new_p.empty:
                    merged = merge_rows(df_price, new_p)
                    save_price(ticker, merged, prev=df_price)
                    df_price = merged

        # ── 수급 데이터 로드/업데이트
        df_inv = load_inv(ticker)
        inv_cols = list(df_inv.columns) if not df_inv.empty else []
        if df_inv.empty:
            # 캐시 없음: 실시간 (최근 1년만)
            one_year_ago = (now_kst() - timedelta(days=365)).strftime("%Y%m%d")
            df_inv, inv_cols = fetch_investor_range(ticker, one_year_ago, today)
        else:
            # 가격과 같은 규칙: 마지막 저장일 포함 재조회, 확정 행만 저장
            start = refresh_start(df_inv)
            if start:
                new_i, _ = fetch_investor_range(ticker, start, today)
                if not new_i.empty:
                    # 컬럼 체계가 다를 수 있으므로(Naver ↔ KRX) 맞춘 뒤 병합
                    merged = merge_inv(df_inv, new_i)
                    save_inv(ticker, merged, prev=df_inv)
                    df_inv = merged
                    inv_cols = list(df_inv.columns)

        # ── 병합
        df_price["등락률"] = (df_price["종가"].pct_change() * 100).round(2)
        if not df_inv.empty and inv_cols:
            df_price = df_price.join(df_inv[inv_cols], how="left")
            for col in inv_cols:
                df_price[f"누적_{col}"] = df_price[col].fillna(0).cumsum()

        # ── 수급 분석
        supply = {}
        if inv_cols:
            supply = calc_supply_analysis(df_price, inv_cols)
            for col in inv_cols:
                df_price[f"분산비율_{col}"] = supply["dist_series"][col]

        df_price = df_price.replace([np.inf, -np.inf], 0).fillna(0)
        df_price.index = df_price.index.strftime("%Y-%m-%d")

        records = []
        for date_str, row in df_price.iterrows():
            rec = {"date": date_str}
            for k, v in row.items():
                if isinstance(v, np.integer):
                    rec[k] = int(v)
                elif isinstance(v, np.floating):
                    rec[k] = round(float(v), 2)
                else:
                    rec[k] = v
            records.append(rec)

        return {
            "ticker": ticker,
            "name": name,
            "market": ticker_cache.get(ticker, {}).get("market", ""),
            "inv_cols": inv_cols,
            "supply_summary": supply.get("summary", {}),
            "cached": cached,
            "data": records,
        }

    try:
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(pool, fetch)
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ─────────────────────────────────────────────
# 로컬 모드 전용: 자동 업데이트 스케줄러 + 데이터 관리 API
# ─────────────────────────────────────────────
def _read_local_state() -> dict:
    try:
        return json.loads(LOCAL_STATE_FILE.read_text(encoding="utf-8"))
    except Exception:
        return {}


def _write_local_state(updates: dict):
    state = _read_local_state()
    state.update(updates)
    try:
        LOCAL_STATE_FILE.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception as e:
        print(f"[Local] 상태 저장 실패: {e}")


def _auto_update_hm() -> tuple[int, int]:
    return _parse_hm(AUTO_UPDATE_TIME, (18, 40))


def latest_update_slot(now: datetime) -> datetime:
    """now 이전(포함) 가장 최근의 '평일 AUTO_UPDATE_TIME' 시각 (KST).
    GitHub Actions cron(평일 18:40 KST)과 같은 기준이다."""
    hh, mm = _auto_update_hm()
    for back in range(8):
        day = (now - timedelta(days=back)).date()
        if day.weekday() >= 5:
            continue
        slot = datetime(day.year, day.month, day.day, hh, mm, tzinfo=KST)
        if slot <= now:
            return slot
    return now  # 도달 불가 (8일 안에 평일은 반드시 있음)


def next_update_slot(now: datetime) -> datetime:
    """now 이후 첫 '평일 AUTO_UPDATE_TIME' 시각 (KST)"""
    hh, mm = _auto_update_hm()
    for fwd in range(8):
        day = (now + timedelta(days=fwd)).date()
        if day.weekday() >= 5:
            continue
        slot = datetime(day.year, day.month, day.day, hh, mm, tzinfo=KST)
        if slot > now:
            return slot
    return now


def auto_update_due(now: datetime | None = None) -> bool:
    """마지막 전체 업데이트 이후 장 마감 업데이트 시각이 지났으면 True"""
    if not any(DATA_DIR.glob("*_inv.parquet")):
        return False
    now = now or now_kst()
    last = _read_local_state().get("last_update_finished")
    if not last:
        return True
    try:
        last_dt = datetime.fromisoformat(last)
    except ValueError:
        return True
    if last_dt.tzinfo is None:
        last_dt = last_dt.replace(tzinfo=KST)
    return last_dt < latest_update_slot(now)


_AUTO_CHECK_SEC = 600        # 10분마다 확인 (앱을 켜 둔 채 18:40 을 넘기는 경우 대비)
_AUTO_RETRY_SEC = 3600       # 전 종목 실패(네트워크 끊김 등) 시 재시도 간격


def _auto_update_loop():
    """로컬 모드 자동 업데이트: 앱 실행 시 + 실행 중 매일 장 마감 후."""
    if not AUTO_UPDATE:
        return
    time.sleep(5)  # 서버 기동 직후 첫 화면 로딩과 겹치지 않게
    next_try = 0.0
    while True:
        try:
            if time.time() >= next_try and not _update_state["running"] and auto_update_due():
                print("[Auto] 장 마감 후 수급 업데이트 시작")
                if _start_update(None, trigger="auto"):
                    next_try = time.time() + _AUTO_RETRY_SEC
        except Exception as e:
            print(f"[Auto] 오류: {e}")
        time.sleep(_AUTO_CHECK_SEC)


def _require_local():
    if not LOCAL_MODE:
        raise HTTPException(status_code=404, detail="Not Found")


@app.get("/api/config")
def get_config():
    return {
        "local": LOCAL_MODE,
        "auto_update": LOCAL_MODE and AUTO_UPDATE,
        "auto_update_time": AUTO_UPDATE_TIME,
        "krx_enabled": KRX_ENABLED,
        "data_dir": str(DATA_DIR) if LOCAL_MODE else None,
    }


def _last_date_str(df: pd.DataFrame) -> str | None:
    if df.empty:
        return None
    return str(pd.to_datetime(df.index).max().date())


@app.get("/api/local/tickers")
def local_tickers():
    """로컬에 저장된 종목 목록 (가격/수급 마지막 날짜)"""
    _require_local()
    out = []
    for p in sorted(DATA_DIR.glob("*_price.parquet")):
        t = p.stem[: -len("_price")]
        try:
            df_p, df_i = load_price(t), load_inv(t)
        except Exception as e:
            print(f"[Local] {t} 파일 읽기 실패: {e}")
            continue
        out.append({
            "ticker": t,
            "name": ticker_cache.get(t, {}).get("name", ""),
            "market": ticker_cache.get(t, {}).get("market", ""),
            "price_end": _last_date_str(df_p),
            "inv_end": _last_date_str(df_i),
            "inv_cols": len(df_i.columns),
        })
    return out


@app.post("/api/local/update")
def local_update(tickers: str = Query(None), x_local_app: str | None = Header(None)):
    """수급 일괄 업데이트 시작 (진행 상황은 /api/local/update/status 폴링)"""
    _require_local()
    # 사용자 정의 헤더를 요구해 다른 웹페이지가 보내는 단순 POST(CSRF)를 차단한다
    if x_local_app != "1":
        raise HTTPException(status_code=403, detail="Forbidden")
    ticker_list = [t.strip() for t in tickers.split(",") if t.strip()] if tickers else None
    started = _start_update(ticker_list, trigger="manual")
    return {"started": started, "running": True}


@app.get("/api/local/update/status")
def local_update_status():
    _require_local()
    st = _update_state
    return {
        "running": st["running"],
        "trigger": st["trigger"],
        "pct": st["pct"],
        "started_at": st["started_at"],
        "finished_at": st["finished_at"],
        "log": st["log"][-300:],
        "last_update_finished": _read_local_state().get("last_update_finished"),
        "auto_update": AUTO_UPDATE,
        "auto_update_due": auto_update_due(),
        "next_auto_update": next_update_slot(now_kst()).isoformat(),
    }


app.mount("/", StaticFiles(directory=STATIC_DIR, html=True), name="static")
