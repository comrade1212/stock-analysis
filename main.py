"""
main.py — 한국 주식 수급분석 서버 (FastAPI)

데이터
  {코드}_price.parquet   가격(OHLCV, Naver)                      — 조회한 종목
  {코드}_inv.parquet     투자주체별 순매수 수량(주, 원주식 기준) + 원종가  — 다운로드한 종목
  {코드}_invval.parquet  투자주체별 순매수 금액(원, KRX 로그인 시)          — 〃
  - KRX 로그인 시: 12개 컬럼 (개인·외국인·기관계 + 기관 7개 세부 + 기타법인·기타외국인)
  - 미로그인 시  : Naver 2개 컬럼 (기관계·외국인, 수량)
  - 원종가: 그날의 실제(수정 전) 종가. 수정계수 = 수정종가(Naver) / 원종가 로
    액면분할·병합·무상증자 이전 수량을 현재 주식 기준으로 환산해 보여준다 (파일은 원값 유지).

수집 규칙
  - 다운로드: 상장일(데이터가 있는 첫날)부터 전부 (HISTORY_YEARS=N 이면 최근 N년). KRX 는 2년 단위로 요청.
  - 증분 업데이트: 저장된 마지막 날 다음 날 ~ '확정일'만 받는다.
  - 확정일: AUTO_UPDATE_TIME(기본 18:40 KST) 이전에는 전 거래일, 이후에는 당일.
    장중 데이터는 저장하지 않는다 (미확정 수치가 굳어지는 것 방지). 화면에는 장중 가격만 '미확정'으로 표시.
"""
from contextlib import asynccontextmanager
from collections import defaultdict
from pathlib import Path
from fastapi import FastAPI, HTTPException, Query, Header
from fastapi.responses import StreamingResponse, Response
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import pandas as pd
import numpy as np
from datetime import date, datetime, timedelta, timezone
from io import StringIO
import asyncio
import concurrent.futures
import threading
import queue
import urllib.request
import urllib.parse
import json
import re
import unicodedata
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


def _parse_history_years(v: str | None) -> int:
    """0 = 상장 이후 전체 (기본). 숫자면 최근 N년 (1~40)."""
    v = (v or "").strip().lower()
    if v in ("", "0", "all", "전체", "listing"):
        return 0
    try:
        return max(1, min(40, int(v)))
    except ValueError:
        return 0


HISTORY_YEARS = _parse_history_years(os.environ.get("HISTORY_YEARS"))
HISTORY_ALL_START = date(1990, 1, 1)   # 전체 이력 요청 시작일 (실제로는 상장일/데이터 시작일에서 멈춘다)
SETTINGS_FILE = Path(os.environ["SETTINGS_FILE"]) if os.environ.get("SETTINGS_FILE") else None
LOCAL_STATE_FILE = DATA_DIR / "local_state.json"
SUPPLY_META_FILE = DATA_DIR / "supply_meta.json"   # 종목별 다운로드 범위 기록
TICKER_CACHE_FILE = DATA_DIR / "ticker_cache.json"

# pykrx 는 import 시점에 KRX_ID/KRX_PW 로 로그인한다(네트워크 대기).
# 로컬 모드는 화면이 늦게 뜨지 않도록 계정을 잠시 빼 두었다가 백그라운드에서 로그인한다.
_BOOT_KRX = None
if LOCAL_MODE and os.environ.get("KRX_ID") and os.environ.get("KRX_PW"):
    _BOOT_KRX = (os.environ.pop("KRX_ID"), os.environ.pop("KRX_PW"))

import krx_source as krx  # noqa: E402
import pykrx  # noqa: E402,F401  (서버 모드: 여기서 환경변수 계정으로 로그인)

ticker_cache: dict = {}
cache_ready = False
KRX_SEARCH_URL = "http://data.krx.co.kr/comm/bldAttendant/getJsonData.cmd"

INSTITUTION_COLS = krx.INSTITUTION_COLS        # 기관계 구성 7개
INV_ORDER = krx.INVESTOR_COLS                  # KRX 12개 컬럼 순서
NAVER_COLS = ["기관계", "외국인"]
RAW_CLOSE = "원종가"      # 수급 파일에 함께 저장하는 수정 전 종가 (수정계수 계산용)
RAW_VOL = "원거래량"      # 수정 전 거래량 (KRX/Naver 수급과 같은 기준)
AUX_COLS = (RAW_CLOSE, RAW_VOL)

# 서버(Railway 등)는 UTC로 돌므로 날짜 계산은 반드시 KST 기준으로 한다.
KST = timezone(timedelta(hours=9))


def now_kst() -> datetime:
    return datetime.now(KST)


def today_kst_str() -> str:
    return now_kst().strftime("%Y%m%d")


def _auto_update_hm() -> tuple[int, int]:
    try:
        hh, mm = AUTO_UPDATE_TIME.split(":")
        return int(hh), int(mm)
    except Exception:
        return 18, 40


def confirmed_date(now: datetime | None = None) -> date:
    """저장해도 되는 마지막 날짜. 기준 시각(18:40) 전이면 전날, 주말이면 금요일."""
    now = now or now_kst()
    d = now.date()
    if (now.hour, now.minute) < _auto_update_hm():
        d -= timedelta(days=1)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


def history_start(end: date | None = None) -> date:
    if HISTORY_YEARS == 0:
        return HISTORY_ALL_START
    end = end or confirmed_date()
    return (pd.Timestamp(end) - pd.DateOffset(years=HISTORY_YEARS) + pd.Timedelta(days=1)).date()


def history_label() -> str:
    return "상장 이후 전체" if HISTORY_YEARS == 0 else f"최근 {HISTORY_YEARS}년"


# ─────────────────────────────────────────────
# KRX 로그인 상태
# ─────────────────────────────────────────────
_krx_creds = {"id": None, "pw": None}
if _BOOT_KRX:
    _krx_creds["id"], _krx_creds["pw"] = _BOOT_KRX
elif os.environ.get("KRX_ID") and os.environ.get("KRX_PW"):
    _krx_creds["id"], _krx_creds["pw"] = os.environ["KRX_ID"], os.environ["KRX_PW"]
_krx_boot_done = threading.Event()
if _BOOT_KRX is None:
    _krx_boot_done.set()
_krx_retry = {"ts": 0.0}
_KRX_RELOGIN_SEC = 300


def _krx_boot_login():
    try:
        ok, msg = krx.login(*_BOOT_KRX)
        print(f"[KRX] {msg}")
    except Exception as e:
        print(f"[KRX] 로그인 오류: {e}")
    finally:
        _krx_retry["ts"] = time.time()
        _krx_boot_done.set()


def ensure_krx(wait_boot: float = 60) -> bool:
    """KRX 로그인 세션 확보. 접속 장애로 실패했으면 5분 간격으로 재시도.
    아이디/비밀번호 오류면 재시도하지 않는다 (KRX 계정 잠김 방지)."""
    _krx_boot_done.wait(wait_boot)
    if krx.is_logged_in():
        return True
    if not (_krx_creds["id"] and _krx_creds["pw"]) or krx.state.get("auth_failed"):
        return False
    if time.time() - _krx_retry["ts"] < _KRX_RELOGIN_SEC:
        return False
    _krx_retry["ts"] = time.time()
    ok, msg = krx.login(_krx_creds["id"], _krx_creds["pw"])
    print(f"[KRX] 재로그인: {msg}")
    return ok


# ─────────────────────────────────────────────
# 종목 캐시
# ─────────────────────────────────────────────
def _market_of(item) -> str:
    eng = item.get("marketEngName")
    code = item.get("marketCode")
    return "KOSPI" if eng == "KOSPI" or code == "STK" else "KOSDAQ"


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
            result[item["short_code"]] = {"name": item["codeName"], "market": _market_of(item),
                                          "isin": item.get("full_code", "")}
    except Exception as e:
        print(f"[Cache] KRX 종목검색 오류: {e}")

    # KRX 가 로그인을 요구하는 경우: pykrx 로그인 세션으로 같은 목록을 조회
    if not result and ensure_krx(wait_boot=90):
        try:
            from pykrx.website.krx.market.core import 상장종목검색
            df = 상장종목검색().fetch(mktsel="ALL")
            for _, item in df.iterrows():
                result[str(item["short_code"])] = {"name": item["codeName"], "market": _market_of(item),
                                                   "isin": str(item.get("full_code", ""))}
        except Exception as e:
            print(f"[Cache] pykrx 종목검색 오류: {e}")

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
    _build_search_index()
    cache_ready = True
    print(f"[Cache] 종목 {len(ticker_cache)}개 로드 완료")


_cache_building = threading.Lock()
_cache_retry = {"ts": 0.0}


def rebuild_cache_if_empty(force: bool = False):
    """처음 켤 때 KRX 가 종목 목록을 안 줬으면(로그인 필요 등) 다시 받는다 (로그인 직후 또는 5분 간격)"""
    if ticker_cache or (not force and time.time() - _cache_retry["ts"] < 300):
        return
    if not _cache_building.acquire(blocking=False):
        return
    _cache_retry["ts"] = time.time()
    def job():
        try:
            build_cache()
        finally:
            _cache_building.release()
    threading.Thread(target=job, daemon=True).start()


# ─────────────────────────────────────────────
# 종목명 검색 (대소문자·공백 무시, 영문 약자 한글 읽기, 초성)
# ─────────────────────────────────────────────
_LATIN_KO = {"a": "에이", "b": "비", "c": "씨", "d": "디", "e": "이", "f": "에프", "g": "지", "h": "에이치",
             "i": "아이", "j": "제이", "k": "케이", "l": "엘", "m": "엠", "n": "엔", "o": "오", "p": "피",
             "q": "큐", "r": "알", "s": "에스", "t": "티", "u": "유", "v": "브이", "w": "더블유", "x": "엑스",
             "y": "와이", "z": "제트"}
_CHOSEONG = "ㄱㄲㄴㄷㄸㄹㅁㅂㅃㅅㅆㅇㅈㅉㅊㅋㅌㅍㅎ"
_search_index: list[tuple[str, str, str, str, str]] = []   # (코드, 이름, 정규화, 한글 읽기, 초성)


def _norm_q(v: str) -> str:
    """NFC(Mac 자모 분리 입력 결합) → 전각 영문·숫자 반각 + 소문자 + 공백·기호 제거.
    'ㅅ' 같은 호환 자모(초성 검색용)는 NFKC 가 다른 문자로 바꾸므로 그대로 둔다."""
    v = unicodedata.normalize("NFC", v)
    v = "".join(ch if "\u3131" <= ch <= "\u318e" else unicodedata.normalize("NFKC", ch) for ch in v).lower()
    return re.sub(r"[\s\-_.&()·,]", "", v)


def _ko_reading(v: str) -> str:
    return "".join(_LATIN_KO.get(ch, ch) for ch in v)


def _choseong(v: str) -> str:
    out = []
    for ch in v:
        o = ord(ch)
        if 0xAC00 <= o <= 0xD7A3:
            out.append(_CHOSEONG[(o - 0xAC00) // 588])
        elif ch.isalnum():
            out.append(ch)
    return "".join(out)


def _build_search_index():
    global _search_index
    idx = []
    for t, info in ticker_cache.items():
        name = info.get("name") or ""
        n = _norm_q(name)
        idx.append((t, name, n, _ko_reading(n), _choseong(_ko_reading(n))))
    _search_index = idx


def search_names(q: str, limit: int = 15) -> list[dict]:
    """점수: 코드/이름 일치 < 이름 시작 < 코드 시작 < 이름 포함 < 한글 읽기 포함 < 초성. 같은 점수는 짧은 이름 먼저."""
    qn = _norm_q(q)
    if not qn:
        return []
    if len(_search_index) != len(ticker_cache):
        _build_search_index()
    q_up = qn.upper()
    qk = _ko_reading(qn)
    mine = set(saved_tickers()) if LOCAL_MODE else set()
    only_jamo = all("ㄱ" <= ch <= "ㅎ" for ch in qn)
    hits = []
    for t, name, n, k, cho in _search_index:
        if t == q_up or n == qn or k == qk:
            score = 0
        elif n.startswith(qn) or k.startswith(qk):
            score = 1
        elif t.startswith(q_up):
            score = 2
        elif qn in n:
            score = 3
        elif qk in k:
            score = 4
        elif only_jamo and qn in cho:
            score = 5
        else:
            continue
        # 같은 점수면 내 PC 에 저장한 종목 → 짧은 이름 → 가나다
        hits.append((score, t not in mine, len(name), name, t))
    hits.sort()
    return [{"ticker": t, "name": ticker_cache[t]["name"], "market": ticker_cache[t].get("market", ""),
             "saved": t in mine} for *_, t in hits[:limit]]


def isin_hint(ticker: str) -> str | None:
    return (ticker_cache.get(ticker) or {}).get("isin") or None


@asynccontextmanager
async def lifespan(app: FastAPI):
    if _BOOT_KRX:
        threading.Thread(target=_krx_boot_login, daemon=True).start()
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

_TICKER_RE = re.compile(r"^[0-9][0-9A-Z]{5}$")


def norm_ticker(ticker: str) -> str:
    """종목코드 검증 (파일 이름에 쓰이므로 경로 문자 차단)"""
    t = (ticker or "").strip().upper()
    if not _TICKER_RE.match(t):
        raise HTTPException(status_code=400, detail=f"종목코드 형식 오류: {ticker!r} (6자리)")
    return t


# 종목별 잠금: 같은 종목을 다운로드·업데이트가 동시에 쓰지 않게 한다
_ticker_locks: dict[str, threading.Lock] = defaultdict(threading.Lock)
_ticker_locks_guard = threading.Lock()


def ticker_lock(ticker: str) -> threading.Lock:
    with _ticker_locks_guard:
        return _ticker_locks[ticker]


# ─────────────────────────────────────────────
# 로컬 파일 캐시
# ─────────────────────────────────────────────
def price_path(ticker: str) -> Path:
    return DATA_DIR / f"{ticker}_price.parquet"


def inv_path(ticker: str) -> Path:
    return DATA_DIR / f"{ticker}_inv.parquet"


def invval_path(ticker: str) -> Path:
    return DATA_DIR / f"{ticker}_invval.parquet"


def _read_parquet(p: Path) -> pd.DataFrame:
    if not p.exists():
        return pd.DataFrame()
    df = pd.read_parquet(p)
    if df.empty:
        return df
    df.index = pd.to_datetime(df.index).normalize()
    df.index.name = "date"
    return df[~df.index.duplicated(keep="last")].sort_index()


def load_price(ticker: str) -> pd.DataFrame:
    return _read_parquet(price_path(ticker))


def load_inv(ticker: str) -> pd.DataFrame:
    return _normalize_inv_columns(_read_parquet(inv_path(ticker)))


def load_invval(ticker: str) -> pd.DataFrame:
    return _read_parquet(invval_path(ticker))


def _normalize_inv_columns(df: pd.DataFrame) -> pd.DataFrame:
    """이전 버전 파일 호환.
    - Naver 는 '기관' 으로 저장했었다 → '기관계' 로 통일
    - 이전 업데이트 버그로 기존 행은 '기관계', 추가된 행은 '기관' 에 값이 들어간 파일은 합쳐서 복구
      (한 행에서 두 컬럼이 동시에 값을 갖는 경우는 없으므로 합산이 곧 복원)"""
    if df.empty or "기관" not in df.columns:
        return df
    df = df.copy()
    if "기관계" in df.columns:
        df["기관계"] = df["기관계"].fillna(0) + df["기관"].fillna(0)
        return df.drop(columns=["기관"])
    return df.rename(columns={"기관": "기관계"})


def is_krx_schema(df: pd.DataFrame) -> bool:
    """KRX 12개 컬럼 체계인지 (이전 서버판 파일은 '연기금' 이 빠져 있어 여기 해당하지 않는다)"""
    return not df.empty and all(c in df.columns for c in INV_ORDER)


def inv_source(df: pd.DataFrame) -> str | None:
    if df.empty:
        return None
    return "krx" if is_krx_schema(df) else "naver"


def _atomic_parquet(df: pd.DataFrame, path: Path):
    """임시 파일에 쓴 뒤 교체한다. 쓰는 도중 프로그램이 종료돼도 기존 파일이 깨지지 않는다."""
    tmp = path.with_name(path.name + ".tmp")
    df.to_parquet(tmp)
    os.replace(tmp, path)


def save_price(ticker: str, df: pd.DataFrame):
    _atomic_parquet(df, price_path(ticker))


def save_inv(ticker: str, df: pd.DataFrame):
    _atomic_parquet(df, inv_path(ticker))


def save_invval(ticker: str, df: pd.DataFrame):
    _atomic_parquet(df, invval_path(ticker))


def last_date(df: pd.DataFrame) -> date | None:
    return None if df.empty else df.index.max().date()


def _merge(old: pd.DataFrame, new: pd.DataFrame) -> pd.DataFrame:
    if old.empty:
        out = new
    elif new.empty:
        return old
    else:
        out = pd.concat([old, new])
    out = out[~out.index.duplicated(keep="last")].sort_index()
    out.index.name = "date"
    return out


def _split_confirmed(df: pd.DataFrame, cutoff: date) -> tuple[pd.DataFrame, pd.DataFrame]:
    if df.empty:
        return df, df
    c = pd.Timestamp(cutoff)
    return df[df.index <= c], df[df.index > c]


# ─────────────────────────────────────────────
# 종목별 다운로드 기록 (상장일부터 받았는지)
# ─────────────────────────────────────────────
_meta_lock = threading.Lock()


def _read_supply_meta() -> dict:
    try:
        return json.loads(SUPPLY_META_FILE.read_text(encoding="utf-8"))
    except Exception:
        return {}


def supply_meta(ticker: str) -> dict:
    return _read_supply_meta().get(ticker, {})


def set_supply_meta(ticker: str, **values):
    with _meta_lock:
        meta = _read_supply_meta()
        meta.setdefault(ticker, {}).update(values)
        tmp = SUPPLY_META_FILE.with_name(SUPPLY_META_FILE.name + ".tmp")
        tmp.write_text(json.dumps(meta, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(tmp, SUPPLY_META_FILE)


def upgrade_reason(ticker: str, df_inv: pd.DataFrame | None = None) -> str | None:
    """저장된 종목을 다시 받아야 하는 이유 (없으면 None).
    - 이전 버전에서 최근 N년만 받은 종목 → 상장일부터
    - 원종가(수정계수용)가 없는 파일 → 액면분할 등 환산 불가
    - Naver 2개 주체 종목인데 KRX 로그인 상태 → 12개 주체"""
    df_inv = load_inv(ticker) if df_inv is None else df_inv
    if df_inv.empty:
        return None
    if inv_source(df_inv) == "naver" and krx.is_logged_in():
        return "KRX 12개 주체로 전환"
    if HISTORY_YEARS == 0 and supply_meta(ticker).get("history") != "all":
        return "상장일 이후 전체 이력 보충"
    if RAW_CLOSE not in df_inv.columns:
        return "액면분할 등 수정계수(원종가) 보충"
    return None


# ─────────────────────────────────────────────
# 수정주가 환산 (액면분할·병합·무상증자 등)
# ─────────────────────────────────────────────
def adjust_factors(adj_close: pd.Series, raw_close: pd.Series) -> tuple[pd.Series, list[dict]]:
    """수정계수 f = 수정종가 / 원종가 를 구간별 상수로 정리한다.
    과거 수량 × (1/f) = 현재 주식 기준 수량 (예: 50:1 분할 이전 f = 0.02 → 1주가 50주).
    반환: (adj_close 인덱스에 맞춘 f, 이벤트 목록[{date, ratio}])"""
    idx = adj_close.index
    both = pd.concat([adj_close.rename("a"), raw_close.rename("r")], axis=1, join="inner").dropna()
    both = both[(both["a"] > 0) & (both["r"] > 0)]
    if both.empty:
        return pd.Series(1.0, index=idx), []
    lr = np.log(both["a"] / both["r"])
    # 하루짜리 이상치(자료 오류)에 흔들리지 않도록 3일 중앙값으로 경계를 찾는다
    smooth = lr.rolling(3, center=True, min_periods=1).median()
    # 허용 오차: 0.3% + 양쪽 가격의 원 단위 반올림 오차
    tol = 0.003 + 0.6 / both["a"] + 0.6 / both["r"]
    jump = smooth.diff().abs() > tol
    seg = jump.cumsum()
    f_seg = np.exp(lr.groupby(seg).median())
    # 최신 구간 기준 오차 범위 안이면 정확히 1 (수정 없음)
    seg_tol = tol.groupby(seg).median()
    f_seg = f_seg.where((f_seg - 1).abs() > seg_tol, 1.0)
    f = seg.map(f_seg)
    events = []
    starts = seg[jump].index
    for d in starts:
        k = seg.loc[d]
        old, new = float(f_seg.loc[k - 1]), float(f_seg.loc[k])
        if old <= 0 or abs(np.log(new / old)) < 1e-9:
            continue
        events.append({"date": str(d.date()), "ratio": round(new / old, 4)})
    f = f.reindex(idx.union(f.index)).ffill().bfill().reindex(idx)
    return f.fillna(1.0), events


# ─────────────────────────────────────────────
# 가격 (Naver siseJson)
# ─────────────────────────────────────────────
def fetch_ohlcv_naver(ticker: str, start: date, end: date) -> pd.DataFrame:
    """Naver siseJson: [start, end] 일봉 (요청 1번). 장중에는 당일 행이 미확정 값으로 포함된다."""
    url = (
        f"https://fchart.stock.naver.com/siseJson.nhn"
        f"?symbol={ticker}&requestType=1"
        f"&startTime={start:%Y%m%d}&endTime={end:%Y%m%d}&timeframe=day"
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
    df = df.set_index("date").sort_index()
    return df[~df.index.duplicated(keep="last")]


def fetch_ohlcv_full_naver(ticker: str) -> pd.DataFrame:
    """상장일~현재 전체 (이전 버전 호환용)"""
    return fetch_ohlcv_naver(ticker, HISTORY_ALL_START, now_kst().date())


# Naver 가격은 수정주가다. 액면분할 등이 생기면 과거 가격이 통째로 바뀌므로
# 저장된 마지막 날 종가가 새로 받은 값과 이만큼 이상 다르면 전체를 다시 받는다.
PRICE_REBASE_TOL = 0.005
price_rebased: dict[str, str] = {}     # 종목 → 재조정 감지 시각 (화면 안내용)


def update_price(ticker: str, cutoff: date, df: pd.DataFrame | None = None):
    """저장된 마지막 날부터 오늘까지 받아(하루 겹침) 확정분(≤cutoff)만 저장.
    겹친 날 종가가 달라졌으면(액면분할 등으로 과거 수정주가 변경) 전체 가격을 다시 받는다.
    반환: (가격, 추가 행 수, 미확정 행(장중), 오류 메시지)"""
    if df is None:
        df = load_price(ticker)
    today = now_kst().date()
    if df.empty:
        start = history_start(cutoff)
    else:
        ld = last_date(df)
        if ld >= today:
            return df, 0, pd.DataFrame(), None
        start = ld
    try:
        new = fetch_ohlcv_naver(ticker, start, today)
    except Exception as e:
        return df, 0, pd.DataFrame(), f"Naver 가격 조회 실패: {e}"
    if not df.empty and not new.empty and df.index.max() in new.index:
        old_c = float(df["종가"].iloc[-1])
        new_c = float(new.loc[df.index.max(), "종가"])
        if old_c > 0 and abs(new_c / old_c - 1) > PRICE_REBASE_TOL:
            try:
                full = fetch_ohlcv_naver(ticker, min(df.index.min().date(), start), today)
            except Exception as e:
                return df, 0, pd.DataFrame(), f"Naver 가격 재조정 조회 실패: {e}"
            if not full.empty:
                conf, live = _split_confirmed(full, cutoff)
                added = int((conf.index > df.index.max()).sum())
                save_price(ticker, conf)
                price_rebased[ticker] = now_kst().isoformat(timespec="seconds")
                print(f"[{ticker}] 수정주가 변경 감지 ({df.index.max().date()} 종가 "
                      f"{old_c:,.0f} → {new_c:,.0f}) → 가격 전체 재수신")
                return conf, added, live, None
    conf, live = _split_confirmed(new, cutoff)
    added = 0
    if not df.empty and not conf.empty:
        conf = conf[conf.index > df.index.max()]
    if not conf.empty:
        df = _merge(df, conf)
        save_price(ticker, df)
        added = len(conf)
    return df, added, live, None


# ─────────────────────────────────────────────
# 수급: Naver Finance (KRX 로그인이 없을 때의 대안, 기관계·외국인 수량)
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
        new_cols = []
        for lv0, lv1 in zip(t.columns.get_level_values(0), t.columns.get_level_values(1)):
            if lv0 in ("기관", "외국인") and lv1 == "순매매량":
                new_cols.append(lv0)
            else:
                new_cols.append(lv1)
        t.columns = new_cols
    else:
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
    # 그날 표시된 종가·거래량 (수정 전 값) → 수정계수 계산용
    for src, dst in (("종가", RAW_CLOSE), ("거래량", RAW_VOL)):
        if src in t.columns:
            out[dst] = pd.to_numeric(t[src].astype(str).str.replace(",", ""), errors="coerce")
    return out


def _frgn_total_pages(ticker: str) -> int:
    """frgn.nhn 마지막 페이지 번호 조회"""
    try:
        r = _requests.get(
            f"https://finance.naver.com/item/frgn.nhn?code={ticker}&page=1",
            headers=_NAV_HDR, timeout=10)
        m = re.search(r"href=['\"][^'\"]*page=(\d+)[^'\"]*['\"][^>]*>맨뒤", r.text)
        if m:
            return int(m.group(1))
        nums = re.findall(r"page=(\d+)", r.text)
        return max(int(n) for n in nums) if nums else 1
    except Exception:
        pass
    return 1


def fetch_investor_naver_pages(ticker: str, pages: list[int]) -> pd.DataFrame:
    """지정 페이지 목록 병렬 수집 → 합쳐서 반환 (컬럼: 기관계, 외국인)"""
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
    df_all = df_all[~df_all.index.duplicated(keep="last")]
    df_all.index.name = "date"
    return _normalize_inv_columns(df_all)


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


def naver_supply_history(ticker: str, start: date, end: date, emit=None,
                         pct: tuple[int, int] = (30, 97)) -> pd.DataFrame:
    """Naver frgn 으로 [start, end] 수급 (페이지당 20거래일)"""
    total_pages = _frgn_total_pages(ticker)
    need = math.ceil(len(pd.bdate_range(start, now_kst().date())) / 20) + 1
    last_page = max(1, min(total_pages, need))
    BATCH = 20
    batches = [list(range(i, min(i + BATCH, last_page + 1))) for i in range(1, last_page + 1, BATCH)]
    frames = []
    for bi, batch in enumerate(batches):
        if emit:
            emit(f"  페이지 {batch[0]}~{batch[-1]} / {last_page} 수집 중...",
                 pct[0] + (pct[1] - pct[0]) * bi // len(batches))
        df = fetch_investor_naver_pages(ticker, batch)
        if not df.empty:
            frames.append(df)
    if not frames:
        return pd.DataFrame()
    df = _merge(pd.DataFrame(), pd.concat(frames))
    return df[(df.index >= pd.Timestamp(start)) & (df.index <= pd.Timestamp(end))]


def naver_supply_range(ticker: str, start: date, end: date) -> pd.DataFrame:
    """증분용: [start, end] 가 들어 있을 페이지만 (최대 10페이지 ≒ 200거래일)"""
    today_dt = pd.Timestamp(now_kst().date())
    pages = _estimate_pages_for_dates(list(pd.bdate_range(start, end)), today_dt)[:10]
    if not pages:
        return pd.DataFrame()
    df = fetch_investor_naver_pages(ticker, pages)
    if df.empty:
        return df
    return df[(df.index >= pd.Timestamp(start)) & (df.index <= pd.Timestamp(end))]


# ─────────────────────────────────────────────
# 수급: KRX (12개 투자주체, 수량 + 금액)
# ─────────────────────────────────────────────
def krx_supply_history(ticker: str, start: date, end: date, emit=None,
                       pct: tuple[int, int] = (30, 97)) -> dict[str, pd.DataFrame]:
    """[start, end] KRX 수급을 2년 단위로 받는다 (최신 → 과거, 상장 이전 구간에서 중단).
    반환 {'volume': 수량 + 원종가, 'value': 금액}.
    수량 실패는 예외. 금액·원종가 실패는 경고만 하고 빠진다."""
    emit = emit or (lambda *a, **k: None)
    isin = krx.get_isin(ticker, isin_hint(ticker))
    lo, hi = pct
    out: dict[str, pd.DataFrame] = {}
    # 진행률: 수량을 받은 뒤에는 실제 구간 수를 알 수 있다
    n_total = [krx.chunk_count(start, end) * 3]
    step = [0]

    def tick():
        step[0] += 1
        return lo + (hi - lo) * min(step[0], n_total[0]) // max(1, n_total[0])

    s0 = start
    for measure in ("volume", "value", "price"):
        label = krx.MEASURE_LABEL[measure]
        frames = []
        try:
            for ci, (cs, ce, df) in enumerate(krx.iter_history(ticker, s0, end, measure, isin)):
                if ci == 0 and df.empty and measure == "volume":
                    raise krx.KrxError(
                        f"최근 구간({cs} ~ {ce}) KRX 수급({label})이 비어 있습니다 "
                        "(거래정지·상장폐지 종목이거나 KRX 로그인 세션 문제 — [KRX 계정]에서 연결 테스트)")
                p = tick()
                if df.empty:
                    emit(f"  {label} {cs} ~ {ce}: 자료 없음" + (" (상장·KRX 제공 이전) → 중단" if cs > s0 else ""), p)
                else:
                    frames.append(df)
                    emit(f"  {label} {cs} ~ {ce}: {len(df):,}거래일", p)
        except krx.KrxError as e:
            if measure == "volume":
                raise
            what = "금액 수급" if measure == "value" else "원주가(수정계수용)"
            emit(f"⚠️ {what} 실패: {e} (다시 다운로드하면 보충됩니다)")
            continue
        df = _merge(pd.DataFrame(), pd.concat(frames)) if frames else krx.empty_frame(
            krx.PRICE_COLS if measure == "price" else None)
        df = df[(df.index >= pd.Timestamp(s0)) & (df.index <= pd.Timestamp(end))]
        if measure == "volume":
            out["volume"] = df
            # 금액·원주가는 수량이 있는 첫날부터만 받는다
            if not df.empty:
                s0 = max(s0, df.index.min().date())
                n_total[0] = step[0] + krx.chunk_count(s0, end) * 2
        elif measure == "value":
            if not df.empty:
                out["value"] = df
        else:
            out["volume"] = attach_raw_close(out["volume"], df)
    return out


def attach_raw_close(vol: pd.DataFrame, price: pd.DataFrame) -> pd.DataFrame:
    """KRX 원주가 시세의 종가·거래량을 수량 파일의 원종가·원거래량 컬럼으로 붙인다"""
    vol = vol.copy()
    for src, dst in (("종가", RAW_CLOSE), ("거래량", RAW_VOL)):
        raw = price[src] if not price.empty and src in price.columns else pd.Series(dtype="float64")
        vol[dst] = raw.reindex(vol.index)
    return vol


def fetch_raw_close(ticker: str, start: date, end: date, isin: str | None) -> pd.DataFrame:
    """증분용 KRX 원주가 시세 (실패해도 수급 저장은 계속)"""
    try:
        if (end - start).days >= krx.CHUNK_DAYS:
            return krx.fetch_history(ticker, start, end, "price", isin)
        return krx.fetch_range(ticker, start, end, "price", isin)
    except krx.KrxError as e:
        print(f"[{ticker}] KRX 원주가 조회 실패 (수정계수는 앞 값 유지): {e}")
        return pd.DataFrame()


def _expected_days(df_p: pd.DataFrame, start: date, end: date) -> pd.DatetimeIndex:
    """가격 데이터 기준 [start, end] 거래일"""
    if df_p.empty or start > end:
        return pd.DatetimeIndex([])
    return df_p.index[(df_p.index >= pd.Timestamp(start)) & (df_p.index <= pd.Timestamp(end))]


def _update_krx_measure(ticker: str, measure: str, cutoff: date, df_p: pd.DataFrame) -> tuple[int, bool]:
    """KRX 수급(수량 또는 금액) 증분. 반환 (추가 거래일 수, 확정일까지 다 받았는지)"""
    load, save = (load_inv, save_inv) if measure == "volume" else (load_invval, save_invval)
    df = load(ticker)
    if df.empty:
        # 금액 파일이 없으면(다운로드 때 금액만 실패 등) 수량 파일 기간 전체를 받는다
        base = load_inv(ticker)
        start = base.index.min().date() if not base.empty else history_start(cutoff)
    else:
        start = last_date(df) + timedelta(days=1)
    if start > cutoff:
        return 0, True
    isin = krx.get_isin(ticker, isin_hint(ticker))
    if (cutoff - start).days >= krx.CHUNK_DAYS:
        new = krx.fetch_history(ticker, start, cutoff, measure, isin)
    else:
        new = krx.fetch_range(ticker, start, cutoff, measure, isin)
    new = new[(new.index >= pd.Timestamp(start)) & (new.index <= pd.Timestamp(cutoff))]
    if not new.empty and measure == "volume" and RAW_CLOSE in df.columns:
        new = attach_raw_close(new, fetch_raw_close(ticker, new.index.min().date(), cutoff, isin))
    if not new.empty:
        save(ticker, _merge(df, new))
    expected = _expected_days(df_p, start, cutoff)
    if len(expected) == 0:
        # 가격도 모르면 평일 기준으로만 판단 (휴장일이면 다음 업데이트에서 정상 처리)
        expected = pd.bdate_range(start, cutoff) if df_p.empty else expected
    complete = len(expected) == 0 or (not new.empty and new.index.max() >= expected.max())
    return len(new), complete


def update_supply(ticker: str, cutoff: date, df_p: pd.DataFrame) -> tuple[str, int, bool]:
    """저장된 수급의 증분 업데이트 (잠금은 호출 측). 반환 (메시지, 추가 거래일 수, 성공 여부)"""
    df_inv = load_inv(ticker)
    if df_inv.empty:
        return "수급 파일 없음 ([전체 이력 다운로드] 필요)", 0, False
    ld = last_date(df_inv)

    if is_krx_schema(df_inv):
        if not ensure_krx():
            gap = len(_expected_days(df_p, ld + timedelta(days=1), cutoff))
            if gap == 0 and ld >= cutoff:
                return "최신 상태", 0, True
            return (f"KRX 로그인 필요 — 수급 미갱신 ({gap}거래일 대기)" if gap
                    else "KRX 로그인 필요 — 수급 미갱신"), 0, False
        added, ok, notes = 0, True, []
        for measure in ("volume", "value"):
            label = krx.MEASURE_LABEL[measure]
            try:
                n, complete = _update_krx_measure(ticker, measure, cutoff, df_p)
            except krx.KrxError as e:
                ok = False
                notes.append(f"{label} 실패: {e}")
                continue
            if measure == "volume":
                added = n
            if not complete:
                ok = False
                notes.append(f"{label}: KRX 가 {cutoff} 까지 아직 제공하지 않음")
        total = len(load_inv(ticker))
        base = f"{added}일 추가 (KRX 12개 주체, 총 {total:,}거래일)" if added else "최신 상태"
        return base + (" · " + " · ".join(notes) if notes else ""), added, ok

    # Naver 2개 주체로 저장된 종목
    if ensure_krx():
        # KRX 로그인 상태면 12개 주체로 전환: 전체 이력을 다시 받는다
        try:
            res = krx_supply_history(ticker, history_start(cutoff), cutoff)
        except krx.KrxError as e:
            return f"KRX 12개 주체 전환 실패: {e}", 0, False
        vol = res["volume"]
        save_inv(ticker, vol)
        if "value" in res:
            save_invval(ticker, res["value"])
        _record_download(ticker, "krx")
        added = int((vol.index > pd.Timestamp(ld)).sum())
        return f"KRX 12개 주체로 전환: {len(vol):,}거래일 ({added}일 신규)", added, True

    if ld >= cutoff:
        return "최신 상태 (Naver 기관·외국인)", 0, True
    start = ld + timedelta(days=1)
    expected = _expected_days(df_p, start, cutoff)
    try:
        new = naver_supply_range(ticker, start, cutoff)
    except Exception as e:
        return f"Naver 수급 조회 실패: {e}", 0, False
    if not new.empty:
        new = new[[c for c in new.columns if c in df_inv.columns or c in AUX_COLS]]
        save_inv(ticker, _merge(df_inv, new))
    complete = len(expected) == 0 or (not new.empty and new.index.max() >= expected.max())
    msg = f"{len(new)}일 추가 (Naver 기관·외국인)" if len(new) else "추가 없음 (Naver)"
    if not complete:
        msg += f" · {cutoff} 까지 아직 제공되지 않음"
    return msg, len(new), complete


def update_ticker(ticker: str, lock_timeout: float = 0.0) -> tuple[str, int, bool]:
    """한 종목: 가격 + 수급 증분. (메시지, 추가된 거래일 수, 성공 여부) 반환"""
    lock = ticker_lock(ticker)
    got = lock.acquire(timeout=lock_timeout) if lock_timeout > 0 else lock.acquire(blocking=False)
    if not got:
        return f"[{ticker}] 다른 작업(다운로드/조회 갱신) 진행 중 → 이번에는 건너뜀", 0, True
    try:
        if not inv_path(ticker).exists():
            return f"[{ticker}] 수급 파일 없음", 0, False
        cutoff = confirmed_date()
        df_p, _, _, p_err = update_price(ticker, cutoff)
        msg, added, ok = update_supply(ticker, cutoff, df_p)
        if p_err:
            msg += f" · {p_err}"
        return f"[{ticker}] {msg}", added, ok
    finally:
        lock.release()


# ─────────────────────────────────────────────
# 전체 이력 다운로드
# ─────────────────────────────────────────────
def _sse(msg: str, pct: int = -1, done: bool = False) -> str:
    payload = {"msg": msg, "done": done}
    if pct >= 0:
        payload["pct"] = pct
    return f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"


def _record_download(ticker: str, source: str):
    set_supply_meta(ticker, history="all" if HISTORY_YEARS == 0 else HISTORY_YEARS,
                    source=source, downloaded=now_kst().isoformat(timespec="seconds"))


def run_full_download(ticker: str, emit) -> bool:
    """상장일(또는 최근 N년)부터 가격 + 수급 다운로드. emit(msg, pct=-1, done=False) 로 진행 상황을 알린다.
    이미 받은 종목이면 전체를 다시 받아 교체한다 (기간 보충·수정계수·12개 주체 전환 겸용)."""
    lock = ticker_lock(ticker)
    if not lock.acquire(timeout=2):
        emit("⏳ 이 종목은 업데이트/다운로드가 진행 중입니다. 잠시 후 다시 시도하세요.", done=True)
        return False
    try:
        cutoff = confirmed_date()
        start = history_start(cutoff)
        emit(f"📥 {ticker} {history_label()} 다운로드 시작 (확정일 {cutoff}까지)", 2)

        # 1. 가격 (Naver 수정주가, 요청 1번) — 상장일을 여기서 알 수 있다
        emit("📥 가격(OHLCV, 수정주가) 다운로드 중 (Naver)...", 5)
        try:
            new_p = fetch_ohlcv_naver(ticker, start, cutoff)
        except Exception as e:
            emit(f"❌ 가격 조회 실패 (인터넷 연결 확인): {e}", done=True)
            return False
        if new_p.empty:
            emit("❌ 가격 데이터가 없습니다 (종목코드 확인)", done=True)
            return False
        # 수정주가는 액면분할 등이 생기면 과거 값이 바뀌므로 합치지 않고 통째로 교체
        save_price(ticker, new_p)
        price_rebased.pop(ticker, None)
        first = new_p.index[0].date()
        emit(f"✅ 가격 {len(new_p):,}거래일 저장 ({first} ~ {new_p.index[-1].date()})", 20)
        s_start = max(start, first)

        # 2. 수급
        old_inv = load_inv(ticker)
        if ensure_krx():
            emit("📥 KRX 투자자별 순매수 (12개 주체 · 수량+금액) + 원주가(수정계수용) 다운로드 "
                 "— 2년 단위, 요청 간 1초...", 22)
            try:
                res = krx_supply_history(ticker, s_start, cutoff, emit, (24, 97))
            except krx.KrxError as e:
                emit(f"❌ KRX 수급 실패: {e}" + (" (기존 저장 데이터는 그대로 둠)" if not old_inv.empty else ""),
                     done=True)
                return False
            vol = res["volume"]
            save_inv(ticker, vol)
            if "value" in res:
                save_invval(ticker, res["value"])
            _record_download(ticker, "krx")
            kinds = "수량+금액" if "value" in res else "수량 (금액은 다음 업데이트 때)"
            raw_ok = vol[RAW_CLOSE].notna().mean() if RAW_CLOSE in vol.columns and len(vol) else 0
            emit(f"✅ 수급 {len(vol):,}거래일 저장 ({vol.index[0].date()} ~ {vol.index[-1].date()}, "
                 f"12개 주체, {kinds}, 수정계수 {'O' if raw_ok > 0.99 else f'{raw_ok:.0%}'})", 98)
        elif is_krx_schema(old_inv):
            emit("⚠️ KRX 로그인이 되어 있지 않아 수급은 다시 받지 않았습니다 "
                 "(저장된 12개 주체 데이터 유지). 상단 [🔑 KRX 계정]에서 로그인하세요.", 98)
        else:
            emit("📥 수급 다운로드 중 (Naver: 기관계·외국인 2개 주체 — KRX 로그인 시 12개 주체)...", 22)
            df_n = naver_supply_history(ticker, s_start, cutoff, emit, (24, 97))
            if df_n.empty:
                emit("⚠️ 수급 데이터를 받지 못했습니다 (가격만 저장됨)", done=True)
                return False
            save_inv(ticker, df_n)
            invval_path(ticker).unlink(missing_ok=True)
            _record_download(ticker, "naver")
            emit(f"✅ 수급 {len(df_n):,}거래일 저장 ({df_n.index[0].date()} ~ {df_n.index[-1].date()}, "
                 "Naver 기관계·외국인)", 98)

        emit("🎉 다운로드 완료 — 이후에는 앱을 켤 때 마지막 저장일 이후만 받습니다", 100, done=True)
        return True
    except Exception as e:
        emit(f"❌ 오류: {e}", done=True)
        return False
    finally:
        lock.release()


def do_full_download(ticker: str):
    """제너레이터 버전 (CLI·테스트용)"""
    q: queue.Queue = queue.Queue()
    t = threading.Thread(target=lambda: (run_full_download(
        ticker, lambda m, pct=-1, done=False: q.put(_sse(m, pct, done))), q.put(None)), daemon=True)
    t.start()
    while True:
        msg = q.get()
        if msg is None:
            return
        yield msg


# ─────────────────────────────────────────────
# 전체 종목 수급 업데이트
# ─────────────────────────────────────────────
def saved_tickers() -> list[str]:
    return sorted(p.name[: -len("_inv.parquet")] for p in DATA_DIR.glob("*_inv.parquet"))


def do_server_update_all(tickers: list[str] | None = None, stats: dict | None = None):
    """SSE 제너레이터: 저장된 모든 종목(또는 지정 종목) 증분 업데이트.
    stats 를 넘기면 total/ok/fail/added 집계를 채운다."""
    if stats is None:
        stats = {}
    if tickers is None:
        tickers = saved_tickers()
    stats.update(total=len(tickers), ok=0, fail=0, added=0)
    if not tickers:
        yield _sse("업데이트할 종목 없음", done=True)
        return

    total = len(tickers)
    cutoff = confirmed_date()
    krx_ok = ensure_krx()
    yield _sse(f"수급 업데이트 시작: {total}개 종목 (확정일 {cutoff}까지, "
               f"KRX {'로그인됨' if krx_ok else '미로그인 → Naver 종목만 갱신'})", 0)

    for i, ticker in enumerate(tickers):
        pct = int((i / total) * 100)
        try:
            msg, added, ok = update_ticker(ticker, lock_timeout=5)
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
    """투자주체별 매집고점·현재보유·분산비율·평균단가·주가선도비중 (수량 기준)"""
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
    # 주가선도비중: 기관계는 세부 기관의 합이므로 세부 기관이 있으면 분모에서 뺀다 (이중 집계 방지)
    has_detail = any(c in inv_cols for c in INSTITUTION_COLS)
    base_cols = [c for c in inv_cols if not (has_detail and c == "기관계")]
    pos_total = sum(max(0, summary[c]["current_hold"]) for c in base_cols)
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
            results.append({"ticker": item["short_code"], "name": item["codeName"], "market": _market_of(item)})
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
def search(q: str = Query(..., min_length=1, max_length=50)):
    if ticker_cache:
        results = search_names(q)
        if results:
            return results
    else:
        rebuild_cache_if_empty()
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

    ticker_list = [norm_ticker(t) for t in tickers.split(",") if t.strip()] if tickers else None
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
        t = p.name[: -len("_inv.parquet")]
        try:
            idx = pd.read_parquet(p, columns=[]).index
            samples[t] = str(pd.to_datetime(idx).max().date()) if len(idx) else None
        except Exception as e:
            samples[t] = f"오류: {e}"
    return {
        "data_dir": str(DATA_DIR),
        "data_dir_env": os.environ.get("DATA_DIR"),
        "inv_files": len(inv_files),
        "price_files": len(price_files),
        "update_secret_set": bool(UPDATE_SECRET),
        "update_state": {k: v for k, v in _update_state.items() if k != "log"},
        "krx_logged_in": krx.is_logged_in(),
        "confirmed_date": str(confirmed_date()),
        "server_time_kst": now_kst().isoformat(),
        "inv_last_dates_sample": samples,
    }


@app.get("/api/download/status/{ticker}")
def download_status(ticker: str):
    """로컬 캐시 상태 조회"""
    ticker = norm_ticker(ticker)
    p = load_price(ticker)
    i = load_inv(ticker)
    v = load_invval(ticker)
    reason = upgrade_reason(ticker, i)
    return {
        "has_price": not p.empty,
        "price_rows": len(p),
        "price_start": str(p.index[0].date()) if not p.empty else None,
        "price_end": str(p.index[-1].date()) if not p.empty else None,
        "has_inv": not i.empty,
        "inv_rows": len(i),
        "inv_start": str(i.index[0].date()) if not i.empty else None,
        "inv_end": str(i.index[-1].date()) if not i.empty else None,
        "inv_cols": [c for c in i.columns if c not in AUX_COLS] if not i.empty else [],
        "source": inv_source(i),
        "has_value": not v.empty,
        "has_raw_close": RAW_CLOSE in i.columns,
        "history": supply_meta(ticker).get("history"),
        "upgrade": reason,
        # 로컬 모드: 조회 전에 자동으로 받을지 (미저장 종목 / 보충이 필요하고 가능한 종목)
        "auto_download": LOCAL_MODE and (i.empty or bool(reason and (krx.is_logged_in() or inv_source(i) == "naver"))),
    }


@app.get("/api/download/{ticker}")
async def download_stock(ticker: str):
    """SSE 스트리밍으로 전체 이력 다운로드. 브라우저를 닫아도 다운로드는 끝까지 진행된다."""
    ticker = norm_ticker(ticker)
    q: queue.Queue = queue.Queue()

    def emit(msg, pct=-1, done=False):
        q.put(_sse(msg, pct, done))

    def job():
        try:
            run_full_download(ticker, emit)
        finally:
            q.put(None)

    threading.Thread(target=job, daemon=True).start()

    async def async_generate():
        loop = asyncio.get_event_loop()
        while True:
            msg = await loop.run_in_executor(None, q.get)
            if msg is None:
                break
            yield msg

    return StreamingResponse(async_generate(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


def fetch_preview_supply(ticker: str, cutoff: date) -> tuple[pd.DataFrame, pd.DataFrame, str | None]:
    """다운로드하지 않은 종목의 미리보기 수급 (저장하지 않음).
    KRX 로그인 시 최근 1년 12개 주체, 아니면 Naver 최근 40거래일."""
    start = cutoff - timedelta(days=365)
    if ensure_krx(wait_boot=30):
        try:
            isin = krx.get_isin(ticker, isin_hint(ticker))
            vol = krx.fetch_range(ticker, start, cutoff, "volume", isin, retry=False)
            if not vol.empty:
                try:
                    val = krx.fetch_range(ticker, start, cutoff, "value", isin, retry=False)
                except krx.KrxError:
                    val = pd.DataFrame()
                return vol, val, "krx-preview"
        except krx.KrxError as e:
            print(f"[{ticker}] KRX 미리보기 실패 → Naver: {e}")
    try:
        df = fetch_investor_naver_pages(ticker, [1, 2])
        if not df.empty:
            df = df[(df.index >= pd.Timestamp(start)) & (df.index <= pd.Timestamp(cutoff))]
            if not df.empty:
                return df, pd.DataFrame(), "naver-preview"
    except Exception as e:
        print(f"[{ticker}] Naver 수급 실패: {e}")
    return pd.DataFrame(), pd.DataFrame(), None


def build_stock_payload(ticker: str) -> str:
    name = (ticker_cache.get(ticker) or {}).get("name") or ticker
    cutoff = confirmed_date()
    notices = []

    # ── 가격 + (저장 종목이면) 수급 증분 업데이트
    #    다운로드·전체 업데이트가 이 종목을 쓰는 중이면 기다리지 않고 저장된 데이터만 보여준다
    lock = ticker_lock(ticker)
    got = lock.acquire(blocking=False)
    live = pd.DataFrame()
    try:
        df_price = load_price(ticker)
        cached = not df_price.empty
        if got:
            df_price, _, live, p_err = update_price(ticker, cutoff, df_price)
            if p_err:
                notices.append(f"{p_err} (저장된 데이터 표시)" if cached else p_err)
            if inv_path(ticker).exists():
                s_msg, _, s_ok = update_supply(ticker, cutoff, df_price)
                if not s_ok:
                    notices.append(s_msg)
        else:
            notices.append("이 종목은 다운로드/업데이트가 진행 중입니다 (저장된 데이터 표시)")
    finally:
        if got:
            lock.release()
    if df_price.empty:
        hint = f" ({notices[0]})" if notices else ""
        raise ValueError(f"종목 데이터 없음: {ticker}{hint}")
    if price_rebased.pop(ticker, None):
        notices.append("액면분할 등으로 과거 수정주가가 바뀌어 가격 이력을 다시 받았습니다")

    # ── 수급
    df_vol = load_inv(ticker)
    df_val = load_invval(ticker) if is_krx_schema(df_vol) else pd.DataFrame()
    saved = not df_vol.empty
    # 서버 모드는 [다시 다운로드] 버튼으로만 받으므로 보충 안내를 하지 않는다
    upgrade = upgrade_reason(ticker, df_vol) if saved and LOCAL_MODE else None
    if saved:
        source = inv_source(df_vol)
    else:
        df_vol, df_val, source = fetch_preview_supply(ticker, cutoff)
    inv_cols = [c for c in INV_ORDER if c in df_vol.columns]
    inv_cols += [c for c in df_vol.columns if c not in inv_cols and c != "전체" and c not in AUX_COLS
                 and pd.api.types.is_numeric_dtype(df_vol[c])]

    # ── 병합 (장중 미확정 가격 행은 화면 표시용으로만 붙인다)
    full = _merge(df_price, live) if not live.empty else df_price.copy()
    full["등락률"] = (full["종가"].pct_change() * 100).round(2)
    first = df_vol.index.min() if inv_cols else pd.Timestamp(history_start(cutoff))
    df = full[full.index >= first].copy()
    if df.empty:
        df = full.copy()

    supply = {}
    has_value = False
    adjusted, adj_events = False, []
    if inv_cols:
        df = df.join(df_vol[inv_cols], how="left")
        # ── 액면분할·병합·무상증자 등: 과거 수량을 현재 주식 기준으로 환산 (금액은 그대로)
        if RAW_CLOSE in df_vol.columns and df_vol[RAW_CLOSE].notna().any():
            f, adj_events = adjust_factors(full["종가"], df_vol[RAW_CLOSE])
            f = f.reindex(df.index).fillna(1.0)
            for col in inv_cols:
                df[col] = (df[col] / f).round()
            if RAW_VOL in df_vol.columns:
                rv = df_vol[RAW_VOL].reindex(df.index)
                df["거래량"] = (rv / f).round().where(rv.notna(), df["거래량"])
            adjusted = True
        for col in inv_cols:
            df[f"누적_{col}"] = df[col].fillna(0).cumsum()
        val_cols = [c for c in inv_cols if c in df_val.columns] if not df_val.empty else []
        if val_cols:
            has_value = True
            df = df.join(df_val[val_cols].add_prefix("금액_"), how="left")
            for col in val_cols:
                df[f"누적금액_{col}"] = df[f"금액_{col}"].fillna(0).cumsum()
        supply = calc_supply_analysis(df, inv_cols)
        for col in inv_cols:
            df[f"분산비율_{col}"] = supply["dist_series"][col]

    df = df.replace([np.inf, -np.inf], 0).fillna(0)
    # 정수 값 컬럼은 정수로 보낸다 (긴 이력 응답에서 '.0' 만 수 MB)
    for col in df.columns:
        if col != "등락률" and not col.startswith("분산비율_"):
            df[col] = df[col].round().astype("int64")
    df.index = df.index.strftime("%Y-%m-%d")
    df.index.name = "date"
    # 열 이름을 행마다 반복하지 않도록 columns + data(2차원 배열)로 보낸다 → 화면에서 행 객체로 변환
    table_json = df.reset_index().to_json(orient="split", index=False, force_ascii=False, double_precision=2)

    meta = {
        "ticker": ticker,
        "name": name,
        "market": (ticker_cache.get(ticker) or {}).get("market", ""),
        "inv_cols": inv_cols,
        "supply_summary": supply.get("summary", {}),
        "cached": cached,
        "saved": saved,                 # 수급이 내 PC 에 저장된(다운로드한) 종목인지
        "source": source,               # krx / naver / krx-preview / naver-preview / None
        "has_value": has_value,         # 금액(원) 수급 포함 여부
        "unit": "주",
        "live_date": str(live.index.max().date()) if not live.empty else None,
        "confirmed_date": str(cutoff),
        "history_years": HISTORY_YEARS,     # 0 = 상장 이후 전체
        "adjusted": adjusted,               # 수정계수(액면분할 등) 적용 여부
        "adj_events": adj_events,           # [{date, ratio}] ratio: 이전 1주 → 현재 ratio주
        "upgrade": upgrade,                 # 다시 받아야 하는 이유 (없으면 null)
        "notices": notices,
        "table": None,
    }
    head = json.dumps(meta, ensure_ascii=False)
    assert head.endswith('"table": null}')
    return head[: -len("null}")] + table_json + "}"


@app.get("/api/stock/{ticker}")
async def get_stock(ticker: str):
    ticker = norm_ticker(ticker)
    try:
        loop = asyncio.get_event_loop()
        body = await loop.run_in_executor(pool, build_stock_payload, ticker)
        return Response(content=body, media_type="application/json")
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
_auto_state = {"next_try": 0.0}
_auto_wake = threading.Event()


def _wake_auto_update():
    """KRX 로그인 직후 등: 재시도 대기를 풀고 즉시 다시 확인"""
    _auto_state["next_try"] = 0.0
    _auto_wake.set()


def _auto_update_loop():
    """로컬 모드 자동 업데이트: 앱 실행 시 + 실행 중 매일 장 마감 후."""
    if not AUTO_UPDATE:
        return
    time.sleep(5)  # 서버 기동 직후 첫 화면 로딩과 겹치지 않게
    _krx_boot_done.wait(90)  # 저장된 KRX 계정 로그인이 끝난 뒤 시작
    while True:
        try:
            if time.time() >= _auto_state["next_try"] and not _update_state["running"] and auto_update_due():
                print("[Auto] 수급 업데이트 시작 (마지막 저장일 이후만)")
                if _start_update(None, trigger="auto"):
                    _auto_state["next_try"] = time.time() + _AUTO_RETRY_SEC
        except Exception as e:
            print(f"[Auto] 오류: {e}")
        _auto_wake.wait(_AUTO_CHECK_SEC)
        _auto_wake.clear()


def _require_local():
    if not LOCAL_MODE:
        raise HTTPException(status_code=404, detail="Not Found")


def _require_local_post(x_local_app: str | None):
    _require_local()
    # 사용자 정의 헤더를 요구해 다른 웹페이지가 보내는 단순 POST(CSRF)를 차단한다
    if x_local_app != "1":
        raise HTTPException(status_code=403, detail="Forbidden")


@app.get("/api/config")
def get_config():
    return {
        "local": LOCAL_MODE,
        "auto_update": LOCAL_MODE and AUTO_UPDATE,
        "auto_update_time": AUTO_UPDATE_TIME,
        "krx_enabled": krx.is_logged_in(),
        "history_years": HISTORY_YEARS,
        "confirmed_date": str(confirmed_date()),
        "data_dir": str(DATA_DIR) if LOCAL_MODE else None,
    }


def _last_date_str(df: pd.DataFrame) -> str | None:
    return None if df.empty else str(df.index.max().date())


@app.get("/api/local/tickers")
def local_tickers():
    """로컬에 저장된 종목 목록 (가격/수급 마지막 날짜)"""
    _require_local()
    out = []
    for p in sorted(DATA_DIR.glob("*_price.parquet")):
        t = p.name[: -len("_price.parquet")]
        try:
            df_p, df_i = load_price(t), load_inv(t)
            has_val = invval_path(t).exists()
        except Exception as e:
            print(f"[Local] {t} 파일 읽기 실패: {e}")
            continue
        out.append({
            "ticker": t,
            "name": (ticker_cache.get(t) or {}).get("name", ""),
            "market": (ticker_cache.get(t) or {}).get("market", ""),
            "price_end": _last_date_str(df_p),
            "inv_start": None if df_i.empty else str(df_i.index.min().date()),
            "inv_end": _last_date_str(df_i),
            "inv_cols": len([c for c in df_i.columns if c not in AUX_COLS]),
            "source": inv_source(df_i),
            "has_value": has_val,
            "upgrade": upgrade_reason(t, df_i),
        })
    return out


@app.post("/api/local/update")
def local_update(tickers: str = Query(None), x_local_app: str | None = Header(None)):
    """수급 일괄 업데이트 시작 (진행 상황은 /api/local/update/status 폴링)"""
    _require_local_post(x_local_app)
    ticker_list = [norm_ticker(t) for t in tickers.split(",") if t.strip()] if tickers else None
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
        "confirmed_date": str(confirmed_date()),
    }


# ─────────────────────────────────────────────
# 로컬 모드 전용: KRX 계정 (화면에서 로그인/저장 — exe 사용자는 파일을 고칠 필요 없음)
# ─────────────────────────────────────────────
class KrxLoginReq(BaseModel):
    id: str = ""
    pw: str = ""
    save: bool = True


class KrxLogoutReq(BaseModel):
    forget: bool = False


def _ini_value_ok(v: str) -> bool:
    """settings.ini(ConfigParser, ';'/'#' 줄 끝 주석)에 그대로 저장·복원 가능한 값인지"""
    return (v == v.strip() and "\n" not in v and "\r" not in v
            and not re.search(r"\s[;#]", v))


def _update_ini(path: Path, section: str, values: dict[str, str]):
    """주석을 보존하며 [section] 의 key = value 를 바꾸거나 추가한다."""
    lines: list[str] = []
    if path.exists():
        raw = path.read_bytes()
        for enc in ("utf-8-sig", "cp949"):
            try:
                lines = raw.decode(enc).splitlines()
                break
            except UnicodeDecodeError:
                continue
    out, done, in_sec, found = [], set(), False, False

    def flush_missing():
        for k, v in values.items():
            if k not in done:
                out.append(f"{k} = {v}")
                done.add(k)

    for line in lines:
        s = line.strip()
        if s.startswith("[") and s.endswith("]"):
            if in_sec:
                flush_missing()
            in_sec = s[1:-1].strip().lower() == section.lower()
            found = found or in_sec
            out.append(line)
            continue
        if in_sec:
            m = re.match(r"\s*([A-Za-z_][A-Za-z0-9_]*)\s*[=:]", line)
            if m and m.group(1).lower() in values:
                k = m.group(1).lower()
                if k not in done:
                    out.append(f"{k} = {values[k]}")
                    done.add(k)
                continue
        out.append(line)
    if in_sec:
        flush_missing()
    if not found:
        out += ["", f"[{section}]"]
        flush_missing()
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text("\n".join(out) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def _ini_has_krx() -> bool:
    if not SETTINGS_FILE or not SETTINGS_FILE.exists():
        return False
    try:
        text = SETTINGS_FILE.read_bytes().decode("utf-8-sig", errors="replace")
    except Exception:
        return False
    m = re.search(r"(?ims)^\[krx\](.*?)(?=^\[|\Z)", text)
    return bool(m and re.search(r"(?im)^\s*id\s*[=:]\s*\S", m.group(1))
                and re.search(r"(?im)^\s*pw\s*[=:]\s*\S", m.group(1)))


@app.get("/api/krx/status")
def krx_status():
    st = krx.state
    base = {"logged_in": krx.is_logged_in()}
    if not LOCAL_MODE:
        return base
    return {
        **base,
        "configured": bool(_krx_creds["id"]),
        "user": st.get("user") or _krx_creds["id"],
        "saved": _ini_has_krx(),
        "login_pending": not _krx_boot_done.is_set(),
        "auth_failed": bool(st.get("auth_failed")),
        "last_ok": st.get("last_ok"),
        "last_error": st.get("last_error"),
        "requests": st.get("requests", 0),
        "settings_file": str(SETTINGS_FILE) if SETTINGS_FILE else None,
    }


@app.post("/api/krx/login")
def krx_login(req: KrxLoginReq, x_local_app: str | None = Header(None)):
    _require_local_post(x_local_app)
    uid, pw = req.id.strip(), req.pw
    if not uid or not pw:
        raise HTTPException(status_code=400, detail="아이디와 비밀번호를 입력하세요")
    ok, msg = krx.login(uid, pw)
    if not ok:
        return {"ok": False, "message": msg}
    _krx_creds["id"], _krx_creds["pw"] = uid, pw
    note = ""
    if req.save:
        if not SETTINGS_FILE:
            note = " · 설정 파일 위치를 몰라 저장하지 못했습니다 (다음 실행 때 다시 로그인)"
        elif not (_ini_value_ok(uid) and _ini_value_ok(pw)):
            note = " · 비밀번호에 '공백+; 또는 #' 이 있어 settings.ini 에 저장할 수 없습니다 (다음 실행 때 다시 로그인)"
        else:
            try:
                _update_ini(SETTINGS_FILE, "krx", {"id": uid, "pw": pw})
                note = " · settings.ini 에 저장됨 (다음 실행부터 자동 로그인)"
            except Exception as e:
                note = f" · 저장 실패: {e}"
    rebuild_cache_if_empty(force=True)
    # 로그인 전에 밀린 종목(KRX 대기)과 Naver 로 받은 종목(12개 주체 전환)을 바로 처리한다
    if saved_tickers() and _start_update(None, trigger="login"):
        note += " · 저장 종목 업데이트 시작"
    else:
        _wake_auto_update()
    return {"ok": True, "message": msg + note}


@app.post("/api/krx/logout")
def krx_logout(req: KrxLogoutReq, x_local_app: str | None = Header(None)):
    _require_local_post(x_local_app)
    krx.logout()
    _krx_creds["id"] = _krx_creds["pw"] = None
    note = ""
    if req.forget and SETTINGS_FILE and SETTINGS_FILE.exists():
        try:
            _update_ini(SETTINGS_FILE, "krx", {"id": "", "pw": ""})
            note = " · settings.ini 에서 계정 삭제"
        except Exception as e:
            note = f" · settings.ini 수정 실패: {e}"
    return {"ok": True, "message": "로그아웃" + note}


@app.post("/api/krx/test")
def krx_test(x_local_app: str | None = Header(None)):
    _require_local_post(x_local_app)
    if not ensure_krx(wait_boot=30):
        return {"ok": False, "logged_in": False,
                "message": krx.state.get("last_error") or "KRX 로그인이 되어 있지 않습니다"}
    return krx.test_connection()


app.mount("/", StaticFiles(directory=STATIC_DIR, html=True), name="static")
