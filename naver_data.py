"""
naver_data.py — 로그인 없이 쓰는 네이버 증권 데이터 소스

KRX 정보데이터시스템(data.krx.co.kr)은 회원 로그인 없이는 데이터를 주지 않고,
pykrx 1.2.x 도 KRX_ID / KRX_PW 환경변수를 요구한다. 이 모듈은 로그인이 필요 없는
네이버 증권 엔드포인트만 사용한다.

| 데이터              | 엔드포인트                                                  |
|---------------------|-------------------------------------------------------------|
| 투자자별 순매수(수급) | m.stock.naver.com/api/stock/{code}/trend                    |
| 일봉 OHLCV           | fchart.stock.naver.com/siseJson.nhn                         |
| 종목 검색            | m.stock.naver.com/front-api/search/autoComplete             |
| 종목 기본정보         | m.stock.naver.com/api/stock/{code}/basic                    |

수급 값은 "순매수 수량(주)"이다. (pykrx get_market_trading_value_by_date 는
"거래대금(원)"이었으므로 단위가 다르다.)

기존 finance.naver.com/item/frgn.nhn 페이지는 현재 stock.naver.com 으로 302
리다이렉트되어 HTML 표 스크래핑이 더 이상 동작하지 않는다.
"""
from __future__ import annotations

import concurrent.futures
import re
import time
from datetime import datetime, timedelta, timezone

import pandas as pd
import requests

KST = timezone(timedelta(hours=9))

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
_M_HEADERS = {"User-Agent": USER_AGENT, "Referer": "https://m.stock.naver.com/"}
_FCHART_HEADERS = {"User-Agent": USER_AGENT, "Referer": "https://finance.naver.com/"}

TREND_URL = "https://m.stock.naver.com/api/stock/{ticker}/trend"
BASIC_URL = "https://m.stock.naver.com/api/stock/{ticker}/basic"
SEARCH_URL = "https://m.stock.naver.com/front-api/search/autoComplete"
SISE_URL = "https://fchart.stock.naver.com/siseJson.nhn"

# trend API 의 pageSize 최대값. 초과하면 HTTP 400.
PAGE_SIZE = 60
# 한 번의 요청(60거래일)이 덮는 최소 달력일수는 60/5*7 = 84일. 여유를 두고 80일 간격으로 커서를 둔다.
_CURSOR_STEP = timedelta(days=80)
# 당일 수급은 장중·장 직후에는 잠정치다. 이 시각(KST) 전에는 당일 행을 저장하지 않는다.
FINAL_HOUR_KST = 18

# 저장 컬럼: 개인 · 외국인 · 기관 · 기타
# 기타 = 기타법인 + 기타외국인. 모든 투자주체의 순매수 수량 합은 0이므로
# 기타 = −(개인 + 외국인 + 기관) 으로 정확히 구해진다.
INV_COLS = ["개인", "외국인", "기관", "기타"]
_TREND_FIELDS = {
    "individualPureBuyQuant": "개인",
    "foreignerPureBuyQuant": "외국인",
    "organPureBuyQuant": "기관",
}
# 예전 pykrx(KRX) 수집분에만 있던 세부 컬럼. 값 단위가 거래대금(원)이라 수량과 섞을 수 없다.
KRX_INSTITUTION_COLS = ["금융투자", "보험", "투신", "사모", "은행", "기타금융", "연기금등"]
KRX_OTHER_COLS = ["기타법인", "기타외국인"]


class NaverFetchError(RuntimeError):
    """네트워크 오류 등으로 데이터를 끝까지 받지 못했을 때."""


def now_kst() -> datetime:
    return datetime.now(KST)


def today_kst() -> pd.Timestamp:
    return pd.Timestamp(now_kst().date())


def is_final(day: pd.Timestamp, now: datetime | None = None) -> bool:
    """해당 날짜의 일별 데이터가 확정됐는지 (당일은 FINAL_HOUR_KST 이후에만 확정으로 본다)."""
    now = now or now_kst()
    today = pd.Timestamp(now.date())
    if day < today:
        return True
    return day == today and now.hour >= FINAL_HOUR_KST


def _get_json(session: requests.Session, url: str, params: dict | None = None,
              headers: dict | None = None, retries: int = 3, timeout: float = 15):
    """GET → JSON. 일시 오류(네트워크, 5xx, 429)는 재시도하고, 끝내 실패하면 NaverFetchError."""
    last_err: Exception | None = None
    for attempt in range(retries):
        try:
            r = session.get(url, params=params, headers=headers or _M_HEADERS, timeout=timeout)
        except requests.RequestException as e:
            last_err = e
        else:
            if r.status_code == 429 or r.status_code >= 500:
                last_err = NaverFetchError(f"HTTP {r.status_code}")
            elif r.status_code >= 400:
                # 잘못된 요청(종목코드·파라미터)은 재시도해도 같다
                raise NaverFetchError(f"HTTP {r.status_code}: {url}")
            else:
                try:
                    return r.json()
                except ValueError as e:
                    last_err = e
        if attempt < retries - 1:
            time.sleep(0.5 * (attempt + 1))
    raise NaverFetchError(f"{url} 요청 실패: {last_err}")


def _to_int(series: pd.Series) -> pd.Series:
    s = series.astype(str).str.replace(",", "", regex=False).str.replace("+", "", regex=False)
    return pd.to_numeric(s, errors="coerce").fillna(0).astype("int64")


# ─────────────────────────────────────────────
# 수급 (투자자별 순매수 수량)
# ─────────────────────────────────────────────
def _fetch_trend_page(session: requests.Session, ticker: str, cursor: pd.Timestamp) -> pd.DataFrame:
    """cursor 날짜 '이전' 최대 60거래일 (cursor 당일은 포함하지 않음)."""
    rows = _get_json(session, TREND_URL.format(ticker=ticker),
                     params={"pageSize": PAGE_SIZE, "bizdate": cursor.strftime("%Y%m%d")})
    if not isinstance(rows, list) or not rows:
        return pd.DataFrame(columns=INV_COLS)
    df = pd.DataFrame(rows)
    if "bizdate" not in df.columns:
        return pd.DataFrame(columns=INV_COLS)
    out = pd.DataFrame(index=pd.to_datetime(df["bizdate"], format="%Y%m%d"))
    out.index.name = "date"
    for field, col in _TREND_FIELDS.items():
        out[col] = _to_int(df[field]).values if field in df.columns else 0
    out["기타"] = -(out["개인"] + out["외국인"] + out["기관"])
    return out[INV_COLS]


def _cursors_for(dates: list[pd.Timestamp]) -> list[pd.Timestamp]:
    """필요한 날짜를 모두 덮는 최소한의 커서 목록 (최신 → 과거 순)."""
    remaining = sorted({pd.Timestamp(d).normalize() for d in dates}, reverse=True)
    cursors = []
    while remaining:
        cursor = remaining[0] + timedelta(days=1)
        cursors.append(cursor)
        floor = cursor - _CURSOR_STEP
        remaining = [d for d in remaining if d < floor]
    return cursors


def iter_investor(ticker: str, dates: list[pd.Timestamp], session: requests.Session | None = None,
                  workers: int = 4):
    """dates 를 덮는 수급 데이터를 최신 → 과거 순서로 묶음 단위로 내보낸다.

    yield (DataFrame, 완료한 요청 수, 계획된 요청 수)
    과거로 가다 상장 이전(또는 네이버 보관 범위 밖)에 닿으면 남은 요청은 생략한다.
    """
    session = session or requests.Session()
    cursors = _cursors_for(dates)
    total = len(cursors)
    done = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        for i in range(0, total, workers):
            chunk = cursors[i:i + workers]
            frames = list(ex.map(lambda c: _fetch_trend_page(session, ticker, c), chunk))
            done += len(chunk)
            merged = pd.concat([f for f in frames if not f.empty]) if any(not f.empty for f in frames) \
                else pd.DataFrame(columns=INV_COLS)
            yield merged, done, total
            # 60행보다 적게 왔거나 전부 비었으면 이력의 시작에 도달한 것
            if all(f.empty for f in frames) or any(0 < len(f) < PAGE_SIZE for f in frames):
                return
            time.sleep(0.1)


def fetch_investor(ticker: str, dates: list[pd.Timestamp] | None = None,
                   start=None, end=None, session: requests.Session | None = None,
                   include_provisional: bool = False) -> pd.DataFrame:
    """투자자별 일별 순매수 수량. columns = INV_COLS, index = 날짜.

    dates 를 주면 그 날짜들만, 아니면 [start, end] 구간 (end 기본값: 오늘).
    include_provisional=False 면 아직 확정되지 않은 당일 행은 뺀다.
    """
    wanted = None
    if dates is None:
        end = pd.Timestamp(end).normalize() if end is not None else today_kst()
        start = pd.Timestamp(start).normalize() if start is not None else end - timedelta(days=365)
        dates = list(pd.bdate_range(start, end))
        lo, hi = start, end
    else:
        dates = [pd.Timestamp(d).normalize() for d in dates]
        if not dates:
            return pd.DataFrame(columns=INV_COLS)
        wanted = pd.DatetimeIndex(dates)
        lo = hi = None

    parts = [df for df, _, _ in iter_investor(ticker, dates, session=session) if not df.empty]
    if not parts:
        return pd.DataFrame(columns=INV_COLS)
    df = pd.concat(parts)
    df = df[~df.index.duplicated(keep="first")].sort_index()
    df = df[(df.index >= lo) & (df.index <= hi)] if wanted is None else df[df.index.isin(wanted)]
    if not include_provisional and not is_final(today_kst()):
        df = df[df.index < today_kst()]
    return df[INV_COLS]


def needs_rebuild(df_inv: pd.DataFrame) -> str | None:
    """기존 수급 파일을 이어 붙이면 안 되고 전체 재수집해야 하는 이유. 문제없으면 None.

    - 개인·외국인·기관·기타 중 빠진 컬럼이 있음 (옛 네이버 파일은 기관·외국인 2개뿐):
      새 컬럼만 중간부터 채우면 누적·분산비율이 왜곡된다.
    - 옛 KRX 세부 컬럼이 있음: 그 행들은 거래대금(원)이라 수량(주)과 섞여 있다.
    """
    cols = set(df_inv.columns)
    if cols & set(KRX_INSTITUTION_COLS + KRX_OTHER_COLS + ["기관계"]):
        return "옛 KRX 거래대금 데이터가 섞여 있음"
    missing = [c for c in INV_COLS if c not in cols]
    if missing:
        return f"{'·'.join(missing)} 컬럼 없음"
    return None


def merge_investor(df_old: pd.DataFrame, df_new: pd.DataFrame) -> pd.DataFrame:
    """개인·외국인·기관·기타 4컬럼 수급 테이블에 새 행을 합친다 (같은 날짜는 새 값 우선)."""
    new = df_new[INV_COLS]
    if df_old is None or df_old.empty:
        return new.copy()
    old = df_old[INV_COLS].copy()
    old.index = pd.to_datetime(old.index).normalize()
    merged = pd.concat([old, new])
    return merged[~merged.index.duplicated(keep="last")].sort_index()


# ─────────────────────────────────────────────
# OHLCV
# ─────────────────────────────────────────────
def fetch_ohlcv(ticker: str, start="19900101", end=None,
                session: requests.Session | None = None) -> pd.DataFrame:
    """일봉 시가·고가·저가·종가·거래량. start~end (YYYYMMDD 또는 날짜)."""
    session = session or requests.Session()
    start_s = pd.Timestamp(start).strftime("%Y%m%d")
    end_s = (pd.Timestamp(end) if end is not None else today_kst()).strftime("%Y%m%d")
    last_err: Exception | None = None
    for attempt in range(3):
        try:
            r = session.get(SISE_URL, params={
                "symbol": ticker, "requestType": 1, "startTime": start_s,
                "endTime": end_s, "timeframe": "day"}, headers=_FCHART_HEADERS, timeout=20)
            r.raise_for_status()
            raw = r.text
            break
        except requests.RequestException as e:
            last_err = e
            time.sleep(0.5 * (attempt + 1))
    else:
        raise NaverFetchError(f"OHLCV 요청 실패: {last_err}")

    rows = re.findall(r'\["(\d{8})",\s*(\d+),\s*(\d+),\s*(\d+),\s*(\d+),\s*(\d+)', raw)
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows, columns=["date", "시가", "고가", "저가", "종가", "거래량"])
    df["date"] = pd.to_datetime(df["date"], format="%Y%m%d")
    for col in ["시가", "고가", "저가", "종가", "거래량"]:
        df[col] = pd.to_numeric(df[col])
    return df.set_index("date").sort_index()


# ─────────────────────────────────────────────
# 종목 검색 / 기본정보
# ─────────────────────────────────────────────
def search_stocks(query: str, limit: int = 15) -> list[dict]:
    """국내 종목 검색 (종목명·코드). [{"ticker", "name", "market"}]"""
    data = _get_json(requests.Session(), SEARCH_URL, params={"query": query, "target": "stock"})
    items = (data or {}).get("result", {}).get("items", []) if isinstance(data, dict) else []
    out = []
    for it in items:
        if it.get("nationCode") not in (None, "KOR"):
            continue
        out.append({"ticker": it.get("code"), "name": it.get("name"),
                    "market": it.get("typeCode") or ""})
        if len(out) >= limit:
            break
    return out


def stock_basic(ticker: str) -> dict:
    """{"name", "market"}. 실패하면 빈 dict."""
    try:
        data = _get_json(requests.Session(), BASIC_URL.format(ticker=ticker), retries=2)
    except NaverFetchError:
        return {}
    if not isinstance(data, dict) or not data.get("stockName"):
        return {}
    market = {"0": "KOSPI", "1": "KOSDAQ"}.get(str(data.get("sosok", "")), "")
    return {"name": data["stockName"], "market": market}
