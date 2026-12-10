"""
krx_source.py — KRX 정보데이터시스템 수집
  - '투자자별 거래실적(개별종목) 일별추이 상세' (MDCSTAT02303): 투자주체별 순매수
  - '개별종목 시세 추이' (MDCSTAT01701): 원주가·수정주가 시세 + 상장주식수 (액면분할 등 수정계수 계산용)

- 투자주체 11개(금융투자·보험·투신·사모·은행·기타금융·연기금·기타법인·개인·외국인·기타외국인)
  + 기관계(기관 7개 합계) = 12개 컬럼
- 순매수 수량(주)과 금액(원)을 각각 요청한다 (KRX 화면의 '거래량' / '거래대금')
- pykrx 1.2+ 부터 KRX 데이터 조회에 로그인이 필요하다 → pykrx 의 로그인 세션을 그대로 쓴다
- KRX 는 한 번에 최대 2년(730일)까지만 응답 → 2년 단위로 나눠 최신→과거 순으로 요청하고
  상장 이전 구간(빈 응답)에 도달하면 멈춘다

pykrx 의 내부 클래스(website.krx.market.core)를 쓰므로 requirements.txt 에서 버전을 고정한다.
"""
from __future__ import annotations

import os
import threading
import time
from datetime import date, datetime, timedelta, timezone

import pandas as pd
import requests

INSTITUTION_COLS = ["금융투자", "보험", "투신", "사모", "은행", "기타금융", "연기금"]
INVESTOR_COLS = ["개인", "외국인", "기관계"] + INSTITUTION_COLS + ["기타법인", "기타외국인"]

# KRX 응답 필드 → 투자주체 (pykrx wrap.get_market_trading_value_and_volume_on_ticker_by_date 와 동일한 순서)
_FIELD_MAP = {
    "TRDVAL1": "금융투자", "TRDVAL2": "보험", "TRDVAL3": "투신", "TRDVAL4": "사모",
    "TRDVAL5": "은행", "TRDVAL6": "기타금융", "TRDVAL7": "연기금", "TRDVAL8": "기타법인",
    "TRDVAL9": "개인", "TRDVAL10": "외국인", "TRDVAL11": "기타외국인",
}
MEASURES = {"volume": 1, "value": 2}          # 1: 거래량(주) / 2: 거래대금(원)
MEASURE_LABEL = {"volume": "수량", "value": "금액", "price": "시세(원주가)", "price_adj": "시세(수정주가)"}

# 개별종목 시세 응답 필드 (pykrx wrap.get_market_ohlcv_by_date 와 같은 필드)
PRICE_FIELDS = {"TDD_OPNPRC": "시가", "TDD_HGPRC": "고가", "TDD_LWPRC": "저가", "TDD_CLSPRC": "종가",
                "ACC_TRDVOL": "거래량", "LIST_SHRS": "상장주식수"}
PRICE_COLS = list(PRICE_FIELDS.values())

CHUNK_DAYS = 730            # KRX 1회 조회 최대 기간
MIN_INTERVAL_SEC = 1.0      # 요청 간 최소 간격 (KRX 부하/차단 방지, pykrx 기본값과 동일)
REQUEST_TIMEOUT_SEC = 30    # pykrx 는 타임아웃 없이 요청하므로 전역 기본값을 건다
RETRY_WAITS = (3, 8)        # 실패 시 재시도 대기 (초)


class KrxError(Exception):
    """KRX 조회 실패 (사용자에게 그대로 보여줄 메시지)"""


# ─────────────────────────────────────────────
# requests 기본 타임아웃 (pykrx 내부 요청이 무한 대기하지 않게)
# ─────────────────────────────────────────────
def _install_default_timeout(seconds: float):
    orig = requests.Session.request
    if getattr(orig, "_has_default_timeout", False):
        return

    def request(self, method, url, **kwargs):
        if kwargs.get("timeout") is None:
            kwargs["timeout"] = seconds
        return orig(self, method, url, **kwargs)

    request._has_default_timeout = True
    requests.Session.request = request


_install_default_timeout(REQUEST_TIMEOUT_SEC)


# ─────────────────────────────────────────────
# 요청 직렬화 + 간격 유지
# ─────────────────────────────────────────────
_lock = threading.RLock()
_last_request = 0.0
state = {"user": None, "last_ok": None, "last_error": None, "requests": 0, "auth_failed": False}


def _throttle():
    global _last_request
    wait = MIN_INTERVAL_SEC - (time.time() - _last_request)
    if wait > 0:
        time.sleep(wait)
    _last_request = time.time()
    state["requests"] += 1


# ─────────────────────────────────────────────
# 로그인
# ─────────────────────────────────────────────
def is_logged_in() -> bool:
    """네트워크 요청 없이 현재 로그인 세션 보유 여부만 확인"""
    from pykrx.website.comm import auth
    s = auth._auth_session
    return bool(s is not None and getattr(s, "is_authenticated", False))


def has_credentials() -> bool:
    return bool(os.environ.get("KRX_ID") and os.environ.get("KRX_PW"))


def _reset_ticker_table():
    """pykrx 종목표(ISIN 조회용)는 싱글턴이라 로그인 전에 실패한 결과가 남는다 → 초기화"""
    try:
        from pykrx.website.krx.market.ticker import StockTicker
        StockTicker._instance = None
    except Exception:
        pass


def login(user_id: str, password: str) -> tuple[bool, str]:
    """KRX 로그인. 성공 시 환경변수에도 넣어 pykrx 의 1시간 자동 재로그인이 동작하게 한다.
    실패해도 기존 세션은 건드리지 않는다. 아이디/비밀번호 오류는 state['auth_failed'] 로 표시해
    호출 측이 같은 계정으로 반복 시도하지 않게 한다 (반복 실패 시 KRX 계정이 잠길 수 있음)."""
    from pykrx.website.comm import auth
    if not (user_id and password):
        return False, "아이디와 비밀번호를 입력하세요"
    with _lock:
        try:
            sess = auth.build_krx_session(user_id, password)
        except requests.RequestException as e:
            state["last_error"] = f"KRX 접속 실패: {e}"
            return False, state["last_error"]
        except Exception as e:  # pykrx 내부 예외
            state["last_error"] = f"KRX 로그인 오류: {e}"
            return False, state["last_error"]
        if sess is None:
            state["auth_failed"] = True
            state["last_error"] = ("KRX 로그인 실패: 아이디/비밀번호를 확인하세요 "
                                   "(비밀번호 변경 안내가 뜨면 data.krx.co.kr 에서 변경)")
            return False, state["last_error"]
        auth.set_auth_session(sess)
        _reset_ticker_table()
    os.environ["KRX_ID"], os.environ["KRX_PW"] = user_id, password
    state["user"] = user_id
    state["auth_failed"] = False
    state["last_error"] = None
    return True, "KRX 로그인 성공"


def logout():
    from pykrx.website.comm import auth
    auth.set_auth_session(None)
    os.environ.pop("KRX_ID", None)
    os.environ.pop("KRX_PW", None)
    state["user"] = None
    _reset_ticker_table()


def _relogin_once() -> bool:
    """세션이 끊긴 것으로 보일 때(다른 곳에서 같은 계정 로그인 등) 한 번 재로그인.
    비밀번호가 틀린 것으로 확인되면 로그아웃해 pykrx 의 자동 재로그인 반복도 멈춘다."""
    uid, pw = os.environ.get("KRX_ID"), os.environ.get("KRX_PW")
    if not (uid and pw):
        return False
    ok, _ = login(uid, pw)
    if not ok and state.get("auth_failed"):
        logout()
    return ok


# ─────────────────────────────────────────────
# ISIN
# ─────────────────────────────────────────────
_isin_cache: dict[str, str] = {}


def guess_isin(ticker: str) -> str | None:
    """보통주 표준 ISIN(KR7 + 단축코드 + 00 + 검증숫자) 계산. 종목표를 못 받을 때의 대안.
    우선주·외국기업 등은 규칙이 달라 틀릴 수 있다 (틀리면 KRX 가 빈 응답을 준다)."""
    if not (len(ticker) == 6 and ticker.isalnum()):
        return None
    body = f"KR7{ticker.upper()}00"
    digits = "".join(str(int(c, 36)) for c in body)
    total = 0
    for i, ch in enumerate(reversed(digits)):
        d = int(ch)
        if i % 2 == 0:
            d *= 2
            d = d - 9 if d > 9 else d
        total += d
    return body + str((10 - total % 10) % 10)


def get_isin(ticker: str, hint: str | None = None) -> str:
    if hint:
        _isin_cache[ticker] = hint
        return hint
    if ticker in _isin_cache:
        return _isin_cache[ticker]
    from pykrx.website.krx.market.ticker import StockTicker
    with _lock:
        _throttle()
        try:
            info = StockTicker().get(ticker)
        except requests.RequestException as e:
            _reset_ticker_table()
            raise KrxError(f"KRX 종목표 조회 실패: {e}")
        except Exception as e:
            _reset_ticker_table()
            raise KrxError(f"KRX 종목표 조회 실패: {e}")
    if info is None:
        listed = getattr(StockTicker(), "listed", None)
        if listed is None or len(listed) == 0:
            _reset_ticker_table()  # 다음 시도에서 다시 받도록
            guess = guess_isin(ticker)
            if guess:
                return guess   # 캐시하지 않음: 다음에 종목표가 받아지면 그 값을 쓴다
            raise KrxError("KRX 종목표를 받지 못했습니다 (KRX 로그인 상태를 확인하세요)")
        raise KrxError(f"KRX 종목표에 {ticker} 가 없습니다")
    if isinstance(info, pd.DataFrame):
        info = info.iloc[0]
    isin = str(info["ISIN"])
    _isin_cache[ticker] = isin
    return isin


# ─────────────────────────────────────────────
# 응답 파싱
# ─────────────────────────────────────────────
def _to_int(series: pd.Series) -> pd.Series:
    s = series.astype(str).str.replace(",", "", regex=False).str.strip()
    s = s.where(~s.isin(["", "-", "None", "nan"]), "0")
    return pd.to_numeric(s, errors="coerce").fillna(0).astype("int64")


def empty_frame(cols: list[str] | None = None) -> pd.DataFrame:
    """빈 결과도 날짜 인덱스를 갖게 한다 (날짜 비교·병합이 그대로 동작하도록)"""
    return pd.DataFrame({c: pd.Series(dtype="int64") for c in (cols or INVESTOR_COLS)},
                        index=pd.DatetimeIndex([], name="date"))


def _cols_for(measure: str) -> list[str]:
    return PRICE_COLS if measure.startswith("price") else INVESTOR_COLS


def parse_price(rows: list) -> pd.DataFrame:
    """KRX 개별종목 시세 output → 날짜 인덱스, PRICE_COLS 컬럼 (종가 0 인 행 제외)"""
    if not rows:
        return empty_frame(PRICE_COLS)
    raw = pd.DataFrame(rows)
    if "TRD_DD" not in raw.columns or "TDD_CLSPRC" not in raw.columns:
        raise KrxError(f"KRX 시세 응답 형식이 바뀌었습니다: {list(raw.columns)[:6]}")
    idx = pd.to_datetime(raw["TRD_DD"].astype(str).str.replace("/", "-"), errors="coerce")
    out = pd.DataFrame({name: (_to_int(raw[k]).values if k in raw.columns else 0)
                        for k, name in PRICE_FIELDS.items()}, index=idx)
    out = out[out.index.notna() & (out["종가"] > 0)].sort_index()
    out.index.name = "date"
    return out[~out.index.duplicated(keep="last")]


def parse_output(rows: list) -> pd.DataFrame:
    """KRX output 행 목록 → 날짜 인덱스, INVESTOR_COLS 컬럼 DataFrame"""
    if not rows:
        return empty_frame()
    raw = pd.DataFrame(rows)
    if "TRD_DD" not in raw.columns:
        raise KrxError(f"KRX 응답에 날짜(TRD_DD)가 없습니다: {list(raw.columns)[:6]}")
    missing = [k for k in _FIELD_MAP if k not in raw.columns]
    if missing:
        raise KrxError(f"KRX 응답 형식이 바뀌었습니다 (없는 필드: {missing})")
    idx = pd.to_datetime(raw["TRD_DD"].astype(str).str.replace("/", "-"), errors="coerce")
    out = pd.DataFrame({name: _to_int(raw[k]).values for k, name in _FIELD_MAP.items()}, index=idx)
    out = out[out.index.notna()]
    out["기관계"] = out[INSTITUTION_COLS].sum(axis=1)
    out = out[INVESTOR_COLS].sort_index()
    out.index.name = "date"
    return out[~out.index.duplicated(keep="last")]


# ─────────────────────────────────────────────
# 조회
# ─────────────────────────────────────────────
def _fetch_once(isin: str, start: date, end: date, measure: str) -> pd.DataFrame:
    """measure: volume / value (투자주체 순매수) · price (원주가 시세) / price_adj (수정주가 시세)"""
    from pykrx.website.krx.market.core import 투자자별_거래실적_개별종목_일별추이_상세 as Detail
    from pykrx.website.krx.market.core import 개별종목시세 as Price
    with _lock:
        _throttle()
        try:
            if measure in MEASURES:
                res = Detail().read(
                    strtDd=start.strftime("%Y%m%d"), endDd=end.strftime("%Y%m%d"),
                    isuCd=isin, inqTpCd=2, trdVolVal=MEASURES[measure], askBid=3, detailView=1,
                )
            else:
                res = Price().read(
                    isuCd=isin, strtDd=start.strftime("%Y%m%d"), endDd=end.strftime("%Y%m%d"),
                    adjStkPrc=2 if measure == "price_adj" else 1,
                )
        except requests.RequestException as e:
            raise KrxError(f"KRX 접속 실패: {e}")
        except ValueError:
            # JSON 이 아닌 응답 (로그인 페이지/차단 안내 등)
            raise KrxError("KRX 응답을 해석할 수 없습니다 (로그인 만료 또는 접속 차단)")
    if not isinstance(res, dict) or "output" not in res:
        raise KrxError(f"KRX 응답 형식 이상: {str(res)[:150]}")
    return parse_price(res["output"]) if measure.startswith("price") else parse_output(res["output"])


def fetch_range(ticker: str, start: date, end: date, measure: str,
                isin: str | None = None, retry: bool = True) -> pd.DataFrame:
    """[start, end] 구간 (730일 이내) 조회. 재시도 + 세션 끊김 시 재로그인."""
    if (end - start).days >= CHUNK_DAYS:
        raise ValueError("fetch_range 는 730일 이내 구간만 받는다 (fetch_history 사용)")
    isin = get_isin(ticker, isin)
    last_err = None
    waits = RETRY_WAITS if retry else ()
    for attempt in range(len(waits) + 1):
        try:
            df = _fetch_once(isin, start, end, measure)
            state["last_ok"] = datetime.now().isoformat(timespec="seconds")
            return df
        except KrxError as e:
            last_err = e
            state["last_error"] = str(e)
            if "로그인" in str(e) and attempt == 0 and retry:
                _relogin_once()
            if attempt < len(waits):
                time.sleep(waits[attempt])
    raise last_err


def iter_history(ticker: str, start: date, end: date, measure: str, isin: str | None = None):
    """[start, end] 를 2년 단위로 최신→과거 순 조회하며 (구간시작, 구간끝, DataFrame) 을 yield.
    빈 구간(상장 이전)을 만나면 그 구간을 yield 한 뒤 중단한다."""
    cur_end = end
    while cur_end >= start:
        cur_start = max(start, cur_end - timedelta(days=CHUNK_DAYS - 1))
        df = fetch_range(ticker, cur_start, cur_end, measure, isin)
        yield cur_start, cur_end, df
        if df.empty:
            return
        cur_end = cur_start - timedelta(days=1)


def chunk_count(start: date, end: date) -> int:
    return max(1, -(-((end - start).days + 1) // CHUNK_DAYS))


def fetch_history(ticker: str, start: date, end: date, measure: str,
                  isin: str | None = None) -> pd.DataFrame:
    """[start, end] 전체 조회 (상장 이전 구간에서 중단). 최신 구간부터 비어 있으면 빈 DataFrame."""
    frames = [df for _, _, df in iter_history(ticker, start, end, measure, isin) if not df.empty]
    if not frames:
        return empty_frame(_cols_for(measure))
    out = pd.concat(frames).sort_index()
    out = out[~out.index.duplicated(keep="last")]
    return out[(out.index >= pd.Timestamp(start)) & (out.index <= pd.Timestamp(end))]


def test_connection(ticker: str = "005930") -> dict:
    """연결 점검: 최근 10일 수량 조회"""
    end = datetime.now(timezone(timedelta(hours=9))).date()
    start = end - timedelta(days=14)
    try:
        df = fetch_range(ticker, start, end, "volume", retry=False)
    except KrxError as e:
        return {"ok": False, "logged_in": is_logged_in(), "message": str(e)}
    if df.empty:
        return {"ok": False, "logged_in": is_logged_in(),
                "message": "KRX 가 빈 응답을 보냈습니다 (로그인 필요 또는 휴장 기간)"}
    return {"ok": True, "logged_in": is_logged_in(), "rows": len(df),
            "last_date": str(df.index.max().date()),
            "message": f"정상: {ticker} 최근 {len(df)}거래일 수신 (마지막 {df.index.max().date()})"}
