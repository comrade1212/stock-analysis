"""장중 미확정 행(일봉·수급)이 parquet 에 영구 저장되던 문제의 회귀 테스트.

네트워크 함수(fetch_ohlcv_full_naver, fetch_investor_naver_pages 등)와 시각(now_kst)을
모킹하고, KRX(pykrx)는 차단된 상황(krx_call → None)으로 둔다.
서버 모드(LOCAL_MODE 미설정)와 로컬 모드(LOCAL_MODE=1) 양쪽에서 같은 시나리오를 돌린다.

실행: pip install -r requirements-dev.txt && pytest -q
"""
import importlib
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

KST = timezone(timedelta(hours=9))
TICKER = "005930"
D_PREV = pd.Timestamp("2026-12-08")  # 화
D0 = pd.Timestamp("2026-12-09")      # 수: 이미 확정·저장된 마지막 거래일
D1 = pd.Timestamp("2026-12-10")      # 목: '오늘'
D2 = pd.Timestamp("2026-12-11")      # 금: 다음 거래일

OHLCV_COLS = ["시가", "고가", "저가", "종가", "거래량"]
DETAIL_COLS = ["개인", "외국인", "기관계", "금융투자", "보험", "투신", "사모",
               "은행", "기타금융", "연기금등", "기타법인", "기타외국인"]


def at(day: pd.Timestamp, hh: int, mm: int = 0) -> datetime:
    return datetime(day.year, day.month, day.day, hh, mm, tzinfo=KST)


def ohlcv(close: int, volume: int) -> dict:
    return {"시가": close - 1, "고가": close + 2, "저가": close - 3, "종가": close, "거래량": volume}


class Clock:
    def __init__(self):
        self.now = at(D1, 11)

    def __call__(self) -> datetime:
        return self.now


class FakeNaver:
    """Naver 가 '지금' 돌려줄 일봉/수급. 장중이면 오늘 행은 진행 중인 값이다."""

    def __init__(self):
        self.price: dict[pd.Timestamp, dict] = {}
        self.inv: dict[pd.Timestamp, dict] = {}

    def ohlcv(self, ticker: str) -> pd.DataFrame:
        df = pd.DataFrame.from_dict(self.price, orient="index")[OHLCV_COLS].astype("int64")
        df.index = pd.DatetimeIndex(df.index, name="date")
        return df.sort_index()

    def investor(self, ticker: str, pages: list[int]) -> pd.DataFrame:
        df = pd.DataFrame.from_dict(self.inv, orient="index").astype("int64")
        df.index = pd.DatetimeIndex(df.index, name="date")
        return df.sort_index()


def frame(rows: dict, cols: list[str]) -> pd.DataFrame:
    df = pd.DataFrame.from_dict(rows, orient="index")[cols].astype("int64")
    df.index = pd.DatetimeIndex(df.index, name="date")
    return df.sort_index()


@pytest.fixture(params=["server", "local"])
def env(request, tmp_path, monkeypatch):
    """main / update_db 를 해당 모드의 환경변수로 새로 import 한다."""
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.delenv("CONFIRM_TIME", raising=False)
    if request.param == "local":
        monkeypatch.setenv("LOCAL_MODE", "1")
        monkeypatch.setenv("AUTO_UPDATE", "0")
        monkeypatch.delenv("UPDATE_SECRET", raising=False)
    else:
        monkeypatch.delenv("LOCAL_MODE", raising=False)
        monkeypatch.setenv("UPDATE_SECRET", "test-secret")
    for name in ("main", "update_db"):
        sys.modules.pop(name, None)
    main = importlib.import_module("main")
    assert main.LOCAL_MODE is (request.param == "local")

    clock, feed = Clock(), FakeNaver()
    monkeypatch.setattr(main, "now_kst", clock)
    monkeypatch.setattr(main, "krx_call", lambda fn, timeout_sec=8.0: None)  # KRX 차단/계정 미설정
    monkeypatch.setattr(main, "fetch_ohlcv_full_naver", feed.ohlcv)
    monkeypatch.setattr(main, "fetch_investor_naver_pages", feed.investor)
    monkeypatch.setattr(main.time, "sleep", lambda s: None)  # 일괄 업데이트의 종목 간 대기 생략

    from fastapi.testclient import TestClient
    client = TestClient(main.app)  # with 블록 없이 → lifespan(종목 캐시·자동 업데이트 스레드) 미기동
    yield SimpleNamespace(main=main, clock=clock, feed=feed, client=client,
                          mode=request.param, data_dir=tmp_path)
    for name in ("main", "update_db"):
        sys.modules.pop(name, None)


def seed(env, price: dict, inv: dict, inv_cols=("기관", "외국인")):
    """기존에 저장돼 있던 parquet 를 만든다."""
    frame(price, OHLCV_COLS).to_parquet(env.data_dir / f"{TICKER}_price.parquet")
    frame(inv, list(inv_cols)).to_parquet(env.data_dir / f"{TICKER}_inv.parquet")


def stored(env, kind: str) -> pd.DataFrame:
    return pd.read_parquet(env.data_dir / f"{TICKER}_{kind}.parquet")


def get_rows(env) -> dict[str, dict]:
    r = env.client.get(f"/api/stock/{TICKER}")
    assert r.status_code == 200, r.text
    return {rec["date"]: rec for rec in r.json()["data"]}


def run_batch_update(env) -> str:
    """일괄 수급 업데이트를 모드별 실제 경로(API)로 실행하고 마지막 메시지를 돌려준다."""
    if env.mode == "server":
        r = env.client.get("/api/admin/update-all", headers={"X-Update-Secret": "test-secret"})
        assert r.status_code == 200, r.text
        return r.text.strip().splitlines()[-1]
    r = env.client.post("/api/local/update", headers={"X-Local-App": "1"})
    assert r.status_code == 200 and r.json()["started"], r.text
    for _ in range(200):
        st = env.client.get("/api/local/update/status").json()
        if not st["running"]:
            return st["log"][-1]
        time.sleep(0.05)
    raise AssertionError("로컬 업데이트가 끝나지 않음")


# ─────────────────────────────────────────────
# /api/stock/{ticker} 조회 시 증분 업데이트
# ─────────────────────────────────────────────
def test_intraday_view_then_after_close_view_replaces_today_row(env):
    """완료 기준: 장중 조회 → 장 마감 후 재조회 시 당일 행이 확정값으로 바뀐다."""
    seed(env,
         price={D_PREV: ohlcv(100, 1000), D0: ohlcv(110, 2000)},
         inv={D_PREV: {"기관": 5, "외국인": -5}, D0: {"기관": 7, "외국인": -7}})
    env.feed.price = {D_PREV: ohlcv(100, 1000), D0: ohlcv(110, 2000)}
    env.feed.inv = {D_PREV: {"기관": 5, "외국인": -5}, D0: {"기관": 7, "외국인": -7}}

    # 11:00 장중: 오늘 행은 진행 중인 잠정치
    env.clock.now = at(D1, 11)
    env.feed.price[D1] = ohlcv(120, 300)
    env.feed.inv[D1] = {"기관": 1, "외국인": 2}
    rows = get_rows(env)
    assert rows["2026-12-10"]["종가"] == 120          # 화면에는 장중 값 표시
    assert rows["2026-12-10"]["기관"] == 1
    assert stored(env, "price").index.max() == D0     # 잠정치는 저장하지 않는다
    assert stored(env, "inv").index.max() == D0

    # 14:00 장중 재조회: 저장된 마지막 날짜가 어제라 다시 받아 최신 장중 값이 보인다
    env.clock.now = at(D1, 14)
    env.feed.price[D1] = ohlcv(118, 900)
    env.feed.inv[D1] = {"기관": 3, "외국인": 4}
    rows = get_rows(env)
    assert rows["2026-12-10"]["종가"] == 118
    assert rows["2026-12-10"]["외국인"] == 4
    assert stored(env, "price").index.max() == D0

    # 19:00 장 마감 후: 확정값으로 바뀌고 저장된다
    env.clock.now = at(D1, 19)
    env.feed.price[D1] = ohlcv(125, 5000)
    env.feed.inv[D1] = {"기관": 300, "외국인": -50}
    rows = get_rows(env)
    assert rows["2026-12-10"]["종가"] == 125
    assert rows["2026-12-10"]["거래량"] == 5000
    assert rows["2026-12-10"]["등락률"] == round((125 / 110 - 1) * 100, 2)
    assert rows["2026-12-10"]["기관"] == 300
    p, i = stored(env, "price"), stored(env, "inv")
    assert p.loc[D1, "종가"] == 125 and p.loc[D1, "거래량"] == 5000
    assert i.loc[D1, "기관"] == 300 and i.loc[D1, "외국인"] == -50

    # 같은 날 다시 조회하면 확정 행이 있으므로 네트워크 조회 없이 저장값을 쓴다
    env.feed.price[D1] = ohlcv(999, 9)
    rows = get_rows(env)
    assert rows["2026-12-10"]["종가"] == 125


def test_legacy_provisional_row_is_replaced_on_next_view(env):
    """이전 버전이 장중에 저장해 둔 잠정치(마지막 행)도 다음 조회에서 확정값으로 교체된다."""
    seed(env,
         price={D0: ohlcv(110, 2000), D1: ohlcv(120, 300)},          # D1 = 장중 잠정치
         inv={D0: {"기관": 7, "외국인": -7}, D1: {"기관": 1, "외국인": 2}})
    env.feed.price = {D0: ohlcv(110, 2000), D1: ohlcv(125, 5000), D2: ohlcv(130, 100)}
    env.feed.inv = {D0: {"기관": 7, "외국인": -7}, D1: {"기관": 300, "외국인": -50},
                    D2: {"기관": 9, "외국인": 9}}

    env.clock.now = at(D2, 10)  # 다음 날 장중
    rows = get_rows(env)
    assert rows["2026-12-10"]["종가"] == 125 and rows["2026-12-10"]["기관"] == 300
    assert rows["2026-12-11"]["종가"] == 130  # 오늘 장중 값은 화면에만
    p, i = stored(env, "price"), stored(env, "inv")
    assert p.index.max() == D1 and p.loc[D1, "종가"] == 125 and p.loc[D1, "거래량"] == 5000
    assert i.index.max() == D1 and i.loc[D1, "기관"] == 300


def test_same_day_legacy_provisional_row_is_not_kept(env):
    """이전 버전이 오늘 장중에 저장한 행이 있어도, 확정 시각 전이면 다시 받고 파일에서는 뺀다."""
    seed(env,
         price={D0: ohlcv(110, 2000), D1: ohlcv(120, 300)},
         inv={D0: {"기관": 7, "외국인": -7}, D1: {"기관": 1, "외국인": 2}})
    env.feed.price = {D0: ohlcv(110, 2000), D1: ohlcv(121, 700)}
    env.feed.inv = {D0: {"기관": 7, "외국인": -7}, D1: {"기관": 4, "외국인": 5}}

    env.clock.now = at(D1, 13)
    rows = get_rows(env)
    assert rows["2026-12-10"]["종가"] == 121 and rows["2026-12-10"]["기관"] == 4
    assert stored(env, "price").index.max() == D0
    assert stored(env, "inv").index.max() == D0


def test_krx_path_also_refetches_last_stored_day(env, monkeypatch):
    """KRX(pykrx)가 응답하는 환경에서도 마지막 저장일부터(포함) 받아 교체한다."""
    seed(env,
         price={D0: ohlcv(110, 2000), D1: ohlcv(120, 300)},  # D1 = 이전 버전이 저장한 잠정치
         inv={D0: {"기관": 7, "외국인": -7}, D1: {"기관": 1, "외국인": 2}})
    requested = []

    def fake_pykrx(ticker, from_date, to_date):
        requested.append(from_date)
        df = frame({D1: ohlcv(125, 5000), D2: ohlcv(130, 100)}, OHLCV_COLS)
        df.index.name = "날짜"
        return df[df.index >= pd.Timestamp(from_date)]

    monkeypatch.setattr(env.main, "krx_call", lambda fn, timeout_sec=8.0: fn())
    monkeypatch.setattr(env.main, "fetch_ohlcv_pykrx", fake_pykrx)
    monkeypatch.setattr(env.main.stock, "get_market_trading_value_by_date",
                        lambda *a, **k: pd.DataFrame())
    monkeypatch.setattr(env.main.stock, "get_market_ticker_name", lambda t: "테스트")
    env.feed.inv = {D1: {"기관": 300, "외국인": -50}, D2: {"기관": 9, "외국인": 9}}

    env.clock.now = at(D2, 10)
    rows = get_rows(env)
    assert requested == ["20261210"]
    assert rows["2026-12-10"]["종가"] == 125 and rows["2026-12-11"]["종가"] == 130
    p = stored(env, "price")
    assert p.index.max() == D1 and p.loc[D1, "거래량"] == 5000
    assert p["거래량"].dtype == "int64"


def test_full_download_during_market_hours_skips_today_row(env):
    env.feed.price = {D0: ohlcv(110, 2000), D1: ohlcv(120, 300)}
    env.feed.inv = {D0: {"기관": 7, "외국인": -7}, D1: {"기관": 1, "외국인": 2}}
    env.main._frgn_total_pages = lambda ticker: 1
    env.clock.now = at(D1, 11)
    r = env.client.get(f"/api/download/{TICKER}")
    assert r.status_code == 200 and "전체 다운로드 완료" in r.text
    assert stored(env, "price").index.max() == D0
    assert stored(env, "inv").index.max() == D0


# ─────────────────────────────────────────────
# 일괄 수급 업데이트 (서버: /api/admin/update-all, 로컬: /api/local/update)
# ─────────────────────────────────────────────
def test_batch_update_stores_today_only_after_confirm_time(env):
    seed(env,
         price={D_PREV: ohlcv(100, 1000), D0: ohlcv(110, 2000)},
         inv={D_PREV: {"기관": 5, "외국인": -5}, D0: {"기관": 7, "외국인": -7}})
    env.feed.inv = {D_PREV: {"기관": 5, "외국인": -5}, D0: {"기관": 7, "외국인": -7},
                    D1: {"기관": 1, "외국인": 2}}

    env.clock.now = at(D1, 11)  # 장중에 수동 업데이트
    last = run_batch_update(env)
    assert "0일 추가" in last
    assert stored(env, "inv").index.max() == D0

    env.clock.now = at(D1, 18, 40)  # 장 마감 후 (cron/자동 업데이트 시각)
    env.feed.inv[D1] = {"기관": 300, "외국인": -50}
    last = run_batch_update(env)
    assert "1일 추가" in last
    i = stored(env, "inv")
    assert i.index.max() == D1 and i.loc[D1, "기관"] == 300 and i.loc[D1, "외국인"] == -50


def test_batch_update_refreshes_last_row_and_keeps_krx_detail_columns(env):
    """이전에 잠정치로 저장된 마지막 행을 다시 받아 교체하되, Naver 2컬럼으로 다시 받아도
    기존 KRX 세부 주체 컬럼 값은 0 으로 덮어쓰지 않는다."""
    detail_d0 = {c: i + 1 for i, c in enumerate(DETAIL_COLS)}
    detail_d0.update({"기관계": 11, "외국인": 22})  # 장중 잠정치
    seed(env,
         price={D0: ohlcv(110, 2000)},
         inv={D_PREV: {c: 1 for c in DETAIL_COLS}, D0: detail_d0},
         inv_cols=DETAIL_COLS)
    env.feed.inv = {D0: {"기관": 700, "외국인": -70}, D1: {"기관": 300, "외국인": -50}}

    env.clock.now = at(D1, 19)
    last = run_batch_update(env)
    assert "1일 추가" in last
    i = stored(env, "inv")
    assert list(i.columns) == DETAIL_COLS                       # 컬럼이 쪼개지지 않는다
    assert i.loc[D0, "기관계"] == 700 and i.loc[D0, "외국인"] == -70  # 확정치로 교체
    assert i.loc[D0, "개인"] == detail_d0["개인"]                 # 세부 주체 값은 유지
    assert i.loc[D0, "연기금등"] == detail_d0["연기금등"]
    assert i.loc[D1, "기관계"] == 300 and i.loc[D1, "개인"] == 0
    assert all(pd.api.types.is_integer_dtype(t) for t in i.dtypes)


# ─────────────────────────────────────────────
# update_db.py (로컬 일괄 업데이트 스크립트)
# ─────────────────────────────────────────────
def test_update_db_script(env, monkeypatch):
    import update_db
    seed(env,
         price={D_PREV: ohlcv(100, 1000), D0: ohlcv(110, 2000)},
         inv={D_PREV: {"기관": 5, "외국인": -5}, D0: {"기관": 7, "외국인": -7}})
    feed_inv = {D_PREV: {"기관": 5, "외국인": -5}, D0: {"기관": 8, "외국인": -8},
                D1: {"기관": 1, "외국인": 2}}
    fetched = []

    def fake_pages(ticker, pages, session):
        fetched.append(list(pages))
        df = pd.DataFrame.from_dict(feed_inv, orient="index").astype("int64")
        df.index = pd.DatetimeIndex(df.index, name="date")
        return df.sort_index()

    monkeypatch.setattr(update_db, "fetch_naver_pages", fake_pages)
    monkeypatch.setattr(update_db, "_naver_total_pages", lambda ticker, session: 5)
    monkeypatch.setattr(update_db, "fetch_pykrx_inv", lambda *a, **k: pd.DataFrame())
    monkeypatch.setattr(update_db, "TODAY_DT", D1)

    env.clock.now = at(D1, 11)  # 장중 실행: 오늘은 대상이 아니다
    msg = update_db.update_ticker(TICKER, session=None)
    assert "최신 상태" in msg and not fetched
    assert stored(env, "inv").index.max() == D0

    env.clock.now = at(D1, 19)
    feed_inv[D1] = {"기관": 300, "외국인": -50}
    msg = update_db.update_ticker(TICKER, session=None)
    assert "1일 추가" in msg
    i = stored(env, "inv")
    assert i.loc[D1, "기관"] == 300
    assert i.loc[D0, "기관"] == 8  # 마지막 저장일도 다시 받아 교체


# ─────────────────────────────────────────────
# 판정 규칙 단위 테스트
# ─────────────────────────────────────────────
def test_confirmed_until_boundary(env):
    cu = env.main.confirmed_until
    assert cu(at(D1, 9)) == D0
    assert cu(at(D1, 17, 59)) == D0
    assert cu(at(D1, 18, 0)) == D1
    assert cu(at(D1, 23, 59)) == D1
