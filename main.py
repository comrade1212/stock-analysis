from pathlib import Path
from fastapi import FastAPI, HTTPException, Query, Header
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware
import pandas as pd
import numpy as np
from datetime import timedelta
import asyncio
import concurrent.futures
import threading
import queue
import json
import os
import time

import naver_data as nd
from naver_data import now_kst
from update_db import update_investor_file

# KRX 정보데이터시스템은 로그인 없이는 데이터를 주지 않으므로(pykrx 1.2.x 도 KRX_ID/KRX_PW 필요)
# 시세·수급·종목검색을 모두 로그인이 필요 없는 네이버 증권에서 받는다. (naver_data.py)

UPDATE_SECRET = os.environ.get("UPDATE_SECRET", "")
# DATA_DIR: 배포 환경에서는 영구 볼륨 경로를 DATA_DIR 환경변수로 주입한다.
# (Railway Volume 마운트 경로 예: /app/data). 미설정 시 로컬 data/ 폴더.
DATA_DIR = Path(os.environ.get("DATA_DIR") or Path(__file__).parent / "data")
DATA_DIR.mkdir(parents=True, exist_ok=True)

# 종목 캐시: 검색·조회 결과로 채운다 (ticker → {name, market})
ticker_cache: dict = {}


app = FastAPI(title="한국 주식 수급분석")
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
    return pd.read_parquet(p) if p.exists() else pd.DataFrame()

def save_price(ticker: str, df: pd.DataFrame):
    df.to_parquet(price_path(ticker))

def save_inv(ticker: str, df: pd.DataFrame):
    df.to_parquet(inv_path(ticker))


# ─────────────────────────────────────────────
# 전체 다운로드 (SSE 스트리밍)
# ─────────────────────────────────────────────
def _sse(msg: str, pct: int = -1, done: bool = False) -> str:
    payload = {"msg": msg, "done": done}
    if pct >= 0:
        payload["pct"] = pct
    return f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"


def do_full_download(ticker: str):
    """제너레이터: SSE 메시지를 yield 하며 전체 이력 다운로드"""
    # ── 1. OHLCV (Naver siseJson, 한 번에)
    yield _sse("📥 OHLCV 전체 이력 다운로드 중...", 5)
    try:
        df_price = nd.fetch_ohlcv(ticker)
        if df_price.empty:
            yield _sse("⚠️ OHLCV 데이터를 가져오지 못했습니다.", done=True)
            return
        save_price(ticker, df_price)
        yield _sse(f"✅ OHLCV {len(df_price):,}행 저장 완료 (시작: {df_price.index[0].date()})", 30)
    except Exception as e:
        yield _sse(f"❌ OHLCV 오류: {e}", done=True)
        return

    # ── 2. 수급 (네이버 모바일 API, 개인·외국인·기관·기타, 로그인 불필요)
    yield _sse("📥 수급 데이터 다운로드 중 (개인·외국인·기관·기타)...", 35)
    try:
        today = pd.Timestamp(now_kst().date())
        dates = list(pd.bdate_range(df_price.index[0], today))
        parts = []
        for df_part, done_n, total_n in nd.iter_investor(ticker, dates):
            if not df_part.empty:
                parts.append(df_part)
                oldest = df_part.index.min().date()
                yield _sse(f"  {oldest} 까지 수집 ({done_n}/{total_n} 요청)",
                           35 + int(done_n / max(total_n, 1) * 58))
        if parts:
            df_inv = pd.concat(parts)
            df_inv = df_inv[~df_inv.index.duplicated(keep="first")].sort_index()
            df_inv = df_inv[df_inv.index >= df_price.index[0]]
            if not nd.is_final(today):
                df_inv = df_inv[df_inv.index < today]  # 당일 잠정치 제외
            save_inv(ticker, df_inv[nd.INV_COLS])
            yield _sse(f"✅ 수급 {len(df_inv):,}행 저장 완료 "
                       f"({df_inv.index.min().date()}~, {' · '.join(nd.INV_COLS)})", 95)
        else:
            yield _sse("⚠️ 수급 데이터를 가져오지 못했습니다.", 95)
    except Exception as e:
        yield _sse(f"⚠️ 수급 오류: {e}", 95)

    yield _sse("🎉 전체 다운로드 완료!", 100, done=True)


# ─────────────────────────────────────────────
# 서버 수급 업데이트
# ─────────────────────────────────────────────
def do_server_update_all(tickers: list[str] | None = None, rebuild: bool = False):
    """SSE 제너레이터: 모든 종목(또는 지정 종목) 서버 업데이트.
    rebuild=True 면 전체 이력을 다시 받는다. 옛 형식 파일은 지정하지 않아도 자동 재수집된다."""
    if tickers is None:
        tickers = sorted(
            p.stem.replace("_inv", "")
            for p in DATA_DIR.glob("*_inv.parquet")
        )
    if not tickers:
        yield _sse("업데이트할 종목 없음", done=True)
        return

    total = len(tickers)
    yield _sse(f"서버 수급 업데이트 시작: {total}개 종목{' (전체 재수집)' if rebuild else ''}", 0)

    added_total = 0
    for i, ticker in enumerate(tickers):
        pct = int((i / total) * 100)
        try:
            msg, added = update_investor_file(ticker, data_dir=DATA_DIR, rebuild=rebuild)
            added_total += added
            yield _sse(msg, pct)
        except Exception as e:
            yield _sse(f"[{ticker}] 오류: {e}", pct)
        time.sleep(0.2)

    yield _sse(f"완료: {total}개 종목, {added_total}일 추가", 100, done=True)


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
# API 엔드포인트
# ─────────────────────────────────────────────
@app.get("/api/cache-status")
def cache_status():
    # 종목 목록을 미리 받지 않으므로 항상 ready. (워크플로의 서버 기동 확인에도 쓰인다)
    return {"ready": True, "count": len(ticker_cache)}


@app.get("/api/search")
def search(q: str = Query(..., min_length=1)):
    try:
        results = nd.search_stocks(q.strip(), limit=15)
    except nd.NaverFetchError as e:
        raise HTTPException(status_code=502, detail=f"종목 검색 실패: {e}")
    for r in results:
        ticker_cache[r["ticker"]] = {"name": r["name"], "market": r["market"]}
    return results


# 업데이트 진행 상태 (중복 실행 방지 + 상태 조회용)
_update_state = {"running": False, "started_at": None, "started_ts": 0.0,
                 "finished_at": None, "last_message": None}
_update_lock = threading.Lock()
# running 이 이 시간보다 오래 유지되면 죽은 실행으로 보고 새 실행을 허용한다
_UPDATE_STALE_SEC = 2 * 60 * 60


def _run_update_thread(ticker_list, q: queue.Queue, rebuild: bool = False):
    """백그라운드 스레드에서 전체 업데이트 실행.
    클라이언트(cron)가 연결을 끊어도 업데이트는 끝까지 진행된다."""
    try:
        for msg in do_server_update_all(ticker_list, rebuild=rebuild):
            _update_state["last_message"] = msg
            q.put(msg)
    except Exception as e:
        q.put(_sse(f"업데이트 스레드 오류: {e}", done=True))
    finally:
        _update_state["running"] = False
        _update_state["finished_at"] = now_kst().isoformat()
        q.put(None)


@app.get("/api/admin/update-all")
async def admin_update_all(
    tickers: str = Query(None, description="쉼표 구분 종목코드. 없으면 전체"),
    rebuild: bool = Query(False, description="true 면 수급 전체 이력을 다시 받는다"),
    x_update_secret: str | None = Header(None),
):
    """서버에서 수급 업데이트 (SSE 스트리밍, 백그라운드 실행).
    X-Update-Secret 헤더가 UPDATE_SECRET 환경변수와 일치해야 한다.
    """
    if not UPDATE_SECRET:
        raise HTTPException(
            status_code=503,
            detail="UPDATE_SECRET 환경변수가 설정되지 않았습니다. Railway 대시보드에서 설정하세요.")
    if x_update_secret != UPDATE_SECRET:
        raise HTTPException(status_code=401, detail="Unauthorized")

    with _update_lock:
        if _update_state["running"]:
            # 워커가 죽어 running 이 남아버린 경우까지 영구히 막지는 않는다.
            started_ts = _update_state.get("started_ts") or 0
            if time.time() - started_ts < _UPDATE_STALE_SEC:
                raise HTTPException(status_code=409, detail="이미 업데이트가 진행 중입니다")
        _update_state["running"] = True
        _update_state["started_at"] = now_kst().isoformat()
        _update_state["started_ts"] = time.time()
        _update_state["finished_at"] = None

    ticker_list = [t.strip() for t in tickers.split(",")] if tickers else None
    q: queue.Queue = queue.Queue()
    try:
        threading.Thread(target=_run_update_thread, args=(ticker_list, q, rebuild), daemon=True).start()
    except Exception as e:
        # 스레드 기동 실패 시 running 을 되돌리지 않으면 이후 모든 요청이 409로 영구히 막힌다
        with _update_lock:
            _update_state["running"] = False
            _update_state["finished_at"] = now_kst().isoformat()
        raise HTTPException(status_code=500, detail=f"업데이트 스레드 기동 실패: {e}")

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
    if UPDATE_SECRET and x_update_secret != UPDATE_SECRET:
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
        "update_state": _update_state,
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
    def fetch():
        today = pd.Timestamp(now_kst().date())

        # 종목명·시장: 검색 캐시 → 네이버 기본정보
        info = ticker_cache.get(ticker) or nd.stock_basic(ticker)
        if info:
            ticker_cache[ticker] = info
        name = info.get("name") or ticker

        # ── OHLCV 로드/업데이트
        df_price = load_price(ticker)
        if df_price.empty:
            # 캐시 없음: 상장일~현재 전체 이력 (요청 1번)
            df_price = nd.fetch_ohlcv(ticker)
            if df_price.empty:
                raise ValueError(f"종목 데이터 없음: {ticker}")
            save_price(ticker, df_price)
            cached = False
        else:
            cached = True
            # 마지막 저장일부터 다시 받는다. 장중에 저장된 미완성 일봉도 최신 값으로 덮어쓴다.
            last = pd.Timestamp(df_price.index.max()).normalize()
            try:
                new_p = nd.fetch_ohlcv(ticker, start=last, end=today)
            except nd.NaverFetchError as e:
                print(f"[{ticker}] OHLCV 갱신 실패, 저장본 사용: {e}")
                new_p = pd.DataFrame()
            if not new_p.empty:
                df_price = pd.concat([df_price, new_p])
                df_price = df_price[~df_price.index.duplicated(keep="last")].sort_index()
                save_price(ticker, df_price)

        # ── 수급 데이터 로드/업데이트 (개인·외국인·기관·기타)
        if inv_path(ticker).exists():
            # 누락일 추가. 옛 형식 파일이면 전체 이력을 다시 받아 4컬럼으로 바꾼다.
            msg, _ = update_investor_file(ticker, data_dir=DATA_DIR)
            if "최신 상태" not in msg:
                print(msg)
            df_inv = load_inv(ticker)
        else:
            # 파일 없음: 최근 1년만 실시간 조회 (저장하지 않음. 전체 이력은 '전체 다운로드')
            try:
                df_inv = nd.fetch_investor(ticker, start=today - timedelta(days=365), end=today)
            except nd.NaverFetchError as e:
                print(f"[{ticker}] 수급 조회 실패: {e}")
                df_inv = pd.DataFrame()
        inv_cols = list(df_inv.columns) if not df_inv.empty else []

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
            "market": info.get("market", ""),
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


app.mount("/", StaticFiles(directory="static", html=True), name="static")
