"""
update_db.py  — 수급 DB 일괄 업데이트 (KRX 로그인 불필요)

사용법:
    python update_db.py              # data/ 폴더 전체 종목 업데이트
    python update_db.py 005930       # 특정 종목만
    python update_db.py --gap-only   # 빈 날짜만 채우기 (최신 추가 제외)
    python update_db.py --rebuild    # 수급 전체 이력을 네이버에서 다시 받아 덮어쓰기

동작:
1. data/*_inv.parquet 스캔
2. 각 종목의 price parquet로 거래일 캘린더 구성
3. inv에 없는 날짜 탐지 (내부 빈 날짜 + 마지막 날 이후)
4. 네이버 증권 모바일 API로 개인·외국인·기관·기타 순매수 수량 수집 (naver_data.py)
5. 업데이트 저장

옛 형식 파일(기관·외국인 2컬럼, 또는 KRX 거래대금 컬럼이 섞인 파일)은 이어 붙이지 않고
자동으로 전체 이력을 다시 받아 4컬럼으로 바꾼다.

서버(main.py)의 /api/admin/update-all 도 같은 update_investor_file() 을 쓴다.
"""

import os
import sys
import time
from datetime import timedelta
from pathlib import Path

import pandas as pd
import requests

from naver_data import (
    NaverFetchError,
    fetch_investor,
    is_final,
    merge_investor,
    needs_rebuild,
    today_kst,
)

# main.py와 동일 규칙: DATA_DIR 환경변수가 있으면 그 경로(영구 볼륨)를 쓴다.
DATA_DIR = Path(os.environ.get("DATA_DIR") or Path(__file__).parent / "data")


def _load_trading_days(price_file: Path) -> pd.DatetimeIndex | None:
    """price parquet에서 거래일 목록 추출"""
    if not price_file.exists():
        return None
    idx = pd.read_parquet(price_file, columns=[]).index
    if len(idx) == 0:
        return None
    return pd.DatetimeIndex(pd.to_datetime(idx).normalize()).sort_values()


def update_investor_file(ticker: str, data_dir: Path | None = None, rebuild: bool = False,
                         gap_only: bool = False,
                         session: requests.Session | None = None) -> tuple[str, int]:
    """한 종목의 수급 parquet 갱신. (메시지, 추가·저장된 행 수) 반환.

    rebuild=True 면 상장일(price 첫날)부터 전체 이력을 다시 받아 파일을 새로 쓴다.
    기존 파일이 옛 형식이면(needs_rebuild) rebuild 를 지정하지 않아도 전체 재수집한다.
    """
    data_dir = Path(data_dir or DATA_DIR)
    inv_file = data_dir / f"{ticker}_inv.parquet"
    trading = _load_trading_days(data_dir / f"{ticker}_price.parquet")
    if trading is None or len(trading) == 0:
        return f"[{ticker}] price 파일 없음, 건너뜀", 0

    session = session or requests.Session()
    today = today_kst()

    reason = "요청" if rebuild else None
    df_inv = pd.DataFrame()
    if not rebuild:
        if not inv_file.exists():
            return f"[{ticker}] inv 파일 없음, 건너뜀 (--rebuild 로 새로 수집 가능)", 0
        df_inv = pd.read_parquet(inv_file)
        reason = needs_rebuild(df_inv) if not df_inv.empty else "빈 파일"

    if reason:
        try:
            new = fetch_investor(ticker, start=trading.min(), end=today, session=session)
        except NaverFetchError as e:
            return f"[{ticker}] 전체 재수집 실패 ({reason}): {e}", 0
        if new.empty:
            return f"[{ticker}] 네이버에 수급 데이터 없음 ({reason})", 0
        new.to_parquet(inv_file)
        return (f"[{ticker}] 전체 재수집({reason}) {len(new)}일 추가 "
                f"({new.index.min().date()}~{new.index.max().date()})"), len(new)

    df_inv.index = pd.to_datetime(df_inv.index).normalize()
    inv_start, inv_end = df_inv.index.min(), df_inv.index.max()
    # inv 데이터가 존재하는 첫 날 이후의 거래일만 대상
    candidates = trading[(trading >= inv_start) & (trading <= today)]
    if gap_only:
        candidates = candidates[candidates <= inv_end]  # 내부 빈 날짜만
    elif inv_end < today:
        # price 파일이 아직 갱신 안 됐어도 최신 영업일을 채울 수 있게 추정 영업일을 더한다
        candidates = candidates.union(pd.bdate_range(inv_end + timedelta(days=1), today))
    if not is_final(today):
        candidates = candidates[candidates < today]  # 당일 잠정치는 저장하지 않는다

    missing = sorted(set(candidates) - set(df_inv.index))
    if not missing:
        return f"[{ticker}] 최신 상태", 0

    try:
        new = fetch_investor(ticker, dates=missing, session=session)
    except NaverFetchError as e:
        return f"[{ticker}] 수집 실패 ({len(missing)}일 누락): {e}", 0
    new = new[new.index.isin(missing)]
    if new.empty:
        return f"[{ticker}] 추가할 수급 없음 (누락 후보 {len(missing)}일은 휴장일이거나 네이버에 데이터 없음)", 0

    merged = merge_investor(df_inv, new)
    merged.to_parquet(inv_file)
    return f"[{ticker}] {len(new)}일 추가 (총 {len(merged)}행)", len(new)


# ─────────────────────────────────────────────
# 메인
# ─────────────────────────────────────────────
def main():
    args = sys.argv[1:]
    gap_only = "--gap-only" in args
    rebuild = "--rebuild" in args
    args = [a for a in args if not a.startswith("--")]

    if args:
        tickers = args
    else:
        # data/ 폴더의 모든 inv parquet
        tickers = sorted(p.stem.replace("_inv", "") for p in DATA_DIR.glob("*_inv.parquet"))

    if not tickers:
        print("업데이트할 종목 없음")
        return

    print(f"대상 종목: {len(tickers)}개 | gap_only={gap_only} | rebuild={rebuild} | 기준일={today_kst().date()}")
    print("=" * 60)

    session = requests.Session()
    added_total = 0
    for ticker in tickers:
        try:
            msg, added = update_investor_file(ticker, rebuild=rebuild, gap_only=gap_only, session=session)
            added_total += added
        except Exception as e:
            msg = f"[{ticker}] 오류: {e}"
        print(msg)
        time.sleep(0.3)  # 서버 부하 방지

    print("=" * 60)
    print(f"완료: {len(tickers)}개 종목 처리, {added_total}일 추가")


if __name__ == "__main__":
    main()
