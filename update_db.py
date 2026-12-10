"""
update_db.py — 저장된 종목 수급 일괄 업데이트 (명령줄)

사용법:
    python update_db.py                     # 저장된 전체 종목: 마지막 저장일 다음 날 ~ 확정일
    python update_db.py 005930 000660       # 지정 종목만
    python update_db.py --download 005930   # 상장일부터 전체 이력 다운로드 (가격 + 수급)

- 앱(main.py)과 같은 코드로 동작한다 (저장 형식·컬럼·확정일 규칙 동일).
- KRX 12개 투자주체를 받으려면 KRX_ID / KRX_PW 환경변수를 설정한다.
  없으면 Naver 기관계·외국인으로 갱신하며, KRX 로 받은 종목은 갱신하지 않는다.
- 데이터 폴더: DATA_DIR 환경변수 (없으면 ./data)
"""
import json
import sys


def _print(sse: str):
    payload = json.loads(sse[len("data: "):])
    pct = payload.get("pct")
    head = f"[{pct:3d}%] " if isinstance(pct, int) else "       "
    print(head + payload.get("msg", ""), flush=True)


def run(argv: list[str]) -> int:
    import main as app

    if "--gap-only" in argv:
        print("--gap-only 옵션은 없어졌습니다: 업데이트는 항상 마지막 저장일 이후만 받습니다.")
        argv = [a for a in argv if a != "--gap-only"]

    def codes(items):
        out = []
        for t in items:
            try:
                out.append(app.norm_ticker(t))
            except Exception:
                print(f"종목코드 형식 오류: {t}")
                sys.exit(2)
        return out

    if argv and argv[0] == "--download":
        ok = True
        for t in codes(argv[1:]):
            for msg in app.do_full_download(t):
                _print(msg)
            ok = ok and app.inv_path(t).exists()
        return 0 if ok else 1

    stats: dict = {}
    for msg in app.do_server_update_all(codes(argv) or None, stats):
        _print(msg)
    return 1 if stats.get("total") and stats.get("fail") == stats.get("total") else 0


if __name__ == "__main__":
    sys.exit(run(sys.argv[1:]))
