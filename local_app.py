"""
local_app.py — 한국 주식 수급분석 로컬 실행기

서버(Railway) 없이 내 PC에서 같은 기능을 실행한다.
  - 127.0.0.1(내 PC)에만 서버를 띄우고 브라우저를 자동으로 연다
  - 데이터는 data/ 폴더(parquet)에 저장
  - 장 마감 후(기본 평일 18:40 KST) 저장된 종목의 수급을 자동 업데이트

사용법:
    python local_app.py               # 실행 + 브라우저 열기
    python local_app.py --no-browser  # 브라우저 자동 열기 끔
    python local_app.py --port 8080   # 포트 지정
    python local_app.py --selftest    # 기동 점검 후 종료 (빌드 검증용)

설정은 settings.ini (최초 실행 시 settings.example.ini 에서 생성).
"""
import argparse
import configparser
import contextlib
import io
import json
import os
import shutil
import socket
import sys
import threading
import time
import urllib.request
import webbrowser
from pathlib import Path

FROZEN = getattr(sys, "frozen", False)
# 사용자 파일(settings.ini, data/)은 실행파일/스크립트 옆에 둔다
APP_DIR = Path(sys.executable).resolve().parent if FROZEN else Path(__file__).resolve().parent
# 번들 리소스(템플릿 등)는 PyInstaller 압축 해제 경로에 있다
RES_DIR = Path(getattr(sys, "_MEIPASS", APP_DIR))
SETTINGS_FILE = APP_DIR / "settings.ini"
SETTINGS_TEMPLATE = RES_DIR / "settings.example.ini"


def _console_safe():
    """콘솔 인코딩(cp949 등)에 없는 문자가 있어도 print 가 죽지 않게 한다."""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(errors="replace")
        except Exception:
            pass


def _new_cfg() -> configparser.ConfigParser:
    # interpolation=None: 비밀번호에 % 가 있어도 오류가 나지 않게
    return configparser.ConfigParser(inline_comment_prefixes=(";", "#"), interpolation=None)


def load_settings() -> configparser.ConfigParser:
    if not SETTINGS_FILE.exists() and SETTINGS_TEMPLATE.exists():
        try:
            shutil.copyfile(SETTINGS_TEMPLATE, SETTINGS_FILE)
            print(f"설정 파일 생성: {SETTINGS_FILE}")
        except OSError as e:
            print(f"설정 파일 생성 실패 (기본값 사용): {e}")
    cfg = _new_cfg()
    if SETTINGS_FILE.exists():
        # 메모장이 UTF-8(BOM) 또는 ANSI(cp949)로 저장하는 경우 모두 대응
        for enc in ("utf-8-sig", "cp949"):
            try:
                cfg.read(SETTINGS_FILE, encoding=enc)
                break
            except UnicodeDecodeError:
                cfg = _new_cfg()
            except configparser.Error as e:
                print(f"settings.ini 형식 오류 (기본값 사용): {e}")
                cfg = _new_cfg()
                break
    return cfg


def _get(cfg, section, key, default=""):
    try:
        v = cfg.get(section, key, fallback=default)
    except configparser.Error:
        return default
    return v.strip() if isinstance(v, str) else default


def _bool(v: str, default: bool) -> bool:
    if not v:
        return default
    return v.lower() in ("1", "true", "yes", "on", "y")


def _port_in_use(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", port)) == 0


def _is_our_app(port: int) -> bool:
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/config", timeout=2) as r:
            return json.loads(r.read().decode("utf-8")).get("local") is True
    except Exception:
        return False


def _pick_port(preferred: int) -> int:
    for port in range(preferred, preferred + 20):
        if not _port_in_use(port):
            return port
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_ready(url: str, timeout: float = 60) -> bool:
    end = time.time() + timeout
    while time.time() < end:
        try:
            with urllib.request.urlopen(url + "/api/config", timeout=2) as r:
                if r.status == 200:
                    return True
        except Exception:
            pass
        time.sleep(0.3)
    return False


def configure_env(cfg, args) -> dict:
    """main.py 가 import 시점에 읽는 환경변수를 설정한다 (pykrx 도 import 시 KRX 로그인)."""
    os.environ["LOCAL_MODE"] = "1"
    os.environ.setdefault("MPLBACKEND", "Agg")  # pykrx 가 matplotlib 를 import 함 (GUI 백엔드 불필요)

    data_dir = os.environ.get("DATA_DIR") or _get(cfg, "app", "data_dir")
    data_dir = Path(data_dir).expanduser() if data_dir else APP_DIR / "data"
    if not data_dir.is_absolute():
        data_dir = APP_DIR / data_dir
    os.environ["DATA_DIR"] = str(data_dir)

    auto = _bool(_get(cfg, "update", "auto_update"), True)
    if args.no_auto_update:
        auto = False
    os.environ["AUTO_UPDATE"] = "1" if auto else "0"
    os.environ["AUTO_UPDATE_TIME"] = _get(cfg, "update", "auto_update_time") or "18:40"
    # [update] history = all(상장 이후 전체, 기본) 또는 년 수.
    # 이전 버전 템플릿의 history_years = 10 은 쓰지 않는다 (기본이 '전체'로 바뀜).
    os.environ["HISTORY_YEARS"] = _get(cfg, "update", "history") or "all"
    # 화면의 [KRX 계정]에서 로그인 정보를 저장할 위치
    os.environ["SETTINGS_FILE"] = str(SETTINGS_FILE)

    # 환경변수로 이미 주어졌으면 그것을 우선한다
    krx_id = os.environ.get("KRX_ID") or _get(cfg, "krx", "id")
    krx_pw = os.environ.get("KRX_PW") or _get(cfg, "krx", "pw")
    if krx_id and krx_pw:
        os.environ["KRX_ID"], os.environ["KRX_PW"] = krx_id, krx_pw

    try:
        port = args.port or int(_get(cfg, "app", "port") or 8000)
    except ValueError:
        port = 8000
    open_browser = _bool(_get(cfg, "app", "open_browser"), True) and not args.no_browser
    return {
        "data_dir": data_dir, "auto": auto, "auto_time": os.environ["AUTO_UPDATE_TIME"],
        "years": os.environ["HISTORY_YEARS"],
        "krx": bool(krx_id and krx_pw), "port": port, "open_browser": open_browser,
    }


def import_app():
    """main 모듈 import. 로컬 모드에서 KRX 로그인은 main 이 서버 기동 후 백그라운드로 하므로,
    pykrx 가 import 시 출력하는 'KRX 로그인 실패(환경 변수 없음)' 안내는 의미가 없어 숨긴다."""
    buf = io.StringIO()
    try:
        with contextlib.redirect_stdout(buf):
            import main  # noqa: WPS433
    except Exception:
        print(buf.getvalue(), end="")
        raise
    return main


def selftest(app) -> int:
    """빌드 산출물 검증: 서버를 띄워 주요 엔드포인트가 응답하는지 확인한다."""
    import uvicorn
    port = _pick_port(18765)
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    t = threading.Thread(target=server.run, daemon=True)
    t.start()
    base = f"http://127.0.0.1:{port}"
    ok = _wait_ready(base, timeout=60)
    checks = {}
    if ok:
        for path in ("/api/config", "/api/local/tickers", "/api/local/update/status",
                     "/api/krx/status", "/"):
            try:
                with urllib.request.urlopen(base + path, timeout=10) as r:
                    body = r.read()
                    checks[path] = r.status == 200 and len(body) > 0
            except Exception as e:
                checks[path] = f"오류: {e}"
    server.should_exit = True
    t.join(timeout=10)
    for k, v in checks.items():
        print(f"  {k}: {'OK' if v is True else v}")
    passed = ok and checks and all(v is True for v in checks.values())
    print("SELFTEST", "PASS" if passed else "FAIL")
    return 0 if passed else 1


def main_entry() -> int:
    _console_safe()
    ap = argparse.ArgumentParser(description="한국 주식 수급분석 (로컬)")
    ap.add_argument("--port", type=int, default=0, help="접속 포트 (기본: settings.ini 또는 8000)")
    ap.add_argument("--no-browser", action="store_true", help="브라우저 자동 열기 끔")
    ap.add_argument("--no-auto-update", action="store_true", help="자동 수급 업데이트 끔")
    ap.add_argument("--selftest", action="store_true", help="기동 점검 후 종료")
    args = ap.parse_args()

    cfg = load_settings()
    opts = configure_env(cfg, args)

    if not args.selftest and _port_in_use(opts["port"]) and _is_our_app(opts["port"]):
        url = f"http://127.0.0.1:{opts['port']}"
        print(f"이미 실행 중입니다 → {url}")
        if opts["open_browser"]:
            webbrowser.open(url)
        return 0

    print("한국 주식 수급분석 로딩 중... (pandas/pykrx 불러오는 데 수 초 걸림)")
    app_module = import_app()

    if args.selftest:
        return selftest(app_module.app)

    import uvicorn
    port = _pick_port(opts["port"])
    url = f"http://127.0.0.1:{port}"
    line = "=" * 60
    print(line)
    print(" 한국 주식 수급분석 (로컬 실행)")
    print(f" 주소        : {url}")
    print(f" 데이터 폴더 : {opts['data_dir']}")
    print(f" 수급 데이터 : {'KRX 12개 투자주체 (저장된 계정으로 로그인 중)' if opts['krx'] else 'KRX 계정 미설정 → 화면 상단 [KRX 계정]에서 로그인 (미로그인 시 Naver 기관·외국인)'}")
    yrs = str(opts["years"]).strip().lower()
    period = "상장 이후 전체" if yrs in ("", "0", "all", "전체", "listing") or not yrs.isdigit() else f"최근 {yrs}년"
    print(f" 저장 기간   : {period} (다운로드한 종목)")
    print(f" 자동 업데이트: {'평일 ' + opts['auto_time'] + ' 이후' if opts['auto'] else '끔'}")
    print(f" 설정 파일   : {SETTINGS_FILE}")
    print(" 종료        : 이 창을 닫거나 Ctrl+C")
    print(line)

    if opts["open_browser"]:
        def _open():
            if _wait_ready(url):
                webbrowser.open(url)
        threading.Thread(target=_open, daemon=True).start()

    config = uvicorn.Config(app_module.app, host="127.0.0.1", port=port,
                            log_level="warning", access_log=False)
    uvicorn.Server(config).run()
    return 0


if __name__ == "__main__":
    sys.exit(main_entry())
