#!/usr/bin/env bash
# 한국 주식 수급분석 - 로컬 실행 (macOS / Linux)
# 최초 실행 시 .venv 생성 + 패키지 설치 (수 분). 종료: Ctrl+C
set -euo pipefail
cd "$(dirname "$0")"

PY="${PYTHON:-}"
if [ -z "$PY" ]; then
  for c in python3 python; do
    if command -v "$c" >/dev/null 2>&1; then PY="$c"; break; fi
  done
fi
if [ -z "$PY" ]; then
  echo "[오류] Python 3.10 이상이 필요합니다. https://www.python.org/downloads/ 에서 설치하세요."
  exit 1
fi

if [ ! -x .venv/bin/python ]; then
  echo "[1/2] 가상환경(.venv) 생성 중..."
  "$PY" -m venv .venv
fi

if ! cmp -s requirements.txt .venv/requirements.installed; then
  echo "[2/2] 패키지 설치 중 (최초 1회, 수 분 소요)..."
  .venv/bin/python -m pip install --disable-pip-version-check -q --upgrade pip
  .venv/bin/python -m pip install --disable-pip-version-check -r requirements.txt
  cp requirements.txt .venv/requirements.installed
fi

exec .venv/bin/python local_app.py "$@"
