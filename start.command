#!/usr/bin/env bash
# macOS: Finder 에서 더블클릭으로 실행 (터미널 창이 열림, 종료는 창 닫기)
cd "$(dirname "$0")"
exec ./start.sh "$@"
