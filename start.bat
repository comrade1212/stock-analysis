@echo off
rem ============================================================
rem  Korean stock supply/demand analysis - local launcher (Windows)
rem  Double-click this file. First run creates .venv and installs
rem  packages (a few minutes). Close this window to quit the app.
rem ============================================================
chcp 65001 > nul
setlocal
cd /d "%~dp0"
title Stock Supply Analysis (local)

set "PY="
py -3 --version > nul 2>&1 && set "PY=py -3"
if not defined PY (
  python --version > nul 2>&1 && set "PY=python"
)
if not defined PY (
  echo.
  echo [ERROR] Python 3.10+ is not installed.
  echo   1. Download from https://www.python.org/downloads/
  echo   2. Check "Add python.exe to PATH" during install
  echo   3. Run this file again
  echo.
  pause
  exit /b 1
)

if not exist ".venv\Scripts\python.exe" (
  echo [1/2] Creating virtual environment .venv ...
  %PY% -m venv .venv
  if errorlevel 1 goto :fail
)

fc /b requirements.txt .venv\requirements.installed > nul 2>&1
if errorlevel 1 (
  echo [2/2] Installing packages - first run takes a few minutes ...
  ".venv\Scripts\python.exe" -m pip install --disable-pip-version-check -q --upgrade pip
  ".venv\Scripts\python.exe" -m pip install --disable-pip-version-check -r requirements.txt
  if errorlevel 1 goto :fail
  copy /y requirements.txt .venv\requirements.installed > nul
)

".venv\Scripts\python.exe" local_app.py %*
if errorlevel 1 goto :fail
exit /b 0

:fail
echo.
echo [ERROR] Something went wrong. See the messages above.
pause
exit /b 1
