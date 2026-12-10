# -*- mode: python ; coding: utf-8 -*-
# PyInstaller 빌드 정의 — 파이썬 설치 없이 실행되는 폴더형 실행파일 생성
#   pip install pyinstaller
#   pyinstaller packaging/stock_supply.spec --noconfirm
# 결과: dist/StockSupply/StockSupply(.exe)  (settings.ini, data/ 는 실행 시 이 폴더에 생성)
from pathlib import Path
from PyInstaller.utils.hooks import collect_data_files, collect_submodules

ROOT = Path(SPECPATH).resolve().parent

datas = [
    (str(ROOT / "static"), "static"),
    (str(ROOT / "settings.example.ini"), "."),
]
datas += collect_data_files("pykrx")          # pykrx 가 import 시 여는 폰트 파일 등

hiddenimports = ["main", "krx_source"]
hiddenimports += collect_submodules("uvicorn")  # uvicorn 은 loop/protocol 을 문자열로 동적 import
hiddenimports += collect_submodules("pykrx")

a = Analysis(
    [str(ROOT / "local_app.py")],
    pathex=[str(ROOT)],
    datas=datas,
    hiddenimports=hiddenimports,
    excludes=["tkinter", "IPython", "pytest", "PyQt5", "PyQt6", "PySide2", "PySide6"],
    noarchive=False,
)
pyz = PYZ(a.pure)
exe = EXE(
    pyz,
    a.scripts,
    [],
    exclude_binaries=True,
    name="StockSupply",
    console=True,   # 콘솔 창 = 서버 로그 표시 + 창을 닫으면 종료
    upx=False,
)
coll = COLLECT(exe, a.binaries, a.datas, upx=False, name="StockSupply")
