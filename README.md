# 한국 주식 수급분석

FastAPI 기반 수급분석 프로그램. **내 PC에서 로컬로 실행**(서버비 0원)하거나 Railway에 배포할 수 있다.
두 방식은 같은 코드(`main.py`, `static/`)를 쓰므로 기능이 동일하다.

---

## 💻 로컬 실행 (서버 없이 내 PC에서)

### 실행 방법 (셋 중 하나)

| 방법 | 대상 | 절차 |
|---|---|---|
| **A. 실행파일** | Windows, 파이썬 미설치 | GitHub → **Actions** → "로컬 실행파일 빌드 (Windows)" → 최근 성공 실행 → 하단 **Artifacts** 의 `StockSupply-windows` 다운로드 → 압축 해제 → `StockSupply.exe` 더블클릭 |
| **B. 실행 스크립트** | 파이썬 3.10+ 설치됨 | 저장소를 내려받아 Windows는 `start.bat`, macOS는 `start.command` 더블클릭 (Linux: `./start.sh`). 최초 1회 `.venv` 생성 + 패키지 설치(수 분) |
| **C. 직접 실행** | 개발자 | `pip install -r requirements.txt` → `python local_app.py` |

실행하면 콘솔 창이 뜨고 브라우저가 `http://127.0.0.1:8000` 으로 자동으로 열린다. **종료는 콘솔 창을 닫으면 된다.**
이미 실행 중일 때 다시 실행하면 새로 띄우지 않고 기존 화면만 연다.

> 실행파일(A)은 코드 서명이 없어 처음 실행 시 "Windows의 PC 보호" 경고가 뜬다 → **추가 정보 → 실행**.
> `C:\Program Files` 처럼 쓰기 권한이 없는 곳이 아니라 바탕화면·문서 등에 압축을 풀 것.

### 서버 버전과 동일한 기능

| 기능 | 서버(Railway) | 로컬 |
|---|---|---|
| 종목 검색 (이름/코드) | ✅ | ✅ + 6자리 코드 직접 조회, 종목 목록 디스크 캐시 |
| 수급분석표 · 분산비율 · 누적수급 · 가격/거래량 · 일별 데이터 | ✅ | ✅ (동일 화면) |
| 전체 이력 다운로드 (SSE 진행률) | ✅ | ✅ |
| 조회 시 증분 업데이트 | ✅ | ✅ |
| 일일 수급 일괄 업데이트 | GitHub Actions cron (평일 18:40) | **앱이 직접 수행**: 실행 시 + 켜 둔 상태에서 평일 18:40 이후 자동, 화면 버튼으로 수동 |
| 데이터 저장 위치 | Railway Volume (`DATA_DIR`) | 프로그램 폴더의 `data/` (설정으로 변경 가능) |
| 비용 | 월 최대 $5 | 0원 |

로컬 전용으로 추가된 것: 화면 상단 **"💾 내 PC 저장 종목"** 패널(저장 종목 목록·마지막 날짜, 일괄 업데이트 진행 로그).
차트 라이브러리(Chart.js)와 CSS를 `static/vendor/` 에 포함해 인터넷 CDN 없이도 화면이 뜬다.

### 설정 (`settings.ini`)

최초 실행 시 `settings.example.ini` 가 `settings.ini` 로 복사된다. 메모장으로 고친 뒤 재실행하면 반영된다.

| 섹션 | 키 | 기본값 | 의미 |
|---|---|---|---|
| `[app]` | `port` | 8000 | 사용 중이면 다음 빈 포트 자동 사용 |
| | `open_browser` | true | 실행 시 브라우저 자동 열기 |
| | `data_dir` | (비움 = `./data`) | 데이터 폴더 |
| `[update]` | `auto_update` | true | 장 마감 후 자동 수급 업데이트 |
| | `auto_update_time` | 18:40 | 기준 시각 (KST, 평일) |
| `[krx]` | `id`, `pw` | (비움) | KRX 정보데이터시스템 계정 (선택) |

명령줄 옵션: `--port 8080`, `--no-browser`, `--no-auto-update`, `--selftest`(기동 점검 후 종료).

### KRX 계정과 투자주체 수

`pykrx` 1.2 이상은 KRX 데이터 조회에 **로그인이 필요**하다(환경변수 `KRX_ID`/`KRX_PW`).

- **계정 미설정(기본)**: KRX 호출을 아예 생략하고 Naver 기준 **기관·외국인** 2개 투자주체를 쓴다. 서버 버전에서 KRX 호출이 실패할 때 쓰던 Naver 폴백과 같은 데이터다.
- **계정 설정**: `settings.ini` 의 `[krx]` 에 data.krx.co.kr 계정을 넣으면 금융투자·보험·투신·사모·은행·연기금 등 **13개 투자주체** 상세 수급을 받는다. 기존 Naver 2컬럼 파일은 업데이트 시 13컬럼 체계로 자동 확장된다.
- `settings.ini` 에는 비밀번호가 평문으로 저장되며 `.gitignore` 로 커밋에서 제외된다.
- 이전 버전의 일괄 업데이트는 Naver 폴백 시 기관 수급을 `기관계`(기존 행)/`기관`(새 행) 두 컬럼으로 쪼개 저장하는 버그가 있었다. 수정했으며, 이미 쪼개진 파일은 읽을 때 `기관계` 하나로 자동 합산된다.

### 자동 업데이트 규칙

- 기준: **가장 최근의 평일 18:40(KST)** 이후에 전체 업데이트를 한 적이 없으면 실행 → 서버 cron 과 같은 시점의 데이터
- 앱을 켤 때 확인하고, 켜 둔 동안 10분마다 확인
- 전 종목이 실패(네트워크 끊김 등)하면 완료로 기록하지 않고 1시간 뒤 재시도
- 마지막 완료 시각은 `data/local_state.json` 에 저장
- 화면 없이 업데이트만 돌리고 싶으면 기존 `python update_db.py` 도 그대로 쓸 수 있다

### 서버(Railway)를 내릴 때 정리할 것

1. **GitHub Actions 일일 업데이트 끄기**: 저장소 → Actions → "수급 데이터 일일 업데이트" → `⋯` → **Disable workflow**
   (끄지 않으면 매일 서버 호출이 실패하며 알림 메일이 온다. 슬립 중인 서버를 깨워 과금시키는 것도 이 워크플로다)
2. Railway 서비스 삭제 또는 Hard Limit 유지
3. 서버 Volume 의 데이터는 옮길 필요 없음 — 로컬에서 종목별 **[⬇ 전체 이력 다운로드]** 를 누르면 상장 이후 전체 이력이 다시 저장된다

### 로컬 실행파일 빌드 (직접 빌드할 때)

```bash
pip install -r requirements.txt pyinstaller
pyinstaller packaging/stock_supply.spec --noconfirm
dist/StockSupply/StockSupply --selftest   # Windows: dist\StockSupply\StockSupply.exe --selftest
```

`v*` 태그(예: `v1.0.0`)를 푸시하면 워크플로가 GitHub Releases 에 `StockSupply-windows.zip` 을 첨부한다.

---

## 📌 장중 데이터(미확정 행) 처리 규칙 — 서버·로컬 공통

장중에 받은 **오늘** 일봉(종가·거래량)과 수급은 진행 중인 잠정치다. 이전 버전은 이 행을 parquet 에 저장했고,
증분 업데이트가 "마지막 저장일 다음 날부터"만 받았기 때문에 **전날 장중 값이 영구히 남는** 문제가 있었다.

| 규칙 | 내용 |
|---|---|
| 확정 시각 | `CONFIRM_TIME` (KST, 기본 `18:00`). 이 시각 전의 오늘 행은 **화면에만 표시하고 저장하지 않는다** |
| 저장 | `save_price`/`save_inv` 가 확정된 행만 저장 → 조회·전체 다운로드·일괄 업데이트 모든 경로에 적용 |
| 조회 시 증분 | 마지막 저장일을 **포함해** 다시 받아 덮어쓴다 → 이전 버전이 남긴 잠정치도 다음 조회 때 확정값으로 교체 |
| 일괄 업데이트 | 누락일이 있으면 마지막 저장일도 같이 다시 받아 교체. 장중 실행 시 오늘은 대상에서 제외. 확정 시각 이후 실행(cron·자동 업데이트 18:40)이면 price 파일에 오늘 행이 없어도 오늘 수급을 받는다 |
| 열 보존 | 다시 받은 행이 Naver 2컬럼이어도 기존 KRX 세부 주체(개인·금융투자 등) 값은 0 으로 덮지 않는다 |

- 장중에는 조회할 때마다 최신 장중 값을 다시 받는다(이전 버전은 첫 조회 값을 그날 내내 재사용).
- `CONFIRM_TIME` 은 서버는 Railway Variables, 로컬은 환경변수로 바꿀 수 있다. 일괄 업데이트 시각(18:40)보다 늦게 두면 당일 수급이 다음 날 저장된다.
- 회귀 테스트: `pip install -r requirements-dev.txt && pytest -q` (네트워크·시각을 모킹, 서버/로컬 모드 양쪽 실행)

---

# 부록: Railway 서버 배포 (기존)

## 💰 Railway 비용 구조와 월 $5 이내로 유지하는 방법

Railway는 **컨테이너가 켜져 있는 시간만큼** RAM/CPU를 분 단위로 과금한다
(약 RAM $10/GB·월, CPU $20/vCPU·월). 이 앱은 pandas + pykrx를 로드해서
**상시 약 250~400MB RAM**을 점유하므로, 24시간 켜 두면 **RAM만으로 월 $2.5~4**가
나가고, 여기에 KRX 호출이 매달리며 발생하던 CPU 사용까지 더하면 $5를 쉽게 넘는다.

### 적용된 최적화 (이 저장소)

| 항목 | 변경 | 효과 |
|---|---|---|
| **앱 슬립** | `railway.json`에 `"sleepApplication": true` | 트래픽 없으면 컨테이너 중지 → **과금 0**. 요청 오면 수 초 내 자동 기동 |
| **KRX 호출 타임아웃** | 모든 pykrx 호출에 5~15초 타임아웃 + 연속 실패 시 1시간 KRX 생략 | KRX가 해외 IP를 차단해 무한 대기하던 CPU 낭비 제거 |
| **스레드풀 축소** | 8 → 4 워커 | CPU 스파이크(과금 피크) 완화 |
| **cron을 GitHub Actions로** | `.github/workflows/supply-update.yml` | Railway에 별도 cron 서비스(추가 과금) 불필요 — GitHub Actions는 무료 |

### 사용자가 직접 해야 하는 설정 (필수)

1. **하드 사용 한도 $5 설정** — 코드로는 불가능, 대시보드에서만 가능:
   - Railway 대시보드 → 우측 상단 프로필 → **Workspace Settings** → **Usage Limits**
   - **Hard Limit: $5** 입력 (도달 시 서비스가 자동 중지되어 초과 과금이 원천 차단됨)
   - 필요하면 Soft Limit $4로 설정해 이메일 경고를 먼저 받기
2. **앱 슬립 확인**: 이 브랜치 배포 후 서비스 → Settings → **App Sleeping**이
   활성화됐는지 확인 (config-as-code가 반영되면 자동으로 켜짐)

---

## 📉 "수급 업데이트가 안 되는" 문제의 원인과 해결

### 원인

1. **cron이 아예 없었음** — `render.yaml`의 cron 정의는 **Render 전용**이라
   Railway에서는 무시된다. 즉, Railway에는 매일 수급 업데이트를 트리거하는
   장치가 존재하지 않았다.
2. **KRX(pykrx) 호출이 매달림** — KRX는 해외 데이터센터 IP를 자주 차단한다.
   기존 코드는 타임아웃 없이 pykrx를 호출해서, 업데이트를 수동 실행해도
   응답을 기다리다 멈추거나 cron 타임아웃으로 중단됐다.
3. **pandas 호환성** — `main.py`의 Naver 폴백 파서가 `pd.read_html()`에 HTML
   문자열을 직접 넘겼는데, 최신 pandas에서는 실패한다 → Naver 폴백도 조용히
   빈 결과를 반환.
4. **시간대 버그** — 서버는 UTC로 돌아서 `datetime.now()` 기반 "오늘" 계산이
   KST와 어긋났다 (한국 새벽 시간대에 하루 밀림).

### 해결 (이 브랜치)

- ✅ **GitHub Actions cron 추가**: 평일 18:40 KST에 `/api/admin/update-all` 호출
- ✅ pykrx 호출 전부 타임아웃 + 실패 누적 시 자동으로 Naver 폴백 전환
- ✅ `read_html(StringIO(...))` 로 pandas 최신 버전 호환
- ✅ 모든 날짜 계산 KST 고정
- ✅ 업데이트를 **백그라운드 스레드**로 실행 — cron 연결이 끊겨도 끝까지 완료
- ✅ OHLCV 갱신도 KRX 실패 시 Naver로 자동 대체
- ✅ `/api/admin/status` 진단 엔드포인트 추가

### ⚠️ 실제로 확인된 실패 (2026-08-10 스케줄 실행)

첫 자동 실행(run #1)이 **4초 만에 실패**했다. 로그상 원인은 단 하나:

```
env:
  UPDATE_SECRET:            ← 비어 있음
##[error]리포지토리 Settings → Secrets → Actions 에 UPDATE_SECRET 을 등록하세요
```

즉 코드 문제가 아니라 **아래 체크리스트가 아직 채워지지 않아서** 업데이트가
한 번도 시작되지 못했다. 체크리스트를 채우기 전에는 몇 번을 재실행해도 결과가 같다.

또 하나 중요한 제약: **`schedule` 트리거는 저장소의 기본 브랜치에 있는 워크플로만
실행한다.** 워크플로 파일이 작업 브랜치에만 있으면 자동 실행은 영원히 일어나지 않으므로,
수정본을 반드시 기본 브랜치에 반영해야 한다.

### 설정 체크리스트 (수급 업데이트가 돌려면 전부 필요)

| # | 설정 | 위치 | 내용 |
|---|---|---|---|
| 1 | `UPDATE_SECRET` | Railway → 서비스 → **Variables** | 임의의 긴 문자열. 미설정 시 업데이트 엔드포인트가 503으로 거부함 (무단 호출로 인한 과금 방지) |
| 2 | `UPDATE_SECRET` | GitHub 저장소 → Settings → **Secrets and variables → Actions → Secrets** | Railway와 **동일한 값** |
| 3 | `SERVICE_URL` (선택) | GitHub → Settings → Secrets and variables → Actions → **Variables** | 기본값이 `https://systemtrading-rest-production.up.railway.app` 이므로 URL이 바뀐 경우만 |
| 4 | Volume + `DATA_DIR` | Railway → 서비스 → 우클릭 **Attach Volume** (예: `/app/data`) → Variables에 `DATA_DIR=/app/data` | **볼륨이 없으면 재배포 때마다 데이터가 사라져** 업데이트할 대상 자체가 없어짐 |

### 동작 확인

```bash
# 상태 진단 (볼륨 마운트, 파일 수, 마지막 수급 날짜 확인)
curl -H "X-Update-Secret: <시크릿>" \
  https://systemtrading-rest-production.up.railway.app/api/admin/status

# 수동으로 수급 업데이트 실행 (SSE로 진행 상황 출력)
curl -N -H "X-Update-Secret: <시크릿>" \
  https://systemtrading-rest-production.up.railway.app/api/admin/update-all
```

GitHub Actions 탭에서 **"수급 데이터 일일 업데이트"** 워크플로를 **Run workflow**
버튼으로 수동 실행해 볼 수도 있다. (특정 종목만 돌리려면 `tickers` 입력에
`005930,000660` 처럼 넣는다.)

워크플로는 업데이트를 쏘기 전에 **설정 진단**을 먼저 수행하므로, 실패하면 로그가
원인을 직접 알려준다:

| 증상 | 진단 메시지 | 조치 |
|---|---|---|
| 서버 무응답 | `Railway 서비스가 응답하지 않습니다` | 서비스 상태 / `SERVICE_URL` 확인 |
| `HTTP 401` | `UPDATE_SECRET 값이 Railway 값과 다릅니다` | 양쪽 값을 동일하게 |
| `update_secret_set: false` | `Railway 서비스에 UPDATE_SECRET 환경변수가 없습니다` | Railway Variables에 추가 |
| `inv_files: 0` | `수급 파일이 0개입니다` | Volume + `DATA_DIR` 연결 후 종목 최초 다운로드 |

---

## 구조

```
main.py               FastAPI 앱 (검색/조회/다운로드/수급 업데이트 API + 정적 프런트). LOCAL_MODE=1 이면 로컬 모드
local_app.py          로컬 실행기 (설정 로드, 127.0.0.1 서버 기동, 브라우저 열기)
settings.example.ini  로컬 설정 템플릿 (최초 실행 시 settings.ini 로 복사)
start.bat / start.command / start.sh   로컬 실행 스크립트 (Windows / macOS / Linux)
packaging/            PyInstaller 빌드 정의 + 실행파일 동봉 안내문
update_db.py          로컬 일괄 업데이트 스크립트 (CLI, 확정 시각·병합 규칙은 main.py 것을 사용)
tests/                회귀 테스트 (pytest, requirements-dev.txt)
cron_trigger.py       외부 cron에서 update-all 을 호출하는 헬퍼 (Actions 워크플로가 동일 역할)
railway.json          Railway 배포 설정 (앱 슬립 포함)
render.yaml           Render 전용 설정 (Railway에서는 사용되지 않음)
static/               프런트엔드 (static/vendor/ 에 Chart.js·CSS 포함)
.github/workflows/
  supply-update.yml     서버용 일일 수급 업데이트 cron
  build-local-app.yml   Windows 실행파일 빌드
```
