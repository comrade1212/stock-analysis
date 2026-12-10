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

### 사용 흐름

1. 실행 → 화면 상단 **[🔑 KRX 계정]** → data.krx.co.kr 아이디/비밀번호로 로그인 (최초 1회, `settings.ini` 에 저장되어 다음부터 자동 로그인)
2. 종목 검색 → 조회 (다운로드 전에는 최근 1년 미리보기, 저장 안 됨)
3. **[⬇ 10년 이력 다운로드]** → 가격 + 12개 투자주체 순매수(수량·금액) 10년치를 내 PC에 저장
4. 이후 앱을 켤 때마다 **마지막 저장일 다음 날부터 확정일까지만** 받는다 (3일 만에 켜면 3거래일만)

### 수급 데이터 (KRX 12개 투자주체 · 최근 10년)

| 항목 | 내용 |
|---|---|
| 출처 | KRX 정보데이터시스템 `투자자별 거래실적(개별종목) 일별추이 상세` (MDCSTAT02303), 순매수 |
| 투자주체 (12) | 개인 · 외국인 · **기관계** · 금융투자 · 보험 · 투신 · 사모 · 은행 · 기타금융 · 연기금 · 기타법인 · 기타외국인 |
| | KRX 원자료는 11개 주체 + 전체(순매수 합계는 항상 0). 기관계 = 기관 7개(금융투자~연기금) 합계 |
| 단위 | 수량(주)과 금액(원) 둘 다 저장. 화면의 [수량(주) / 금액(원)] 버튼으로 전환 |
| 기간 | 다운로드 시 최근 10년 (`[update] history_years`). 상장 10년 미만 종목은 상장일부터 |
| 수집 방식 | KRX 1회 조회 한도(2년)에 맞춰 2년 단위로 최신→과거 순 요청, 요청 간 1초. 10년 = 수량 6회 + 금액 6회 ≈ 15초 |
| 저장 대상 | **[⬇ 10년 이력 다운로드] 한 종목만** (조회만 한 종목은 가격만 저장) |
| KRX 미로그인 시 | Naver 기관계·외국인 2개 주체(수량)로 대체. 이후 로그인하면 업데이트 때 12개 주체 10년치로 자동 전환 |

분석 지표(매집고점·현재보유·분산비율·평균단가·주가선도비중)는 이전과 같은 계산식이며 **수량(주) 기준**이다.
누적수급 차트는 금액이 있으면 억원, 수량이면 만주로 표시한다(액면분할이 있으면 수량 누적은 분할 전후가 섞이므로 금액 누적이 정확하다).

### 저장 파일 (`data/`)

| 파일 | 내용 |
|---|---|
| `{코드}_price.parquet` | 일봉 OHLCV (Naver) |
| `{코드}_inv.parquet` | 투자주체별 순매수 **수량(주)** |
| `{코드}_invval.parquet` | 투자주체별 순매수 **금액(원)** (KRX 로그인 시) |
| `local_state.json` | 마지막 일괄 업데이트 완료 시각 |
| `ticker_cache.json` | 종목 목록 캐시 (검색·ISIN) |

### 증분 업데이트 · 확정일 규칙

- **확정일**: 평일 `auto_update_time`(기본 18:40 KST) 전이면 전 거래일, 이후면 당일. 주말이면 금요일
- 저장은 확정일까지만 한다. 장중 수치는 저장하지 않는다(미확정 값이 파일에 굳는 것 방지)
- 장중 조회 시 당일 가격은 화면에만 **"장중 미확정"** 행으로 표시하고, 그 행의 수급은 `미확정`
- 업데이트 = 저장된 마지막 날 다음 날 ~ 확정일. 가격 1회 + KRX 수량 1회 + 금액 1회 요청
- KRX가 확정일 자료를 아직 내놓지 않았으면 그 종목은 실패로 남기고 다음 시도에서 다시 받는다

### 자동 업데이트 규칙

- 앱을 켤 때 + 켜 둔 동안 10분마다 확인. 가장 최근 평일 18:40 이후 전체 업데이트를 한 적이 없으면 실행
- 전 종목이 실패(네트워크 끊김, KRX 미로그인 등)하면 완료로 기록하지 않고 1시간 뒤 재시도
- KRX 로그인에 성공하면 저장 종목 업데이트를 바로 시작한다 (밀린 날짜 + Naver 종목 12개 주체 전환)
- 화면 없이 돌리려면 `python update_db.py` (전체) / `python update_db.py 005930` / `python update_db.py --download 005930`

### KRX 계정

- data.krx.co.kr 무료 회원가입 계정. `pykrx` 1.2 이상은 KRX 데이터 조회에 로그인이 필요하다
- 로그인은 화면 **[🔑 KRX 계정]** 에서 한다(실행파일 사용자는 파일을 고칠 필요 없음). [연결 테스트]는 삼성전자 최근 2주를 조회해 확인
- "저장" 체크 시 `settings.ini` 의 `[krx] id/pw` 에 **평문**으로 저장된다(`.gitignore` 로 커밋 제외). 공유 PC에서는 저장하지 말 것
- 아이디/비밀번호가 틀리면 같은 계정으로 자동 재시도하지 않는다(반복 실패로 계정이 잠기는 것 방지)
- 서버 기동을 막지 않도록 로그인은 백그라운드에서 한다

### 설정 (`settings.ini`)

최초 실행 시 `settings.example.ini` 가 `settings.ini` 로 복사된다. 메모장으로 고친 뒤 재실행하면 반영된다.

| 섹션 | 키 | 기본값 | 의미 |
|---|---|---|---|
| `[app]` | `port` | 8000 | 사용 중이면 다음 빈 포트 자동 사용 |
| | `open_browser` | true | 실행 시 브라우저 자동 열기 |
| | `data_dir` | (비움 = `./data`) | 데이터 폴더 |
| `[update]` | `auto_update` | true | 장 마감 후 자동 수급 업데이트 |
| | `auto_update_time` | 18:40 | 기준 시각 (KST, 평일) = 확정일 기준 |
| | `history_years` | 10 | 다운로드 기간 (년) |
| `[krx]` | `id`, `pw` | (비움) | KRX 계정 (화면에서 로그인하면 자동 기록) |

명령줄 옵션: `--port 8080`, `--no-browser`, `--no-auto-update`, `--selftest`(기동 점검 후 종료).

### 이전 버전 대비 수정된 문제

| 문제 | 수정 |
|---|---|
| 기관계 합산에서 **연기금 누락** (pykrx 컬럼명은 `연기금`, 코드는 `연기금등` 으로 찾음) | 기관 7개 전부 합산 |
| 주가선도비중 분모에 기관계와 세부 기관을 **이중 집계** | 세부 기관이 있으면 기관계를 분모에서 제외 |
| 서버판은 KRX 금액(원)과 Naver 수량(주)이 **한 파일에 섞임** | 수량·금액 파일 분리, 평균단가는 수량 기준 |
| 장중 조회 시 **미확정 수치가 저장**되어 굳음 | 확정일 규칙 |
| Naver 폴백 시 기관 수급이 `기관계`/`기관` 두 컬럼으로 쪼개짐 | 읽을 때 자동 합산, Naver 도 `기관계` 로 저장 |

### 서버(Railway)를 내릴 때 정리할 것

1. **GitHub Actions 일일 업데이트 끄기**: 저장소 → Actions → "수급 데이터 일일 업데이트" → `⋯` → **Disable workflow**
   (끄지 않으면 매일 서버 호출이 실패하며 알림 메일이 온다. 슬립 중인 서버를 깨워 과금시키는 것도 이 워크플로다)
2. Railway 서비스 삭제 또는 Hard Limit 유지
3. 서버 Volume 의 데이터는 옮길 필요 없음 — 로컬에서 종목별 **[⬇ 10년 이력 다운로드]** 를 누르면 12개 주체 10년치가 새로 저장된다

### 로컬 실행파일 빌드 (직접 빌드할 때)

```bash
pip install -r requirements.txt pyinstaller
pyinstaller packaging/stock_supply.spec --noconfirm
dist/StockSupply/StockSupply --selftest   # Windows: dist\StockSupply\StockSupply.exe --selftest
```

`v*` 태그(예: `v1.0.0`)를 푸시하면 워크플로가 GitHub Releases 에 `StockSupply-windows.zip` 을 첨부한다.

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
krx_source.py         KRX 12개 투자주체 수집 (로그인 세션, 2년 단위 조회, ISIN)
local_app.py          로컬 실행기 (설정 로드, 127.0.0.1 서버 기동, 브라우저 열기)
settings.example.ini  로컬 설정 템플릿 (최초 실행 시 settings.ini 로 복사)
start.bat / start.command / start.sh   로컬 실행 스크립트 (Windows / macOS / Linux)
packaging/            PyInstaller 빌드 정의 + 실행파일 동봉 안내문
update_db.py          일괄 업데이트·다운로드 명령줄 도구 (main.py 와 같은 로직)
cron_trigger.py       외부 cron에서 update-all 을 호출하는 헬퍼 (Actions 워크플로가 동일 역할)
railway.json          Railway 배포 설정 (앱 슬립 포함)
render.yaml           Render 전용 설정 (Railway에서는 사용되지 않음)
static/               프런트엔드 (static/vendor/ 에 Chart.js·CSS 포함)
.github/workflows/
  supply-update.yml     서버용 일일 수급 업데이트 cron
  build-local-app.yml   Windows 실행파일 빌드
```
