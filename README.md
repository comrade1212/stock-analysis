# 한국 주식 수급분석 (Railway 배포)

FastAPI 기반 수급분석 서비스. Railway(`systemtrading-rest-production.up.railway.app`)에 배포.

**KRX 로그인 불필요.** 시세·수급·종목검색을 모두 네이버 증권에서 받는다 (`naver_data.py`).

---

## 🔓 KRX 로그인 없이 수급 받기

KRX 정보데이터시스템(data.krx.co.kr)은 회원 로그인 없이는 데이터를 주지 않고,
pykrx 1.2.x 도 `KRX_ID` / `KRX_PW` 환경변수를 요구한다. 그래서 pykrx 의존성을 제거하고
로그인이 필요 없는 네이버 증권 엔드포인트만 쓴다.

| 데이터 | 출처 | 비고 |
|---|---|---|
| 수급 | `m.stock.naver.com/api/stock/{code}/trend` | 일별 순매수 **수량(주)**, 2005년~ |
| 일봉 OHLCV | `fchart.stock.naver.com/siseJson.nhn` | 상장일~ |
| 종목 검색 / 종목명 | `m.stock.naver.com` 자동완성·기본정보 | |

### 수급 컬럼: 개인 · 외국인 · 기관 · 기타

- 개인·외국인·기관은 네이버 값 그대로.
- **기타 = −(개인 + 외국인 + 기관)**. 모든 투자주체의 순매수 수량 합은 0이므로 기타법인 + 기타외국인과 같다.
- KRX 세부 기관 분류(금융투자·투신·연기금·사모 등)는 로그인 없이는 받을 수 없어 `기관` 하나로 묶인다.
- 장 마감 후 18:00 KST 전에는 당일 수급을 잠정치로 보고 저장하지 않는다.

### 기존 데이터 자동 변환

예전 파일은 이어 붙이지 않고 **자동으로 전체 이력을 다시 받아** 4컬럼으로 바꾼다.

| 기존 파일 | 문제 | 처리 |
|---|---|---|
| `기관`·`외국인` 2컬럼 (옛 네이버 frgn 스크래핑) | 개인·기타 없음 | 자동 전체 재수집 |
| `기관계`·`금융투자`… 13컬럼 (옛 pykrx) | 그 행들은 **거래대금(원)** 이라 수량(주)과 단위가 섞임 | 자동 전체 재수집 |

옛 `finance.naver.com/item/frgn.nhn` 페이지는 현재 `stock.naver.com` 으로 리다이렉트되어
HTML 표 스크래핑이 동작하지 않는다. 기존 Naver 폴백도 사실상 죽어 있었다.

```bash
python update_db.py              # 전체 종목 누락일 채우기 (옛 형식은 자동 재수집)
python update_db.py 005930       # 특정 종목
python update_db.py --gap-only   # 내부 빈 날짜만
python update_db.py --rebuild    # 수급 전체 이력 강제 재수집
```

서버에서는 `/api/admin/update-all?rebuild=true`, 또는 GitHub Actions 워크플로를 수동 실행할 때
`rebuild` 를 체크하면 같은 동작을 한다.

---

## 💰 Railway 비용 구조와 월 $5 이내로 유지하는 방법

Railway는 **컨테이너가 켜져 있는 시간만큼** RAM/CPU를 분 단위로 과금한다
(약 RAM $10/GB·월, CPU $20/vCPU·월). 이 앱은 pandas를 로드해서 상시 수백 MB RAM을
점유하므로, 24시간 켜 두면 RAM만으로 월 몇 달러가 나간다. (pykrx 제거로 import 부담과
KRX 호출이 매달리며 쌓이던 CPU 사용은 없어졌다.)

### 적용된 최적화 (이 저장소)

| 항목 | 변경 | 효과 |
|---|---|---|
| **앱 슬립** | `railway.json`에 `"sleepApplication": true` | 트래픽 없으면 컨테이너 중지 → **과금 0**. 요청 오면 수 초 내 자동 기동 |
| **KRX/pykrx 제거** | 모든 데이터를 네이버에서 수집, 요청마다 타임아웃·재시도 | KRX 로그인·해외 IP 차단으로 매달리던 CPU 낭비 제거 |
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
- ✅ (이후 변경) KRX/pykrx 제거, 네이버 모바일 API로 수급 수집 (위 "KRX 로그인 없이 수급 받기")
- ✅ `read_html(StringIO(...))` 로 pandas 최신 버전 호환
- ✅ 모든 날짜 계산 KST 고정
- ✅ 업데이트를 **백그라운드 스레드**로 실행 — cron 연결이 끊겨도 끝까지 완료
- ✅ OHLCV 갱신도 Naver siseJson 사용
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
main.py          FastAPI 서버 (검색/조회/다운로드/수급 업데이트 API + 정적 프런트)
naver_data.py    네이버 증권 데이터 소스 (수급·OHLCV·검색, 로그인 불필요)
update_db.py     수급 갱신 로직 + 로컬 일괄 업데이트 CLI (서버도 같은 함수 사용)
cron_trigger.py  외부 cron에서 update-all 을 호출하는 헬퍼 (Actions 워크플로가 동일 역할)
railway.json     Railway 배포 설정 (앱 슬립 포함)
render.yaml      Render 전용 설정 (Railway에서는 사용되지 않음)
static/          프런트엔드
```
