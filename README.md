# drop-radar-pipeline

**발매정보 확인 및 리셀가 동향체크** — 한정판 발매·리셀 데이터 레이크하우스 (Bronze → Silver → Gold, SCD Type 2, 품질 게이트·서킷 브레이커)

공개 발매 피드와 리셀 시세를 모아 **"언제 품절됐고 얼마 만에 재입고됐는지"** 와 **"관세·배송까지 넣은 실착지 가격 대비 리셀 프리미엄이 얼마인지"** 를 만드는 파이프라인입니다.
클라우드 계정 없이, 노트북에서 `pip install` 한 번으로 끝까지 돌아갑니다 (DuckDB + dbt + Airflow).

| | |
| --- | --- |
| 스택 | Python 3.12 · Airflow 2.9 · dbt-core 1.8 + dbt-duckdb · DuckDB 2.x |
| 한 번 실행 | 15초 안팎 (데모 7일 × 3시간 × 2피드 = 113 파티션, 2,646행) |
| 테스트 | pytest 39개 + dbt 테스트 52개 (전부 통과) |
| 필요한 것 | Python 3.10+ (또는 Docker) — API 키·클라우드 계정 불필요 |

---

## 1. 왜 이 파이프라인인가

한정판 시장의 데이터는 세 가지 이유로 다루기 어렵습니다.

1. **값이 아니라 구간이 중요합니다.** "지금 리셀가 32만원"이 아니라 "발매 3시간 만에 품절, 39시간 뒤 재입고, 그 사이 공홈 가격은 그대로"라는 이력이 판단에 쓰입니다. 그래서 상품 차원을 **SCD Type 2**로 만들었습니다.
2. **깨진 수집기가 조용히 성공합니다.** 사이트 구조가 바뀌어 25건 중 2건만 긁히면, dbt는 오류 없이 2건짜리 마트를 만듭니다. 그래서 적재 전에 **품질 게이트(서킷 브레이커)** 를 두고, 실패하면 Gold 승격 자체를 막습니다.
3. **공식가는 달러, 리셀가는 원입니다.** $180과 ₩329,000을 그대로 비교하면 프리미엄 계산이 틀립니다. 관세(의류·신발 13%, 잡화 8%)·부가세 10%·배송비·$150 면세한도를 반영한 **랜디드 코스트(landed cost)** 로 같은 저울에 올립니다.

---

## 2. 아키텍처

```mermaid
flowchart LR
    subgraph 수집
        A["공개 발매 피드<br/>Shopify products.json"]
        B["리셀 피드<br/>KREAM-style 계약"]
    end
    A --> C["collector.py<br/>Bronze · 파티션 JSONL"]
    B --> C
    C --> D{"quality_gate.py<br/>서킷 브레이커"}
    D -->|실패| E["승격 차단<br/>+ 알림"]
    D -->|통과| F["bronze_loader.py<br/>DuckDB raw"]
    F --> G["dbt staging<br/>Silver · 타입/상태/환율"]
    G --> H["dbt marts<br/>SCD2 · 재입고 · 프리미엄"]
    H --> I["digest / Slack"]
    D -.->|체크 이력| J["meta.dq_result"]
    H -.->|dbt tests 52개| D
```

```
 data/bronze/dt=YYYY-MM-DD/hr=HH/         data/warehouse.duckdb
   official.jsonl  resale.jsonl             raw ─ staging ─ marts ─ meta
        │              │                      │       │        │      └ dq_result
        └── collector ─┘                      │       │        └ dim_product_scd2
             │                                 │       │          fct_restock_events
             ▼                                 │       │          mart_drop_premium
        quality gate ──fail──▶ halt + alert    │       └ stg_drops · stg_resale
             │                                 │          stg_product_matches
             └──pass──▶ bronze_loader ─────────┘
```

## 3. 데이터 흐름 (Bronze → Silver → Gold)

| 레이어 | 만드는 것 | 저장 위치 | 그레인 |
| --- | --- | --- | --- |
| **Bronze** | 원천 응답 그대로 (가공 금지) | `data/bronze/dt=/hr=/<source>.jsonl` | 피드 × 상품-사이즈 × 관측시각 |
| **Silver** | 표준화 + 매칭 | dbt `staging.*`, `data/silver/product_match/` | (product_key, observed_at) |
| **Gold** | 이력·팩트·마트 | dbt `marts.*` | 상품 버전 / 재입고 이벤트 / 상품 |

Bronze 한 행(bronze):

```json
{"source":"official","source_name":"demo_official","observed_at":"2026-12-16T00:00:00+00:00",
 "brand":"Nike","product_name":"Dunk Low Retro","colorway":"Sail / University Red","size":"US 9",
 "sku":"FZ5044-133-9","category":"footwear","status":"in_stock","price":135.0,"currency":"USD",
 "product_key":"nike:FZ5044-133-9","url":"https://…","batch_id":"demo-20261216T0000","ingested_at":"…"}
```

Gold 한 행(mart): 리셀 37만원 / 실착지 22만원 / **+69.6%**, 첫 품절까지 3시간, 재입고 1회.

---

## 4. 핵심 설계 네 가지

### 4-1. SCD Type 2 — 상태와 가격의 이력

상태(`in_stock` ↔ `sold_out`)나 공홈 가격이 바뀌면 새 버전을 엽니다.

```sql
-- dbt_project/models/marts/dim_product_scd2.sql
select
    md5(product_key || '|' || cast(valid_from as varchar)) as product_sk,
    product_key, version_seq, availability_status,
    official_price_usd, official_price_krw,
    valid_from,
    coalesce(next_change_at, cast('9999-12-31 00:00:00+00' as timestamptz)) as valid_to,
    next_change_at is null as is_current
from {{ ref('int_official_availability') }}   -- 변경 시점만 남긴 중간 모델
```

* 불변식은 테스트로 고정: **상품당 current 행 1개**, **`valid_from < valid_to`**, **버전 구간 비겹침**.
* 현재 상태만 덮어쓰는 방식과의 차이: 재입고 이벤트(`fct_restock_events`)와 품절 속도를 **이력에서 계산**할 수 있게 됩니다.
* 규모가 커지면 `incremental + delete+insert` + 닫기 패스(close-out)로 전환합니다. 절차는 [`docs/architecture.md`](docs/architecture.md#scd2를-실운영-규모로-올릴-때)에 적어 두었습니다.

### 4-2. 품질 게이트 = 서킷 브레이커

```
collect ──▶ [gate] ──fail──▶ 승격 차단 + 알림 (breaker=open, dbt 실행 안 함)
                  └─pass──▶ load → dbt run → dbt test → digest
```

| 체크 | 심각도 | 임계값 | 잡으려는 사고 |
| --- | --- | --- | --- |
| `row_count_drop` | error | 직전 성공 대비 80% 초과 감소 | 셀렉터 파손·페이지네이션 중단 |
| `zero_price` | error | 가격 ≤ 0 | 통화/파싱 회귀 |
| `null_sku_rate` | error | 5% 초과 | 스키마 변경, SKU 소실 |
| `duplicate_rate` | error | 1% 초과 | 재적재 오류로 인한 이중 집계 |
| `unknown_status` | error | enum 밖 값 | `Sold Out` 표기 변경 |
| `price_spike` | warn | 중앙값 10배 초과 | 소수점 시프트 |
| `freshness` | error (live) | 26시간 | 수집이 안 돌았는데 성공한 척 |

상태 기계: `closed` → `open`(승격 차단 + 30분 쿨다운) → `half_open`(쿨다운 후 탐침) → `closed`.
체크 결과는 로그가 아니라 테이블(`meta.dq_result`)에 남아 품질 이력을 조회할 수 있습니다.

```bash
# 실제로 막히는지 직접 확인 (행 90% 손실 주입)
python run_pipeline.py --fault row_drop --as-of 2026-12-16T09:00:00+09:00   # exit code 2
```

### 4-3. 멱등 수집 — 재실행이 데이터를 늘리지 않음

* 파티션 경로가 `dt=/hr=/source`로 고정되고, 쓰기는 `tmp → os.replace` 원자적 교체.
* 내용 해시가 같으면 쓰지 않고 `skipped_identical`, 바뀌면 그 파티션만 교체.
* 로더도 `raw.load_manifest`의 파일 해시로 중복 적재를 막고, 적재는 **파티션 단위 delete+insert**.

```
재실행 결과: 113 partitions (0 written / 113 unchanged) · loaded 0 files, 0 rows
```

### 4-4. 매칭과 랜디드 코스트

리셀 마켓은 공홈 SKU를 쓰지 않으므로 3단 사다리로 붙입니다: `sku_exact`(짧은 벤더 접두사 허용) → `name_exact`(사이즈까지 동일) → `fuzzy_name`(브랜드/색상 토큰 제거 후 토큰 유사도 0.65 + 문자열 유사도 0.35, 임계 0.86 + 2등과 0.03 차이).
**틀린 매칭보다 미매칭이 낫다**는 원칙이라, 애매하면 버리고 커버리지를 로그로 남깁니다 (`matched 24 of 25`).

```sql
landed_cost_krw = price_krw × (1 + duty) × (1 + VAT) + shipping
duty            = 0  if price_usd ≤ $150 (목록통관 면세)  else 카테고리 관세율
resale_premium_pct = (resale_price_krw - landed_cost_krw) / landed_cost_krw × 100
```

관세·부가세·배송·환율은 SQL이 아니라 시드(`dbt_project/seeds/fx_rates.csv`, `tariff_rates.csv`)에 있어 근거를 같이 리뷰할 수 있습니다.

---

## 5. 검증 결과 (2026-12-16 로컬 실행)

```
extract 0.15s / gate 0.49s / load 1.98s / transform 8.62s / test 3.59s / notify 0.09s
dbt run: PASS=6 (3 view + 3 table) · dbt test: PASS=52 · pytest: 39 passed
```

| 지표 | 결과 |
| --- | --- |
| Bronze | 113 파티션 / 2,646행 (official 1,362 · resale 1,284) |
| Silver 매칭 | 24건 (sku_exact 20 · name_exact 2 · fuzzy_name 2), 미매칭 1 |
| `dim_product_scd2` | 65 버전 / 25 상품 / 평균 버전 18.7시간 |
| `fct_restock_events` | 13건 / 평균 품절 33.9시간 / 최장 48시간 |
| `mart_drop_premium` | 25행 / 프리미엄 **-16.1% ~ +69.6%** (평균 +14.3%) |
| 고장 주입 | `row_drop` → 게이트 차단(exit 2), dbt 미실행, 알림 발송 / `zero_price` → 37행 적발 |
| 멱등 재실행 | 쓰기 0건, 적재 0행 |
| 실데이터 | Stüssy 공개 피드 3,244행 수집(3.9s), 게이트 8/9 통과 + 경고 1건, dbt 52개 통과 |

전체 실행 로그와 재현 명령은 [`docs/verification.md`](docs/verification.md)에 있습니다.

---

## 6. 집에서 실행하기 (Quickstart)

### 준비물

* Python 3.10 이상 — 또는 Docker Desktop (Python 없이 실행하려면 B 방법)
* 인터넷은 선택: 데모 모드는 오프라인으로 돌아갑니다

### A. 로컬 venv로 실행 (권장)

```bash
git clone https://github.com/yyk112312/drop-radar-pipeline.git
cd drop-radar-pipeline

python3 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
```

전체 파이프라인 한 번에 실행 (수집 → 품질 게이트 → 적재 → dbt run → dbt test → 다이제스트):

```bash
python run_pipeline.py --as-of 2026-12-16T09:00:00+09:00
```

성공하면 마지막에 이런 요약이 나옵니다.

```
=== drop-radar-pipeline run 20261216T023000 ===
  extract    OK        0.15s
  gate       OK        0.49s
  load       OK        1.98s
  transform  OK        8.62s
  test       OK        3.59s
  notify     OK        0.09s
  gate: promote=True breaker=closed checks={'total': 18, 'passed': 18, 'errors': 0, 'warnings': 0}
  warehouse: /…/drop-radar-pipeline/data/warehouse.duckdb
```

결과 확인:

```bash
# 프리미엄 상위 10개
python - <<'PY'
import duckdb
con = duckdb.connect("data/warehouse.duckdb", read_only=True)
for row in con.execute("""
    select sku, brand, product_name, resale_premium_pct, resale_price_krw, landed_cost_krw
    from marts.mart_drop_premium
    where resale_premium_pct is not null
    order by resale_premium_pct desc limit 10
""").fetchall():
    print(row)
PY
```

`make help`로 나머지 명령을 볼 수 있습니다.

| 명령 | 하는 일 |
| --- | --- |
| `make run` | 데모 데이터 전체 실행 |
| `make run-live` | 공개 피드 1회 수집(실데이터) |
| `make gate` | 품질 게이트만 실행 |
| `make fault fault=zero_price` | 고장 주입으로 서킷 브레이커 확인 |
| `make reset-breaker` | 열린 브레이커 닫기 |
| `make dbt-run` / `make dbt-test` | dbt만 실행 |
| `make test` | pytest (단위 + dbt 통합) |
| `make clean` | `data/`와 dbt 산출물 삭제 |

### B. Docker로 실행 (Python 설치 없이)

```bash
# 전체 파이프라인 1회
docker compose run --rm pipeline

# Airflow 웹 UI (http://localhost:8080, 계정 admin / admin)
docker compose up -d airflow
```

* DAG: `drop_radar` — 3시간마다 `extract_bronze → quality_gate_check → dbt_run → dbt_test → notify_restock_or_alert`
* `data/`는 호스트에 그대로 남습니다. 컨테이너를 지워도 데이터는 유지됩니다.
* Airflow에서 실데이터로 돌리려면: `Trigger DAG` → `{"mode": "live"}`

### C. 실데이터 모드

```bash
python run_pipeline.py --mode live
```

* 기본 활성 피드: `stussy_us` (Shopify 공개 `products.json`). `config/pipeline.yml`의 `sources`에 항목을 추가하면 다른 스토어도 바로 붙습니다.
* `chrome_hearts_us`는 **비활성**입니다. Chrome Hearts US는 Salesforce Commerce Cloud라 Shopify 공개 피드가 없고(`/products.json` → 404), JSON-LD/타일 파서 구조만 넣어 두었습니다.
* `kream_feed`도 **비활성**입니다. KREAM은 공개 API가 없어 `KREAM_FEED_URL` / `KREAM_API_KEY`가 있을 때만 도는 계약(파서)만 구현했습니다.

### D. 일부러 망가뜨려 보기 (게이트 데모)

```bash
python run_pipeline.py --fault zero_price --as-of 2026-12-16T09:00:00+09:00; echo "exit=$?"
# → gate BLOCKED (breaker=open), dbt 실행 안 됨, exit=2

python run_pipeline.py --reset-breaker --as-of 2026-12-16T09:00:00+09:00
# → 원인 복구 후 정상 승격 (breaker=closed)
```

---

## 7. 폴더 구조

```
drop-radar-pipeline/
├── run_pipeline.py                  # 단일 진입점 (--stage all|extract|gate|load|transform|test|notify)
├── Makefile · requirements*.txt · pytest.ini · .env.example
├── docker-compose.yml · docker/airflow.Dockerfile
├── config/
│   ├── pipeline.yml                 # 피드·임계값·경로 설정 (시크릿 없음)
│   └── demo_catalog.json            # 오프라인 데모용 합성 카탈로그
├── src/drop_radar/
│   ├── config.py · keys.py · models.py · pipeline.py
│   ├── extract/
│   │   ├── base.py                  # 파티션 원자적 쓰기 + 해시 매니페스트
│   │   ├── collector.py             # extract_bronze 단계 (demo | live)
│   │   ├── mock_source.py           # 결정적 데모 피드 + 고장 주입
│   │   ├── shopify_source.py        # 공개 Shopify 피드 파서 (실데이터 검증됨)
│   │   ├── chromehearts_source.py   # Demandware(JSON-LD) 파서 구조 — 기본 비활성
│   │   ├── kream_source.py          # 리셀 파트너 피드 계약 — 키 필요
│   │   ├── matcher.py               # SKU/이름 3단 매칭 (Silver)
│   │   └── quality_gate.py          # 서킷 브레이커 + meta.dq_result
│   ├── load/bronze_loader.py        # DuckDB raw, 파티션 delete+insert, 파일 해시 skip
│   ├── transform/dbt_runner.py      # dbt CLI 래퍼 (로그·타임아웃)
│   └── notify/notifier.py           # 재입고 다이제스트 / 차단 알림 (Slack 또는 stdout)
├── dbt_project/
│   ├── dbt_project.yml · profiles.yml            # DuckDB 로컬 타깃
│   ├── seeds/fx_rates.csv · tariff_rates.csv     # 환율·관세·배송 가정
│   ├── macros/product_key.sql                    # 파이썬과 동일한 키 생성
│   ├── models/staging/stg_drops.sql · stg_resale.sql · stg_product_matches.sql
│   ├── models/intermediate/int_official_availability.sql
│   ├── models/marts/dim_product_scd2.sql · fct_restock_events.sql · mart_drop_premium.sql
│   └── tests/  (singular 5개: 가격 음수/0, SCD2 구간, current 1행, 스테이징 그레인, 프리미엄 정합)
├── airflow/dags/drop_radar_dag.py
├── tests/                            # pytest 39개
├── docs/architecture.md · runbook.md · verification.md
└── ci/github-actions.yml             # pytest + E2E + 고장 주입 검증 (활성화: ci/README.md)
```

---

## 8. dbt 모델과 테스트

| 모델 | 설명 |
| --- | --- |
| `stg_drops` | 공홈 관측: 상태 표준화(`in_stock`/`sold_out`), 월별 환율로 KRW 환산, 중복 관측 제거 |
| `stg_resale` | 리셀 관측: KRW 정규화, 최신가 조회용 그레인 |
| `stg_product_matches` | 공홈 SKU ↔ 리셀 SKU 매칭(최신 1건), 신뢰도·방법 기록 |
| `int_official_availability` | 변경 시점만 남긴 ephemeral 모델 (SCD2 입력) |
| `dim_product_scd2` | 상품 버전 차원 (`valid_from`, `valid_to`, `is_current`, `version_hours`) |
| `fct_restock_events` | `Sold Out → In Stock` 전이, 품절 지속시간·직전 판매 지속시간 |
| `mart_drop_premium` | 랜디드 코스트, 리셀 프리미엄 %, 프리미엄 밴드, 첫 품절까지 걸린 시간, 재입고 횟수 |

테스트 52개: `not_null` / `unique` / `accepted_values` / `relationships` + singular
(가격 비음수, SCD2 구간 유효·비겹침, 상품당 current 1행, 스테이징 그레인 유일, 프리미엄 % 정합).

---

## 9. Airflow

```
extract_bronze ─▶ quality_gate_check ─▶ dbt_run ─▶ dbt_test ─▶ notify_restock_or_alert ─▶ end
   retries=2        retries=0            retries=1    retries=0      trigger_rule=all_done
```

* 스케줄 `0 */3 * * *`, `catchup=False`, `max_active_runs=1` (DuckDB 단일 writer 보호)
* 실행 기준 시각은 `{{ data_interval_start }}` — 재실행이 같은 구간을 재현합니다
* 게이트가 exit 2로 끝나면 dbt 태스크는 자동 skip, 알림 태스크는 `all_done`으로 반드시 실행되어 차단 사유를 보냅니다

---

## 10. 운영과 확장

* 장애 대응·백필·피드 추가 절차: [`docs/runbook.md`](docs/runbook.md)
* 설계 근거·트레이드오프·SCD2 확장 절차: [`docs/architecture.md`](docs/architecture.md)
* 실행 검증 기록: [`docs/verification.md`](docs/verification.md)

다음 단계로 생각해 둔 것:

1. **Parquet + 파티션 프루닝**: JSONL은 디버깅이 쉽지만 컬럼이 커지면 Parquet으로 (로더만 교체)
2. **SCD2 증분화**: 닫기 패스 + `delete+insert`, 늦게 도착한 관측용 `lookback_hours`
3. **리셀 소스 확장**: 파트너 피드/구독 API 계약을 그대로 쓰되 소스별 요율·수수료 반영
4. **알림 개인화**: 관심 상품·사이즈만 골라 텔레그램/푸시로 (현재는 일괄 다이제스트)
5. **품질 게이트 고도화**: 소스별 기대 분포(사이즈 수, 브랜드 믹스) 대비 이상 탐지

---

## 11. 데이터와 고지

* **데모 데이터는 합성입니다.** `config/demo_catalog.json`의 브랜드·상품명은 실제 상품을 가리키지만, 가격·SKU 세부·재고 타임라인·URL은 전부 생성된 값입니다. 저장소에는 수집한 실데이터가 들어 있지 않습니다.
* **실데이터 모드**는 스토어가 공개하는 상품 피드(`/products.json`)만 읽고, 요청 사이 1초 대기로 부하를 낮춥니다. 로그인·스크래핑·우회는 하지 않습니다.
* **자격증명·개인정보 없음**: 저장소에 키·토큰·연락처가 없고, Slack webhook 같은 값은 환경변수로만 받습니다.
* 브랜드명은 데이터 예시를 설명하기 위한 상표이며, 이 저장소는 해당 브랜드와 무관합니다.
