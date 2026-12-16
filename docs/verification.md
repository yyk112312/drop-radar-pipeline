# 검증 기록 (2026-12-16, 로컬 실행)

이 파일은 "README에 쓴 숫자가 어디서 나왔는지"를 남깁니다. 아래 수치는 모두 실제 실행 출력에서 가져왔습니다.

## 0. 환경

| 항목 | 값 |
| --- | --- |
| OS / Python | Linux(x86_64) / CPython 3.12.16 |
| dbt | dbt-core 1.8.9 + dbt-duckdb 1.8.4 |
| DuckDB | 2.0.1 |
| pyarrow | 26.0.1 |
| Docker | 이 환경에는 데몬이 없어 **이미지 빌드는 미검증** (`docker/airflow.Dockerfile`, `docker-compose.yml`은 정의만 포함) |

## 1. 전체 실행 (데모, 7일 × 3시간 × 2피드)

```bash
python run_pipeline.py --as-of 2026-12-16T09:00:00+09:00 --run-id verify-001
```

```
=== drop-radar-pipeline run verify-001 ===
  mode=demo as_of=2026-12-16T00:00:00+00:00 halted=-
  extract    OK        0.15s
  gate       OK        0.49s
  load       OK        1.98s
  transform  OK        8.62s
  test       OK        3.59s
  notify     OK        0.09s
  gate: promote=True breaker=closed checks={'total': 18, 'passed': 18, 'errors': 0, 'warnings': 0}
```

### 데이터 규모

| 지표 | 값 |
| --- | --- |
| Bronze 파티션 | 113개 (7일 × 3시간 × 2피드) |
| Bronze 행 | 2,646 (official 1,362 / resale 1,284) |
| Silver 매칭 | 24건 (sku_exact 20 / name_exact 2 / fuzzy_name 2), 미매칭 1 |
| `staging.stg_drops` | 1,362행 / 25 SKU |
| `staging.stg_resale` | 1,284행 / 24 리셀 SKU |
| `marts.dim_product_scd2` | 65 버전 / 25 상품 / current 25행 / 평균 버전 길이 18.7시간 |
| `marts.fct_restock_events` | 13건 / 평균 품절 33.9시간 / 최장 48시간 |
| `marts.mart_drop_premium` | 25행 (리셀 매칭 24행) / 프리미엄 -16.1% ~ +69.6% / 평균 +14.3% |
| 프리미엄 밴드 | below_landed 9, 0–25% 6, 25–50% 7, 50%+ 2, no_resale 1 |
| `meta.dq_result` | 18행 (체크 9종 × 피드 2개) |

### dbt

```
dbt seed  : PASS=2  (fx_rates, tariff_rates)
dbt run   : PASS=6  (3 view + 3 table, 0.88s)
dbt test  : PASS=52 (0.52s ~ 1.34s)
```

52개 테스트 = `not_null` / `unique` / `accepted_values` / `relationships` + singular 5개
(`assert_prices_non_negative`, `assert_scd2_ranges_valid`, `assert_one_current_row_per_product`,
`assert_stg_drops_unique_grain`, `assert_premium_pct_reconciles`).

### SCD2 실제 출력 (재입고 2회 상품)

```
FZ5044-133-9  v1  in_stock   135$  12-09 18:00 → 12-09 21:00   is_current=false
FZ5044-133-9  v2  sold_out   135$  12-09 21:00 → 12-10 18:00   is_current=false
FZ5044-133-9  v3  in_stock   135$  12-10 18:00 → 12-11 00:00   is_current=false
FZ5044-133-9  v4  sold_out   135$  12-11 00:00 → 9999-12-31    is_current=true
```

## 2. 멱등성 (같은 구간 재실행)

```bash
python run_pipeline.py --as-of 2026-12-16T09:00:00+09:00 --run-id verify-004
python run_pipeline.py --as-of 2026-12-16T09:00:00+09:00 --run-id verify-005
```

```
[collector] demo mode: 113 partitions (0 written / 113 unchanged), 2646 rows
[matcher]   matched 24 of 25 official rows (...) → product_match.jsonl [skipped_identical]
[loader]    loaded 0 files (114 unchanged), 0 rows, errors=0
```

두 번 연속 실행에서 쓰인 파일 0개, 적재된 행 0개. 재실행이 데이터를 늘리지 않습니다.

## 3. 서킷 브레이커 (고의 장애 주입)

### (a) 행 수 90% 손실

```bash
python run_pipeline.py --as-of 2026-12-16T09:00:00+09:00 --fault row_drop --run-id verify-fault
# exit code 2
```

```
gate BLOCKED (breaker=open): row_count_drop[official]: official: 2 rows vs 25 in last good run
                             row_count_drop[resale]:   resale:   2 rows vs 24 in last good run
halted before Gold promotion
  extract OK / gate FAILED(blocked) / notify OK   ← dbt run·test 실행 안 됨
```

### (b) 가격 0원

```
gate BLOCKED (breaker=open): zero_price[official]: 13 rows priced <= 0
                             zero_price[resale]:   24 rows priced <= 0
```

### (c) 쿨다운

원인을 고친 뒤 바로 재실행하면, 체크는 모두 통과하지만 브레이커가 열려 있어 승격은 막힙니다.

```
gate: promote=False breaker=open checks={'total': 18, 'passed': 18}
reason: cool-down until 2026-12-16T11:47:00+09:00
```

### (d) 복구

```bash
python run_pipeline.py --as-of 2026-12-16T09:00:00+09:00 --reset-breaker --run-id verify-003
```

```
gate: promote=True breaker=closed checks={'total': 18, 'passed': 18, 'errors': 0}
dbt run OK / dbt test PASS=52
```

## 4. 실데이터 모드 (공개 피드)

```bash
DROP_RADAR_DATA_DIR=/tmp/live DROP_RADAR_WAREHOUSE=/tmp/live/warehouse.duckdb \
  python run_pipeline.py --mode live
```

* 수집: `https://www.stussy.com/products.json` 3,244행 / 3.9초 (페이지 사이 1초 대기)
* 카테고리 매핑: apparel 2,729 / headwear 202 / accessory 160 / footwear 66 / default 87
* 상태 분포: in_stock 1,700 / sold_out 1,544 (사이즈 단위 실재고)
* 게이트: 9개 체크 중 8개 통과, 1개 경고
  `price_spike[official]: 26 rows above 10x median (130)` — 실제 초고가 상품(가죽 재킷 등)이라 차단하지 않고 경고만
* dbt: `PASS=52` (리셀 피드가 없어 프리미엄은 `no_resale`로 채워짐)

부수 확인: `https://www.chromehearts.com/products.json` → **HTTP 404**.
Chrome Hearts US는 Salesforce Commerce Cloud라 Shopify 공개 피드가 없습니다. 그래서 해당 어댑터는
JSON-LD/타일 파서 구조만 두고 `enabled: false`로 꺼 두었습니다.

## 5. 단위 테스트

```bash
python -m pytest tests -q            # 39 passed in 22.4s
python -m pytest tests -q -m "not integration"   # 37 passed in 0.45s
```

커버하는 것: product_key 파이썬↔SQL 동일성, 데모 피드 결정성/타임라인, 수집 멱등성(덮어쓰기·skip),
매처 3단 사다리와 **사이즈 오매칭 회귀 방지**, 품질 게이트 9개 체크 각각의 trip 조건,
브레이커 상태 전이(open → cool-down → reset → closed), dbt 모델 end-to-end.

## 6. 검증하지 못한 것 (정직하게)

1. **Docker/Airflow 이미지 빌드·기동**: 이 환경에 도커 데몬이 없어 실행하지 못했습니다. 정의는 표준
   `apache/airflow:2.9.3-python3.11` + `requirements.txt` 조합이며, 최초 실행 시 이미지 빌드가 필요합니다.
2. **Chrome Hearts 실제 DOM 파싱**: 위와 같이 공개 피드가 없어 JSON-LD 파서는 구조만 있고 실제 페이지에
   대해 검증하지 않았습니다. 켜는 순간부터 유지보수 대상입니다.
3. **KREAM 리셀 피드**: 공개 API가 없어 어댑터는 계약(파서)만 구현되어 있고, 키를 넣기 전까지 비활성입니다.
