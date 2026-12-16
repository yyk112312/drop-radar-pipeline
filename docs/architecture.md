# 아키텍처 노트

이 문서는 "왜 이렇게 만들었나"를 남기는 곳입니다. 실행 방법은 README, 장애 대응은 `runbook.md`에 있습니다.

## 1. 레이어 계약

| 레이어 | 위치 | 쓰는 주체 | 계약 |
| --- | --- | --- | --- |
| Bronze | `data/bronze/dt=/hr=/<source>.jsonl` | `src/drop_radar/extract/collector.py` | 원천 응답을 가공 없이 1행 = 1관측. 재실행 시 파티션 단위 원자적 덮어쓰기, 동일 내용이면 skip |
| Silver | `data/silver/product_match/dt=/` + `dbt_project/models/staging` | `matcher.py`, dbt staging | 타입·상태값 표준화, KRW 환산, 공홈↔리셀 매칭 결과 |
| Gold | `marts.*` | dbt mart 모델 | SCD2 차원, 재입고 팩트, 프리미엄 마트 |
| Meta | `meta.dq_result` | `quality_gate.py` | 체크별 통과/실패 이력 (로그가 아니라 테이블) |

원칙: **Bronze는 절대 고치지 않는다.** 파싱 로직이 틀렸으면 Bronze에서 다시 만든다. 그래서 수집기는 "받은 그대로"만 쓰고, 판단(정규화·매칭·환산)은 전부 그 위 레이어에서 한다.

## 2. 왜 SCD Type 2인가

이 프로젝트가 답하려는 질문은 "지금 리셀가가 얼마인가"가 아니라 **"이 상품이 언제 품절됐고, 얼마 만에 재입고됐고, 그 사이 공홈 가격이 바뀌었나"** 입니다. 상태와 가격은 값이 아니라 *구간*이라서, 현재값만 덮어쓰면 그 질문에 답할 수 없습니다.

```
valid_from          valid_to            availability   price_usd  is_current
2026-12-09 18:00 →  2026-12-09 21:00    in_stock       135        false
2026-12-09 21:00 →  2026-12-10 18:00    sold_out       135        false
2026-12-10 18:00 →  2026-12-11 00:00    in_stock       135        false
2026-12-11 00:00 →  9999-12-31          sold_out       135        true
```

* 변경 감지: `availability_status` 또는 `price_original`이 직전 관측과 다르면 새 버전 (`is distinct from`으로 NULL 안전 비교).
* 불변식 3개를 테스트로 고정: ① 상품당 current 행 정확히 1개 ② `valid_from < valid_to` ③ 같은 상품의 버전 구간은 겹치지 않음.
* 이 프로젝트 규모(수천 행)에서는 **풀 리빌드 테이블**이 가장 안전합니다. 밀리초 단위라 비용이 없고, 이력이 절대 어긋나지 않습니다. 실운영 규모로 커지면 아래 3단계로 바꿉니다.

### SCD2를 실운영 규모로 올릴 때

1. `materialized='incremental'`, `unique_key='product_sk'`, `incremental_strategy='delete+insert'`
2. 새 버전이 생긴 상품만 대상으로 **닫기 패스**를 먼저 실행: `update dim set valid_to = :run_ts, is_current = false where is_current and product_key in (select product_key from changed)`
3. 늦게 도착한 관측(late-arriving)은 `lookback_hours` 파라미터로 최근 N시간 버전을 지우고 다시 계산

## 3. 품질 게이트 = 서킷 브레이커

깨진 수집기는 **조용히 성공합니다.** 셀렉터가 바뀌어 25건 중 2건만 긁히면 dbt는 오류 없이 2건짜리 마트를 만듭니다. 그래서 "적재 전에" 판정합니다.

```
collect → [gate] ──fail──> halt (dbt skip) + alert      breaker=open
              └──pass──> load → dbt run → dbt test → digest
```

| 체크 | 심각도 | 기본 임계값 | 왜 이 체크인가 |
| --- | --- | --- | --- |
| `row_count_drop` | error | 직전 성공 실행 대비 80% 초과 감소 | 셀렉터 파손·페이지네이션 실패의 가장 흔한 신호 |
| `zero_price` | error | 가격 ≤ 0 인 행 0건 | 통화/파싱 회귀. 프리미엄 계산을 전부 망침 |
| `null_sku_rate` | error | 5% 초과 | 스키마 변경. SKU 없으면 이력·매칭 불가 |
| `duplicate_rate` | error | 1% 초과 | 재적재 로직 오류로 인한 이중 집계 |
| `unknown_status` | error | enum 밖 값 0건 | `Sold Out` 표기 변경을 놓치면 품절이 사라짐 |
| `price_spike` | warn | 중앙값의 10배 초과 | 소수점 시프트 버그. 실데이터에는 실제 고가 상품도 있어 차단 대신 경고 |
| `freshness` | error (live) | 26시간 | 원천이 안 들어왔는데 배치가 성공한 척 |

상태 기계:

* `closed` — 통과. Gold 승격 허용, baseline 갱신
* `open` — `failure_threshold`(기본 1) 도달. 승격 차단, `cooldown_minutes`(기본 30분) 동안 재시도도 차단
* `half_open` — 쿨다운이 지나면 다음 실행을 탐침(probe)으로 허용. 통과하면 `closed`
* 수동 복구: `python run_pipeline.py --stage gate --reset-breaker` (원인을 이미 고쳤을 때 쿨다운을 기다리지 않음)

baseline은 **마지막으로 통과한 실행의 파티션 건수**입니다. 실패한 실행은 baseline을 갱신하지 않으므로, 한 번 깨졌다가 회복되면 다시 정상 기준으로 비교합니다.

## 4. 매칭: 틀린 매칭보다 미매칭이 낫다

리셀 마켓은 공홈 SKU를 쓰지 않습니다. 그래서 3단 사다리:

1. `sku_exact` — 동일 SKU 또는 짧은 벤더 접두사(`KR-`) 제거 후 일치
2. `name_exact` — 정규화한 브랜드+사이즈+상품명 완전 일치 (**사이즈까지 같아야 함**)
3. `fuzzy_name` — 브랜드+사이즈 블록 안에서 토큰 Jaccard(0.65) + 문자열 시퀀스 유사도(0.35), 브랜드/색상 토큰 제거 후 비교

`fuzzy_name`은 임계값(0.86)을 넘고 **2등 후보와의 차이(0.03)도 확보**해야 채택합니다. 애매하면 버립니다. 잘못 붙은 매칭은 프리미엄을 조용히 오염시키지만, 미매칭은 커버리지 지표로 바로 드러나기 때문입니다. 실행 로그에 `matched 24 of 25 official rows ({'sku_exact': 20, ...})` 형태로 남습니다.

## 5. 랜디드 코스트: $180과 ₩329,000을 같은 저울에

```
landed_krw = price_krw × (1 + duty) × (1 + VAT) + shipping
duty       = 0                                if price_usd ≤ 150$ (목록통관 면세)
           = 카테고리 관세율 (의류/신발 13%, 잡화 8%)  otherwise
```

관세·부가세·배송 가정은 `dbt_project/seeds/tariff_rates.csv`, 환율은 `fx_rates.csv`에 두었습니다. SQL 안에 숫자를 박지 않으면 면접에서 "이 13% 근거가 뭐냐"에 파일을 열어 답할 수 있습니다.

## 6. 대안과 트레이드오프

| 선택 | 대안 | 왜 이쪽인가 |
| --- | --- | --- |
| DuckDB 단일 파일 | PostgreSQL/BigQuery | 집에서 `pip install`만으로 끝. 서버·과금·자격증명 0 |
| Python 매처 | dbt 패키지(`dbt-utils` fuzzy) | fuzzy 로직을 단위테스트하고 임계값을 근거와 함께 설명하려고. 대신 의존성 0 |
| JSONL 파티션 | Parquet | 사람이 `head`로 바로 읽을 수 있어 디버깅이 빠름. 컬럼이 커지면 Parquet + `read_parquet`로 전환 (로더만 바꾸면 됨) |
| 품질 게이트를 Python으로 | dbt tests만 | dbt test는 *적재 후*에 돈다. 깨진 파티션이 이미 마트에 들어간 뒤엔 늦다 |
| Airflow 2.9 standalone | MWAA/Cloud Composer | 로컬 재현성. DAG은 어디서든 동일 |

## 7. 확장 지점

* **수집**: 사이트별 어댑터만 추가 (`config/pipeline.yml`의 `sources`). 계약은 `SnapshotRecord` 하나
* **저장**: `bronze_loader.py`의 INSERT 문만 `read_parquet`/`COPY INTO`로 교체
* **모델**: `stg_*` 추가 → `mart_*` 추가. 테스트는 `schema.yml`에 선언적으로
* **알림**: `notifier.py`는 Slack webhook 또는 stdout. 텔레그램/이메일은 `send()`만 바꾸면 됨
* **오케스트레이션**: DAG 한 개 → 태스크 그룹/데이터셋 기반 스케줄로 확장 가능
