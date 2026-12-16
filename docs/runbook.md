# 운영 런북 (장애 대응 · 백필 · 피드 추가)

## 1. 매일 확인하는 것 (3분)

```bash
# 1) 마지막 실행 요약
cat data/quality/$(ls -t data/quality | head -1)/pipeline_run.json | python -m json.tool | head -40

# 2) 게이트 이력 (최근 10회)
python - <<'PY'
import duckdb
con = duckdb.connect("data/warehouse.duckdb", read_only=True)
for row in con.execute("""
    select run_id, checked_at, mode, promote, circuit_state, count(*) filter (where not passed) as failed
    from meta.dq_result group by 1,2,3,4,5 order by checked_at desc limit 10
""").fetchall():
    print(row)
PY

# 3) 브레이커 상태
cat data/state/circuit_breaker.json
```

## 2. 게이트가 막았을 때 (triage 표)

| 실패 체크 | 가장 흔한 원인 | 확인 | 조치 |
| --- | --- | --- | --- |
| `row_count_drop` | 사이트 HTML/JSON 구조 변경, 페이지네이션 중단, 차단(429) | `head -3 data/bronze/$(ls -t data/bronze \| head -1)/*/official.jsonl` 로 실제 행 수 확인 | 파서/셀렉터 수정 → 같은 `--as-of`로 재실행 (파티션 덮어쓰기) |
| `zero_price` | 통화/로케일 변경, `price` 필드명 변경 | 원천 응답 1건 저장해서 필드 확인 | 파서 수정. 임시로 0원을 채워 넣지 말 것 (프리미엄 왜곡) |
| `null_sku_rate` | SKU 필드 삭제, variant 구조 변경 | `jq 'select(.sku==null)'` | 파서에서 대체 키 생성 규칙 확인 (`SHOPIFY-<product>-<variant>` 형태로 폴백) |
| `duplicate_rate` | 재적재 시 delete 범위 불일치 | `raw.bronze_observations` 그레인 확인 | 로더의 delete 조건(`dt`, `hr`, `source`) 확인 |
| `unknown_status` | `Sold Out` 표기 변경 | 상태값 distinct 조회 | `stg_*`의 CASE에 새 값 추가 |
| `price_spike` (warn) | 소수점 시프트, 실제 초고가 상품 | 중앙값과 비교 | warn이면 통과. 반복되면 임계값 근거 재검토 |
| `freshness` | 수집 잡이 안 돌았음, 타임존 오류 | `max(observed_at)` | 스케줄/타임존 확인 |

복구 순서:

```bash
# 1) 원인 수정 후 재수집 + 재판정 (같은 as-of를 쓰면 같은 파티션을 덮어쓴다)
python run_pipeline.py --as-of 2026-12-16T09:00:00+09:00

# 2) 쿨다운(30분)을 기다리지 않고 바로 열려면
python run_pipeline.py --as-of 2026-12-16T09:00:00+09:00 --reset-breaker
```

## 3. 백필 (과거 구간 다시 만들기)

```bash
# 하루 단위로 7일 백필 (데모 피드 기준)
python run_pipeline.py --as-of 2026-12-16T09:00:00+09:00 --window-days 30 --interval-hours 3

# 수집은 건너뛰고 변환만 다시 (모델 수정 후)
python run_pipeline.py --stage load && python run_pipeline.py --stage transform && python run_pipeline.py --stage test
```

* 파티션 단위 덮어쓰기이므로 몇 번을 돌려도 결과가 같습니다.
* 로더는 파일 해시가 같으면 건너뜁니다(`raw.load_manifest`). 강제로 다시 쓰려면 `--force`.

## 4. 피드 추가하기

1. `config/pipeline.yml`의 `sources.official` 또는 `sources.resale`에 항목 추가
   ```yaml
   - name: kith_us
     kind: shopify_feed        # 구현된 kind: shopify_feed | chrome_hearts_demandware | kream_feed
     enabled: true
     brand: Kith
     base_url: https://kith.com
   ```
2. 새 `kind`가 필요하면 `src/drop_radar/extract/`에 어댑터 추가 → `collector.build_live_source`에 등록.
   어댑터는 `fetch(observed_at=...) -> list[SnapshotRecord]`만 만족하면 됩니다.
3. 리셀 쪽이면 `matcher.py`의 브랜드/사이즈 정규화가 그 브랜드 표기를 처리하는지 확인 (`keys.py`).

## 5. 자주 나는 오류

| 증상 | 원인 | 해결 |
| --- | --- | --- |
| `dbt is not installed` (exit 3) | venv에 dbt 없음 | `pip install -r requirements.txt` 또는 `docker compose run --rm pipeline` |
| `IO Error: Could not set lock on file` | 두 프로세스가 동시에 `warehouse.duckdb` 사용 | 실행을 순차로. Airflow는 `max_active_runs=1`로 이미 막혀 있음 |
| `dbt run`이 `data/warehouse.duckdb`를 못 찾음 | repo 루트가 아닌 곳에서 실행 | 루트에서 실행하거나 `DROP_RADAR_WAREHOUSE=/abs/path` 지정 |
| 게이트가 계속 `cool-down` | 이전 실패 후 30분 이내 | `--reset-breaker` |
| Airflow UI 8080 접속 불가 | 컨테이너 초기화 중 | `docker compose logs -f airflow`, healthcheck 통과까지 대기 |

## 6. 비용 / 자원

* 로컬 전용: 클라우드 비용 0. DuckDB 파일 수 MB.
* Airflow 컨테이너 1개(약 1GB RAM 이상 권장), 파이프라인 1회 실행 15초 내외.
* 실데이터 모드 1회 호출 = 공개 피드 1~3 페이지 요청 (페이지 사이 1초 대기).
