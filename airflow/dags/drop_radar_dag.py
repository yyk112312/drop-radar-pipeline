"""drop_radar — 발매·리셀 데이터 레이크하우스 DAG.

extract_bronze -> quality_gate_check -> dbt_run -> dbt_test -> notify_restock_or_alert

Design decisions worth reading before you edit:

* **Idempotent by partition.** `extract_bronze` writes `data/bronze/dt=/hr=/<source>.jsonl`
  atomically and skips the write when the content hash is unchanged, so a retry (or a manual
  re-run of yesterday) is a no-op instead of a duplicate. `{{ data_interval_start }}` — not
  `datetime.now()` — anchors the run, so replaying a window reproduces that window.
* **The gate is a real gate.** `quality_gate_check` exits non-zero when a check trips; Airflow
  then skips dbt_run/dbt_test, so Gold never gets promoted from a broken partition. The gate
  task has no retries on purpose: retrying a blocked partition just burns time.
* **The alert always runs.** `notify_restock_or_alert` uses `all_done`, so you get the digest on
  success and the circuit-breaker alert on failure, including the truncated-run case.
* **One active run at a time.** DuckDB is single-writer; `max_active_runs=1` keeps two runs from
  fighting over `data/warehouse.duckdb`.
* **`params.mode`** switches between the offline demo feed (`demo`, default — no network, no keys)
  and the live public feeds (`live`). Trigger with: `--conf '{"mode": "live"}'`.

Running locally: `docker compose up -d airflow` (http://localhost:8080, admin/admin), or
`airflow dags test drop_radar 2026-12-16` if you have Airflow installed.
"""

from __future__ import annotations

import os
from datetime import timedelta

from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

try:  # Airflow always ships pendulum; the fallback keeps the file importable outside it.
    import pendulum

    START = pendulum.datetime(2026, 12, 1, tz="Asia/Seoul")
except Exception:  # pragma: no cover
    from datetime import datetime, timezone

    START = datetime(2026, 12, 1, tzinfo=timezone.utc)

from airflow import DAG  # noqa: E402  (import after the timezone helper on purpose)

PROJECT_HOME = os.environ.get("DROP_RADAR_HOME", "/opt/drop-radar")
PYTHON = os.environ.get("DROP_RADAR_PYTHON", "python")
PIPELINE = f"cd {PROJECT_HOME} && {PYTHON} run_pipeline.py"

DEFAULT_ARGS = {
    "owner": "data-eng",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(minutes=20),
    "email_on_failure": False,
}

with DAG(
    dag_id="drop_radar",
    description="한정판 발매·리셀 수집 → 품질 게이트(서킷 브레이커) → dbt SCD2/마트 → 알림",
    doc_md=__doc__,
    start_date=START,
    schedule="0 */3 * * *",  # every 3h, matching the demo feed cadence
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    default_args=DEFAULT_ARGS,
    params={"mode": "demo", "window_days": 7, "fault": "none", "top_restocks": 5},
    tags=["drop-radar", "lakehouse", "dbt", "quality-gate"],
) as dag:

    start = EmptyOperator(task_id="start")

    extract_bronze = BashOperator(
        task_id="extract_bronze",
        bash_command=(
            f"{PIPELINE} --stage extract"
            " --mode {{ params.mode }}"
            " --as-of {{ data_interval_start.isoformat() }}"
            " --window-days {{ params.window_days }}"
            " --fault {{ params.fault }}"
        ),
        append_env=True,
        env={"DROP_RADAR_DEBUG": "0"},
    )

    quality_gate_check = BashOperator(
        task_id="quality_gate_check",
        bash_command=(
            f"{PIPELINE} --stage gate"
            " --mode {{ params.mode }}"
            " --as-of {{ data_interval_start.isoformat() }}"
            " --run-id {{ ts_nodash }}"
        ),
        # A blocked partition stays blocked on retry; let the operator fix the source instead.
        retries=0,
        execution_timeout=timedelta(minutes=10),
        doc_md="Runs the pre-load checks. Exit code 2 = circuit breaker open → dbt tasks are skipped.",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"{PIPELINE} --stage load && {PIPELINE} --stage transform",
        retries=1,
        execution_timeout=timedelta(minutes=20),
        doc_md="Loads raw/bronze (partition delete+insert) then dbt seed + run (staging → marts).",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"{PIPELINE} --stage test",
        retries=0,
        execution_timeout=timedelta(minutes=15),
        doc_md="dbt tests: not_null/unique/accepted_values/relationships + 5 singular tests (SCD2, prices).",
    )

    notify_restock_or_alert = BashOperator(
        task_id="notify_restock_or_alert",
        bash_command=f"{PIPELINE} --stage notify --run-id {{ ts_nodash }}",
        trigger_rule="all_done",  # digest on success, circuit-breaker alert on failure
        retries=1,
        execution_timeout=timedelta(minutes=5),
        doc_md="Restock digest + resale premium when healthy; failing checks and the blocked partition when not.",
    )

    end = EmptyOperator(task_id="end", trigger_rule="all_done")

    start >> extract_bronze >> quality_gate_check >> dbt_run >> dbt_test >> notify_restock_or_alert >> end
