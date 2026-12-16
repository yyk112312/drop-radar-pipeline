"""End-to-end integration test: demo feed -> gate -> DuckDB -> dbt run/test -> marts.

Skipped when dbt is not installed (unit tests still run), so `pytest` is useful in both places.
"""

from __future__ import annotations

from datetime import datetime, timezone

import duckdb
import pytest

from drop_radar import config
from drop_radar.pipeline import run_all
from drop_radar.transform import dbt_runner

pytestmark = pytest.mark.integration

AS_OF = datetime(2026, 12, 16, 0, 0, tzinfo=timezone.utc)


def _query(sql: str):
    connection = duckdb.connect(str(config.warehouse_path()), read_only=True)
    try:
        return connection.execute(sql).fetchall()
    finally:
        connection.close()


@pytest.mark.skipif(not dbt_runner.dbt_available(), reason="dbt is not installed in this environment")
def test_full_pipeline_builds_marts_and_passes_tests(data_home):
    report = run_all(as_of=AS_OF, mode="demo", window_days=1, interval_hours=6, run_id="test-e2e")

    stages = {stage.name: stage for stage in report.stages}
    assert stages.keys() == {"extract", "gate", "load", "transform", "test", "notify"}
    assert all(stage.ok for stage in report.stages), report.to_dict()
    assert report.ok

    assert _query("select count(*) from raw.bronze_observations")[0][0] > 100
    assert _query("select count(*) from raw.product_match")[0][0] > 0
    assert _query("select count(*) from marts.dim_product_scd2")[0][0] > 0
    assert _query("select count(*) from marts.mart_drop_premium")[0][0] > 0
    assert _query("select count(*) from meta.dq_result")[0][0] > 0

    # SCD2 invariants on real output.
    assert _query(
        """
        select count(*) from (
            select product_key from marts.dim_product_scd2
            group by 1 having count(*) filter (where is_current) <> 1
        )
        """
    )[0][0] == 0
    assert _query("select count(*) from marts.dim_product_scd2 where valid_from >= valid_to")[0][0] == 0

    # No zero or negative price may reach the marts.
    assert _query(
        "select count(*) from marts.mart_drop_premium where landed_cost_krw <= 0 or official_price_krw <= 0"
    )[0][0] == 0


@pytest.mark.skipif(not dbt_runner.dbt_available(), reason="dbt is not installed in this environment")
def test_product_key_parity_between_python_and_sql(data_home):
    """The dbt macro and Python helper must produce identical keys, or the mart silently empties."""
    run_all(as_of=AS_OF, mode="demo", window_days=1, interval_hours=6, run_id="test-parity")
    mismatched = _query(
        """
        select count(*) from staging.stg_drops s
        join raw.bronze_observations b
          on b.sku = s.sku and b.source = 'official'
        where b.product_key <> s.product_key
        """
    )[0][0]
    assert mismatched == 0
