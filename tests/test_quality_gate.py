"""Quality gate checks and the circuit breaker state machine."""

from __future__ import annotations

import json
from datetime import datetime, timezone

import duckdb

from drop_radar import config
from drop_radar.extract import base, collector, quality_gate
from drop_radar.extract.mock_source import apply_fault, generate_snapshots, group_by_partition
from zoneinfo import ZoneInfo

AS_OF = datetime(2026, 12, 16, 0, 0, tzinfo=timezone.utc)
NOW = datetime(2026, 12, 16, 0, 30, tzinfo=timezone.utc)
THRESHOLDS = {
    "max_row_count_drop_pct": 0.80,
    "max_null_sku_rate": 0.05,
    "max_duplicate_rate": 0.01,
    "max_staleness_hours": 26,
    "price_spike_multiple": 10,
}


def _rows(count: int = 10, *, price: float = 100.0, sku: str | None = None, status: str = "in_stock") -> list[dict]:
    return [
        {
            "source": "official",
            "source_name": "demo_official",
            "sku": sku if sku is not None else f"SKU-{index}",
            "size": "M",
            "observed_at": "2026-12-16T00:00:00+00:00",
            "status": status,
            "price": price,
        }
        for index in range(count)
    ]


def _inputs(rows: list[dict], rows_resale: list[dict] | None = None) -> dict:
    payload = {"official": {"dt": "2026-12-16", "hr": "09", "rows": rows, "row_count": len(rows)}}
    if rows_resale is not None:
        payload["resale"] = {
            "dt": "2026-12-16",
            "hr": "09",
            "rows": rows_resale,
            "row_count": len(rows_resale),
        }
    return payload


def _check(checks, name):
    matches = [check for check in checks if check.name == name]
    assert matches, f"missing check {name}: {[c.name for c in checks]}"
    return matches[0]


def test_clean_partition_passes_every_error_check():
    checks = quality_gate.evaluate_checks(
        _inputs(_rows(10)), {"official": {"rows": 10}}, THRESHOLDS, mode="demo", now=NOW
    )
    assert [check.name for check in checks if check.severity == "error" and not check.passed] == []


def test_row_count_collapse_trips():
    checks = quality_gate.evaluate_checks(
        _inputs(_rows(2)), {"official": {"rows": 100}}, THRESHOLDS, mode="demo", now=NOW
    )
    assert not _check(checks, "row_count_drop[official]").passed


def test_mild_row_count_drop_does_not_trip():
    checks = quality_gate.evaluate_checks(
        _inputs(_rows(60)), {"official": {"rows": 100}}, THRESHOLDS, mode="demo", now=NOW
    )
    assert _check(checks, "row_count_drop[official]").passed


def test_zero_price_trips():
    checks = quality_gate.evaluate_checks(
        _inputs(_rows(10, price=0.0)), {"official": {"rows": 10}}, THRESHOLDS, mode="demo", now=NOW
    )
    assert not _check(checks, "zero_price[official]").passed


def test_null_sku_rate_trips_above_threshold():
    within_limit = _rows(20)
    within_limit[0]["sku"] = ""  # 1/20 = 5%, not above the 5% threshold
    passing = quality_gate.evaluate_checks(
        _inputs(within_limit), {"official": {"rows": 20}}, THRESHOLDS, mode="demo", now=NOW
    )
    assert _check(passing, "null_sku_rate[official]").passed

    over_limit = _rows(10)
    for row in over_limit[:2]:  # 2/10 = 20% > .05
        row["sku"] = None
    failing = quality_gate.evaluate_checks(
        _inputs(over_limit), {"official": {"rows": 10}}, THRESHOLDS, mode="demo", now=NOW
    )
    assert not _check(failing, "null_sku_rate[official]").passed


def test_duplicate_rate_trips():
    rows = _rows(10)
    rows[1] = dict(rows[0])
    checks = quality_gate.evaluate_checks(_inputs(rows), {"official": {"rows": 10}}, THRESHOLDS, mode="demo", now=NOW)
    assert not _check(checks, "duplicate_rate[official]").passed


def test_unknown_status_trips():
    checks = quality_gate.evaluate_checks(
        _inputs(_rows(10, status="SOLD-OUT-X")), {"official": {"rows": 10}}, THRESHOLDS, mode="demo", now=NOW
    )
    assert not _check(checks, "unknown_status[official]").passed


def test_price_spike_is_only_a_warning():
    rows = _rows(10)
    rows[0]["price"] = 1_000_000.0
    checks = quality_gate.evaluate_checks(_inputs(rows), {"official": {"rows": 10}}, THRESHOLDS, mode="demo", now=NOW)
    spike = _check(checks, "price_spike[official]")
    assert spike.severity == "warn" and not spike.passed


def test_empty_inputs_trip():
    checks = quality_gate.evaluate_checks({}, {}, THRESHOLDS, mode="demo", now=NOW)
    assert [check.name for check in checks] == ["inputs_present"]
    assert not checks[0].passed


def test_freshness_only_blocks_live_mode():
    stale = _rows(5)
    for row in stale:
        row["observed_at"] = "2026-12-10T00:00:00+00:00"
    demo = quality_gate.evaluate_checks(_inputs(stale), {"official": {"rows": 5}}, THRESHOLDS, mode="demo", now=NOW)
    live = quality_gate.evaluate_checks(_inputs(stale), {"official": {"rows": 5}}, THRESHOLDS, mode="live", now=NOW)
    assert _check(demo, "freshness[official]").passed
    assert not _check(live, "freshness[official]").passed


# --------------------------------------------------------------------------- breaker
def _write_newest_partition(fault: str | None) -> None:
    tz = ZoneInfo("Asia/Seoul")
    records = generate_snapshots(as_of=AS_OF, window_days=1, interval_hours=6)
    buckets = group_by_partition(records, tz)
    newest = {}
    for source, dt, hr in buckets:
        if source not in newest or (dt, hr) > newest[source]:
            newest[source] = (dt, hr)
    for (source, dt, hr), rows in buckets.items():
        if newest[source] == (dt, hr) and fault:
            rows = apply_fault(rows, fault)
        base.write_partition(rows, source=source, dt=dt, hr=hr, base_dir=config.bronze_dir(), force=True)


def test_breaker_opens_on_failure_and_blocks_until_reset(data_home):
    _write_newest_partition(None)
    first = quality_gate.run_gate(as_of=AS_OF, mode="demo", run_id="test-1")
    assert first.promote and first.circuit_state == "closed"

    _write_newest_partition("zero_price")
    tripped = quality_gate.run_gate(as_of=AS_OF, mode="demo", run_id="test-2")
    assert not tripped.promote
    assert tripped.circuit_state == "open"
    assert {check.name for check in tripped.error_failures} == {"zero_price[official]", "zero_price[resale]"}
    assert tripped.baseline_updated is False

    circuit = json.loads((config.state_dir() / "circuit_breaker.json").read_text(encoding="utf-8"))
    assert circuit["state"] == "open" and circuit["consecutive_failures"] == 1

    # Source fixed, but the breaker is still inside its cool-down window.
    _write_newest_partition(None)
    cooling = quality_gate.run_gate(as_of=AS_OF, mode="demo", run_id="test-3")
    assert not cooling.promote
    assert cooling.circuit_state == "open"
    assert "cool-down" in cooling.reason
    assert not cooling.error_failures  # checks pass; the breaker itself is what blocks

    quality_gate.reset_breaker("test")
    recovered = quality_gate.run_gate(as_of=AS_OF, mode="demo", run_id="test-4")
    assert recovered.promote and recovered.circuit_state == "closed"

    # Every check of every run was persisted to meta.dq_result.
    connection = duckdb.connect(str(config.warehouse_path()), read_only=True)
    try:
        runs = connection.execute("select count(distinct run_id) from meta.dq_result").fetchone()[0]
        rows = connection.execute("select count(*) from meta.dq_result").fetchone()[0]
    finally:
        connection.close()
    assert runs == 4
    assert rows > 4
