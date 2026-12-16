"""Pre-load quality gate — the circuit breaker that protects the Gold layer.

The rule this implements: **a broken upstream looks exactly like a successful small run.** If a
selector breaks, prices parse to 0, or a SKU column disappears, dbt will happily build a mart
that is wrong but green. So before any promotion, the newest partition is measured against the
last partition that passed:

| check              | severity | default threshold                       |
|--------------------|----------|-----------------------------------------|
| row_count_drop     | error    | fail if a source loses > 80% of its rows |
| zero_price         | error    | any price <= 0                           |
| null_sku_rate      | error    | > 5% of rows have no SKU                 |
| duplicate_rate     | error    | > 1% duplicate (source, sku, size, ts)   |
| unknown_status     | error    | any availability value outside the enum  |
| price_spike        | warn     | any price > 10x the source median        |
| freshness          | error    | newest observation older than 26h (live) |

Outcome → `data/quality/<run_id>/quality_gate.json`, one row per check in
`meta.dq_result`, and a breaker state in `data/state/circuit_breaker.json`:

    closed    everything passed, Gold promotion allowed, baseline updated
    open      failure_threshold reached; promotion is blocked and the downstream DAG is skipped
    half_open after cooldown_minutes the next run is allowed through as a probe

The exit code is the contract with Airflow: 0 = promote, 1 = do not promote.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

import duckdb

from .. import config
from ..logging_utils import get_logger
from ..models import SOURCES, STATUSES, iso, utc_now
from . import base

log = get_logger("quality_gate")

ERROR = "error"
WARN = "warn"


@dataclass
class CheckOutcome:
    name: str
    severity: str
    passed: bool
    observed: Any
    threshold: Any
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class GateReport:
    run_id: str
    checked_at: str
    as_of: str
    mode: str
    promote: bool
    circuit_state: str
    checks: list[CheckOutcome] = field(default_factory=list)
    inputs: dict[str, Any] = field(default_factory=dict)
    baseline_updated: bool = False
    reason: str = ""

    @property
    def error_failures(self) -> list[CheckOutcome]:
        return [check for check in self.checks if check.severity == ERROR and not check.passed]

    @property
    def warnings(self) -> list[CheckOutcome]:
        return [check for check in self.checks if check.severity == WARN and not check.passed]

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "checked_at": self.checked_at,
            "as_of": self.as_of,
            "mode": self.mode,
            "promote": self.promote,
            "circuit_state": self.circuit_state,
            "reason": self.reason,
            "baseline_updated": self.baseline_updated,
            "inputs": self.inputs,
            "checks": [check.to_dict() for check in self.checks],
            "summary": {
                "total": len(self.checks),
                "passed": sum(1 for check in self.checks if check.passed),
                "errors": len(self.error_failures),
                "warnings": len(self.warnings),
            },
        }


# --------------------------------------------------------------------------- checks
def _duplicate_count(rows: list[dict]) -> int:
    seen: set[tuple] = set()
    duplicates = 0
    for row in rows:
        key = (
            row.get("source_name"),
            row.get("sku"),
            row.get("size"),
            row.get("observed_at"),
        )
        if key in seen:
            duplicates += 1
        seen.add(key)
    return duplicates


def _median_price(rows: list[dict]) -> float | None:
    prices = [float(row["price"]) for row in rows if row.get("price") not in (None, "")]
    return statistics.median(prices) if prices else None


def evaluate_checks(
    inputs: dict[str, dict[str, Any]],
    baseline: dict[str, dict[str, Any]],
    thresholds: dict[str, Any],
    *,
    mode: str,
    now: datetime,
) -> list[CheckOutcome]:
    """Pure function over already-read partitions — this is what the unit tests exercise."""
    checks: list[CheckOutcome] = []
    max_drop = float(thresholds.get("max_row_count_drop_pct", 0.80))
    max_null_sku = float(thresholds.get("max_null_sku_rate", 0.05))
    max_duplicate = float(thresholds.get("max_duplicate_rate", 0.01))
    max_staleness = int(thresholds.get("max_staleness_hours", 26))
    spike_multiple = float(thresholds.get("price_spike_multiple", 10))

    if not inputs:
        checks.append(
            CheckOutcome("inputs_present", ERROR, False, 0, ">= 1 source", "no bronze partition found for this run")
        )
        return checks

    for source, payload in sorted(inputs.items()):
        rows: list[dict] = payload["rows"]
        partition = f"dt={payload['dt']}/hr={payload['hr']}"
        checks.append(CheckOutcome("inputs_present", ERROR, True, len(rows), ">= 1 row", f"{source} {partition}"))

        previous = baseline.get(source)
        if previous:
            previous_rows = int(previous.get("rows", 0))
            current_rows = len(rows)
            drop_ratio = 0.0 if previous_rows == 0 else max(0.0, 1 - current_rows / previous_rows)
            checks.append(
                CheckOutcome(
                    f"row_count_drop[{source}]",
                    ERROR,
                    drop_ratio <= max_drop,
                    {"current_rows": current_rows, "baseline_rows": previous_rows, "drop_pct": round(drop_ratio, 4)},
                    f"<= {max_drop:.0%} drop",
                    f"{source}: {current_rows} rows vs {previous_rows} in last good run "
                    f"({partition} vs dt={previous.get('dt')}/hr={previous.get('hr')})",
                )
            )
        else:
            checks.append(
                CheckOutcome(
                    f"row_count_drop[{source}]",
                    ERROR,
                    True,
                    {"current_rows": len(rows), "baseline_rows": None},
                    f"<= {max_drop:.0%} drop",
                    f"{source}: no baseline yet (first run) — recorded as baseline",
                )
            )

        zero_priced = [row for row in rows if row.get("price") is not None and float(row["price"]) <= 0]
        checks.append(
            CheckOutcome(
                f"zero_price[{source}]",
                ERROR,
                not zero_priced,
                len(zero_priced),
                0,
                f"{source}: {len(zero_priced)} rows priced <= 0 (e.g. {zero_priced[0].get('sku') if zero_priced else '-'})",
            )
        )

        missing_price = [row for row in rows if row.get("price") in (None, "")]
        checks.append(
            CheckOutcome(
                f"missing_price[{source}]",
                WARN,
                not missing_price,
                len(missing_price),
                0,
                f"{source}: {len(missing_price)} rows have no parsed price",
            )
        )

        null_sku = [row for row in rows if not (row.get("sku") or "").strip()]
        null_rate = len(null_sku) / len(rows) if rows else 0.0
        checks.append(
            CheckOutcome(
                f"null_sku_rate[{source}]",
                ERROR,
                null_rate <= max_null_sku,
                round(null_rate, 4),
                f"<= {max_null_sku:.0%}",
                f"{source}: {len(null_sku)}/{len(rows)} rows without SKU",
            )
        )

        duplicates = _duplicate_count(rows)
        duplicate_rate = duplicates / len(rows) if rows else 0.0
        checks.append(
            CheckOutcome(
                f"duplicate_rate[{source}]",
                ERROR,
                duplicate_rate <= max_duplicate,
                round(duplicate_rate, 4),
                f"<= {max_duplicate:.0%}",
                f"{source}: {duplicates} duplicate (sku, size, observed_at) rows",
            )
        )

        unknown = [row for row in rows if row.get("status") not in STATUSES]
        checks.append(
            CheckOutcome(
                f"unknown_status[{source}]",
                ERROR,
                not unknown,
                len(unknown),
                0,
                f"{source}: {len(unknown)} rows with an availability value outside {STATUSES}",
            )
        )

        median = _median_price(rows)
        spikes = [
            row
            for row in rows
            if median and row.get("price") is not None and float(row["price"]) > median * spike_multiple
        ]
        checks.append(
            CheckOutcome(
                f"price_spike[{source}]",
                WARN,
                not spikes,
                len(spikes),
                0,
                f"{source}: {len(spikes)} rows above {spike_multiple:g}x median ({median:,.0f})" if median else f"{source}: no prices",
            )
        )

        newest = max((row.get("observed_at", "") for row in rows), default="")
        if mode == "live":
            try:
                age_hours = (now - datetime.fromisoformat(newest)).total_seconds() / 3600
            except ValueError:
                age_hours = float("inf")
            checks.append(
                CheckOutcome(
                    f"freshness[{source}]",
                    ERROR,
                    age_hours <= max_staleness,
                    round(age_hours, 2),
                    f"<= {max_staleness}h",
                    f"{source}: newest observation {newest} is {age_hours:.1f}h old",
                )
            )
        else:
            checks.append(
                CheckOutcome(
                    f"freshness[{source}]",
                    WARN,
                    True,
                    "n/a",
                    f"<= {max_staleness}h",
                    f"{source}: skipped in demo mode (historical backfill)",
                )
            )

    return checks


# --------------------------------------------------------------------------- state
def _circuit_path():
    return config.state_dir() / "circuit_breaker.json"


def _baseline_path():
    return config.state_dir() / "gate_baseline.json"


def _read_json(path, default: dict) -> dict:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError):
        return dict(default)


def _write_json(path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def load_inputs(bronze_dir, sources=SOURCES) -> dict[str, dict[str, Any]]:
    latest = base.latest_partitions(bronze_dir, sources)
    inputs: dict[str, dict[str, Any]] = {}
    for source, (dt, hr, path) in sorted(latest.items()):
        rows = base.read_partition(path)
        inputs[source] = {
            "dt": dt,
            "hr": hr,
            "path": str(path),
            "rows": rows,
            "row_count": len(rows),
            "max_observed_at": max((row.get("observed_at", "") for row in rows), default=""),
        }
    return inputs


def _persist_dq_result(report: GateReport) -> None:
    """One row per check in `meta.dq_result`, so quality has history instead of a log line."""
    warehouse = config.warehouse_path()
    warehouse.parent.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(str(warehouse))
    try:
        connection.execute("CREATE SCHEMA IF NOT EXISTS meta")
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS meta.dq_result (
                run_id VARCHAR,
                checked_at TIMESTAMPTZ,
                mode VARCHAR,
                check_name VARCHAR,
                severity VARCHAR,
                passed BOOLEAN,
                observed VARCHAR,
                threshold VARCHAR,
                detail VARCHAR,
                promote BOOLEAN
            )
            """
        )
        rows = [
            (
                report.run_id,
                report.checked_at,
                report.mode,
                check.name,
                check.severity,
                check.passed,
                str(check.observed),
                str(check.threshold),
                check.detail,
                report.promote,
            )
            for check in report.checks
        ]
        connection.executemany(
            "INSERT INTO meta.dq_result VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            rows,
        )
    finally:
        connection.close()


def _save_report(report: GateReport) -> str:
    target = config.quality_dir() / report.run_id / "quality_gate.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(report.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
    return str(target)


def reset_breaker(reason: str = "manual reset") -> dict:
    """Close an open breaker by hand — the escape hatch after fixing a source.

    Airflow normally waits out `cooldown_minutes` and lets the next run act as a probe. When you
    already know the source is fixed, this closes the circuit immediately instead of waiting.
    """
    circuit = {
        "state": "closed",
        "consecutive_failures": 0,
        "opened_at": None,
        "last_failure_at": None,
        "reason": "",
        "last_success_at": None,
        "reset_at": iso(utc_now()),
        "reset_reason": reason,
    }
    config.ensure_dirs()
    _write_json(_circuit_path(), circuit)
    log.info("circuit breaker reset: %s", reason)
    return circuit


def run_gate(*, as_of: datetime | None = None, mode: str = "demo", run_id: str | None = None) -> GateReport:
    config.ensure_dirs()
    now = utc_now()
    as_of = as_of or now
    run_id = run_id or f"{now.strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex[:6]}"
    thresholds = config.load_config().get("quality_gate", {})
    failure_threshold = int(thresholds.get("failure_threshold", 1))
    cooldown_minutes = int(thresholds.get("cooldown_minutes", 30))

    baseline = _read_json(_baseline_path(), {"sources": {}})
    circuit = _read_json(
        _circuit_path(),
        {"state": "closed", "consecutive_failures": 0, "opened_at": None, "last_failure_at": None, "reason": ""},
    )
    inputs = load_inputs(config.bronze_dir())

    checks = evaluate_checks(
        {source: payload for source, payload in inputs.items()},
        baseline.get("sources", {}),
        thresholds,
        mode=mode,
        now=now,
    )
    errors = [check for check in checks if check.severity == ERROR and not check.passed]
    promote = not errors

    # ---- circuit breaker transition
    open_until: datetime | None = None
    if circuit.get("state") in {"open", "half_open"} and circuit.get("opened_at"):
        try:
            open_until = datetime.fromisoformat(circuit["opened_at"]) + timedelta(minutes=cooldown_minutes)
        except ValueError:
            open_until = None

    cooling_down = bool(open_until and now < open_until)
    if cooling_down:
        promote = False
        state = "open"
        reason = f"cool-down until {iso(open_until)}"
        circuit["consecutive_failures"] = circuit.get("consecutive_failures", 0)
    elif promote:
        state = "closed"
        reason = "all error-level checks passed"
        circuit = {
            "state": "closed",
            "consecutive_failures": 0,
            "opened_at": None,
            "last_failure_at": circuit.get("last_failure_at"),
            "reason": "",
            "last_success_at": iso(now),
        }
    else:
        failures = int(circuit.get("consecutive_failures", 0)) + 1
        state = "open" if failures >= failure_threshold else "half_open"
        reason = "; ".join(f"{check.name}: {check.detail}" for check in errors[:3])
        circuit = {
            "state": state,
            "consecutive_failures": failures,
            "opened_at": iso(now) if state == "open" else circuit.get("opened_at"),
            "last_failure_at": iso(now),
            "reason": reason,
            "last_success_at": circuit.get("last_success_at"),
        }

    baseline_updated = False
    if promote:
        _write_json(
            _baseline_path(),
            {
                "updated_at": iso(now),
                "sources": {
                    source: {
                        "dt": payload["dt"],
                        "hr": payload["hr"],
                        "rows": payload["row_count"],
                        "max_observed_at": payload["max_observed_at"],
                    }
                    for source, payload in inputs.items()
                },
            },
        )
        baseline_updated = True
    _write_json(_circuit_path(), circuit)

    report = GateReport(
        run_id=run_id,
        checked_at=iso(now),
        as_of=iso(as_of),
        mode=mode,
        promote=promote,
        circuit_state=state,
        checks=checks,
        inputs={
            source: {
                "dt": payload["dt"],
                "hr": payload["hr"],
                "rows": payload["row_count"],
                "max_observed_at": payload["max_observed_at"],
                "path": payload["path"],
            }
            for source, payload in inputs.items()
        },
        baseline_updated=baseline_updated,
        reason=reason,
    )
    _persist_dq_result(report)
    location = _save_report(report)

    if promote:
        log.info("gate PASSED (%s checks, %s warns) — promotion allowed", len(checks), len(report.warnings))
    else:
        log.error("gate BLOCKED (breaker=%s): %s", state, reason)
        for check in errors:
            log.error("  %s -> %s", check.name, check.detail)
    log.info("report: %s", location)
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Quality gate / circuit breaker for drop-radar-pipeline")
    parser.add_argument("--as-of", default=None)
    parser.add_argument("--mode", default="demo", choices=["demo", "live"])
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--reset-breaker", action="store_true", help="close an open breaker and exit")
    args = parser.parse_args(argv)
    if args.reset_breaker:
        reset_breaker("manual reset via CLI")
        return 0
    as_of = datetime.fromisoformat(args.as_of).astimezone(timezone.utc) if args.as_of else utc_now()
    report = run_gate(as_of=as_of, mode=args.mode, run_id=args.run_id)
    return 0 if report.promote else 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
