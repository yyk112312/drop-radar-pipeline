"""Stage orchestration: extract -> quality gate -> load -> dbt run -> dbt test -> notify.

Every stage is a separate function so Airflow can call them one task at a time
(`python run_pipeline.py --stage gate`), and so `--stage all` gives the one-command local run.
"""

from __future__ import annotations

import json
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime
from typing import Any

from . import config
from .extract import collector, matcher, quality_gate
from .load import bronze_loader
from .logging_utils import get_logger
from .models import iso, utc_now
from .notify import notifier
from .transform import dbt_runner

log = get_logger("pipeline")

STAGES = ("extract", "gate", "load", "transform", "test", "notify")


@dataclass
class StageResult:
    name: str
    ok: bool
    duration_s: float
    detail: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class RunReport:
    run_id: str
    mode: str
    as_of: str
    started_at: str
    stages: list[StageResult] = field(default_factory=list)
    halted: str = ""
    ok: bool = True

    def add(self, result: StageResult) -> None:
        self.stages.append(result)
        if not result.ok:
            self.ok = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "mode": self.mode,
            "as_of": self.as_of,
            "started_at": self.started_at,
            "finished_at": iso(utc_now()),
            "ok": self.ok,
            "halted": self.halted,
            "stages": [stage.to_dict() for stage in self.stages],
        }


def _timeit(name: str, func, *args, **kwargs) -> StageResult:
    started = time.time()
    try:
        detail = func(*args, **kwargs) or {}
        return StageResult(name, True, round(time.time() - started, 2), detail)
    except Exception as error:  # noqa: BLE001 - one failing stage must not kill the report
        log.exception("stage %s failed", name)
        return StageResult(name, False, round(time.time() - started, 2), {"error": str(error)})


def stage_extract(
    *,
    as_of: datetime,
    mode: str = "demo",
    window_days: int | None = None,
    interval_hours: int | None = None,
    fault: str = "none",
    force: bool = False,
) -> dict[str, Any]:
    if mode == "live":
        summary = collector.collect_live(as_of=as_of)
    else:
        summary = collector.collect_demo(
            as_of=as_of, window_days=window_days, interval_hours=interval_hours, fault=fault, force=force
        )
    match_outcome = matcher.run_match(as_of, window_days=window_days)
    return {
        "collect": summary.to_dict(),
        "match": match_outcome.stats.to_dict(),
    }


def stage_gate(*, as_of: datetime, mode: str = "demo", run_id: str | None = None) -> dict[str, Any]:
    report = quality_gate.run_gate(as_of=as_of, mode=mode, run_id=run_id)
    payload = report.to_dict()
    if not report.promote:
        log.error("quality gate blocked promotion — downstream stages must not run")
    return payload


def stage_load() -> dict[str, Any]:
    stats = bronze_loader.load_all()
    if stats.errors:
        raise RuntimeError(f"{len(stats.errors)} partition(s) failed to load: {stats.errors[:3]}")
    return stats.to_dict()


def stage_transform() -> dict[str, Any]:
    seed = dbt_runner.run_dbt("seed")
    if not seed.ok:
        raise RuntimeError(f"dbt seed failed — see {seed.log_path}")
    run = dbt_runner.run_dbt("run")
    if not run.ok:
        raise RuntimeError(f"dbt run failed — see {run.log_path}")
    return {"seed": seed.to_dict(), "run": run.to_dict()}


def stage_test() -> dict[str, Any]:
    result = dbt_runner.run_dbt("test")
    payload = result.to_dict()
    if not result.ok:
        raise RuntimeError(f"dbt test failed — see {result.log_path}")
    return payload


def stage_notify(*, run_id: str | None = None) -> dict[str, Any]:
    result = notifier.notify_stage(run_id=run_id)
    return result.to_dict()


def _gate_from(report: RunReport) -> dict[str, Any] | None:
    for stage in report.stages:
        if stage.name == "gate":
            return stage.detail
    return None


def run_all(
    *,
    as_of: datetime | None = None,
    mode: str = "demo",
    window_days: int | None = None,
    interval_hours: int | None = None,
    fault: str = "none",
    force: bool = False,
    skip_dbt: bool = False,
    run_id: str | None = None,
) -> RunReport:
    config.ensure_dirs()
    as_of = as_of or utc_now()
    run_id = run_id or f"{utc_now().strftime('%Y%m%dT%H%M%S')}"
    report = RunReport(run_id=run_id, mode=mode, as_of=iso(as_of), started_at=iso(utc_now()))

    report.add(
        _timeit(
            "extract",
            stage_extract,
            as_of=as_of,
            mode=mode,
            window_days=window_days,
            interval_hours=interval_hours,
            fault=fault,
            force=force,
        )
    )
    if not report.stages[-1].ok:
        return report

    report.add(_timeit("gate", stage_gate, as_of=as_of, mode=mode, run_id=run_id))
    gate = _gate_from(report) or {}
    if not gate.get("promote", False):
        report.halted = "quality_gate"
        log.error("halted before Gold promotion: %s", gate.get("reason"))
        report.add(_timeit("notify", stage_notify, run_id=run_id))
        return report

    report.add(_timeit("load", stage_load))
    if not report.stages[-1].ok:
        return report

    if skip_dbt:
        log.warning("--skip-dbt set: skipping dbt run/test")
    else:
        report.add(_timeit("transform", stage_transform))
        if not report.stages[-1].ok:
            return report
        report.add(_timeit("test", stage_test))
        if not report.stages[-1].ok:
            return report

    report.add(_timeit("notify", stage_notify, run_id=run_id))
    return report


def print_report(report: RunReport) -> None:
    rows = []
    for stage in report.stages:
        status = "OK" if stage.ok else "FAILED"
        rows.append(f"  {stage.name:<10} {status:<7} {stage.duration_s:>6.2f}s")
    print("\n=== drop-radar-pipeline run " + report.run_id + " ===")
    print(f"  mode={report.mode} as_of={report.as_of} halted={report.halted or '-'}")
    print("\n".join(rows))
    gate = _gate_from(report) or {}
    if gate:
        summary = gate.get("summary", {})
        print(f"  gate: promote={gate.get('promote')} breaker={gate.get('circuit_state')} checks={summary}")
    report_path = config.quality_dir() / report.run_id / "pipeline_run.json"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"  report: {report_path}")
    print(f"  warehouse: {config.warehouse_path()}")
