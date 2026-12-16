#!/usr/bin/env python3
"""One-command entry point for drop-radar-pipeline.

    python run_pipeline.py                          # demo data, full Bronze -> Gold run
    python run_pipeline.py --fault zero_price       # trip the circuit breaker on purpose
    python run_pipeline.py --stage gate             # run one stage (what Airflow tasks call)
    python run_pipeline.py --mode live              # one real snapshot from the public feeds

Exit codes: 0 success, 1 stage failure, 2 halted by the quality gate, 3 dbt missing.
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

SRC = Path(__file__).resolve().parent / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from drop_radar import pipeline  # noqa: E402
from drop_radar.extract import quality_gate  # noqa: E402
from drop_radar.models import utc_now  # noqa: E402
from drop_radar.transform import dbt_runner  # noqa: E402


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="drop-radar-pipeline: Bronze -> Silver -> Gold with a quality gate")
    parser.add_argument("--stage", default="all", choices=["all", *pipeline.STAGES])
    parser.add_argument("--mode", default="demo", choices=["demo", "live"])
    parser.add_argument("--as-of", default=None, help="ISO timestamp anchoring the run (default: now)")
    parser.add_argument("--window-days", type=int, default=None, help="demo history window")
    parser.add_argument("--interval-hours", type=int, default=None, help="demo snapshot cadence")
    parser.add_argument(
        "--fault",
        default="none",
        choices=["none", "row_drop", "zero_price", "null_sku", "price_spike"],
        help="inject an upstream failure to demonstrate the circuit breaker",
    )
    parser.add_argument("--force", action="store_true", help="rewrite identical bronze partitions")
    parser.add_argument("--skip-dbt", action="store_true", help="stop after loading raw into DuckDB")
    parser.add_argument("--reset-breaker", action="store_true", help="close an open circuit breaker, then continue")
    parser.add_argument("--run-id", default=None)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    as_of = datetime.fromisoformat(args.as_of).astimezone(timezone.utc) if args.as_of else utc_now()
    run_id = args.run_id or utc_now().strftime("%Y%m%dT%H%M%S")

    needs_dbt = args.stage in ("all", "transform", "test") and not args.skip_dbt

    if needs_dbt and not dbt_runner.dbt_available():
        print(
            "dbt is not installed.\n"
            "  pip install -r requirements.txt\n"
            "  # or: docker compose run --rm pipeline\n"
            "  # or: python run_pipeline.py --skip-dbt  (Bronze + quality gate + raw load only)",
            file=sys.stderr,
        )
        return 3

    if args.reset_breaker:
        quality_gate.reset_breaker("manual reset from run_pipeline.py")

    if args.stage == "all":
        report = pipeline.run_all(
            as_of=as_of,
            mode=args.mode,
            window_days=args.window_days,
            interval_hours=args.interval_hours,
            fault=args.fault,
            force=args.force,
            skip_dbt=args.skip_dbt,
            run_id=run_id,
        )
        pipeline.print_report(report)
        if report.halted == "quality_gate":
            return 2
        return 0 if report.ok else 1

    try:
        if args.stage == "extract":
            detail = pipeline.stage_extract(
                as_of=as_of,
                mode=args.mode,
                window_days=args.window_days,
                interval_hours=args.interval_hours,
                fault=args.fault,
                force=args.force,
            )
        elif args.stage == "gate":
            detail = pipeline.stage_gate(as_of=as_of, mode=args.mode, run_id=run_id)
        elif args.stage == "load":
            detail = pipeline.stage_load()
        elif args.stage == "transform":
            detail = pipeline.stage_transform()
        elif args.stage == "test":
            detail = pipeline.stage_test()
        elif args.stage == "notify":
            detail = pipeline.stage_notify(run_id=run_id)
        else:  # pragma: no cover - argparse keeps this unreachable
            raise ValueError(args.stage)
    except Exception as error:  # noqa: BLE001 - CLI boundary
        print(f"stage {args.stage} failed: {error}", file=sys.stderr)
        return 2 if args.stage == "gate" else 1

    print(f"[{args.stage}] ok")
    if args.stage == "gate":
        print(f"  promote={detail.get('promote')} breaker={detail.get('circuit_state')} reason={detail.get('reason')}")
        return 0 if detail.get("promote") else 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
