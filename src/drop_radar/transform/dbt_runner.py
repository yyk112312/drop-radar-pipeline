"""Thin wrapper around the dbt CLI so every entry point (local run, Airflow, CI) behaves the same."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from .. import config
from ..logging_utils import get_logger

log = get_logger("dbt")


@dataclass
class DbtResult:
    command: str
    ok: bool
    returncode: int
    duration_s: float
    log_path: str
    tail: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def find_dbt() -> str | None:
    found = shutil.which("dbt")
    if found:
        return found
    candidate = Path(sys.executable).parent / ("dbt.exe" if os.name == "nt" else "dbt")
    return str(candidate) if candidate.exists() else None


def dbt_available() -> bool:
    return find_dbt() is not None


def run_dbt(command: str, *, select: str | None = None, full_refresh: bool = False, extra: list[str] | None = None) -> DbtResult:
    """Run `dbt <command>` against the local DuckDB warehouse."""
    executable = find_dbt()
    if not executable:
        raise RuntimeError(
            "dbt is not installed in this environment. Install it with:\n"
            "    pip install -r requirements.txt\n"
            "or run the whole pipeline inside Docker: docker compose run --rm pipeline"
        )
    project_dir = config.dbt_project_dir()
    args = [
        executable,
        command,
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(project_dir),
        "--target",
        "dev",
        "--no-use-colors",
    ]
    if select:
        args += ["--select", select]
    if full_refresh:
        args.append("--full-refresh")
    if extra:
        args += extra

    env = dict(os.environ)
    env["DBT_PROFILES_DIR"] = str(project_dir)
    env["DROP_RADAR_WAREHOUSE"] = str(config.warehouse_path())
    env.setdefault("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
    env.setdefault("DBT_USE_COLORS", "false")

    log_dir = config.data_dir() / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%dT%H%M%S")
    log_path = log_dir / f"dbt_{command}_{stamp}.log"

    started = time.time()
    completed = subprocess.run(
        args,
        cwd=str(config.REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )
    duration = time.time() - started
    output = (completed.stdout or "") + (completed.stderr or "")
    log_path.write_text(output, encoding="utf-8")

    interesting = [
        line
        for line in output.splitlines()
        if any(marker in line for marker in ("Finished running", "Completed successfully", "PASS=", "ERROR", "Failure", "Done."))
    ]
    tail = "\n".join(interesting[-6:]) or output.strip().splitlines()[-1] if output.strip() else ""
    result = DbtResult(
        command=command,
        ok=completed.returncode == 0,
        returncode=completed.returncode,
        duration_s=round(duration, 2),
        log_path=str(log_path),
        tail=tail,
    )
    if result.ok:
        log.info("dbt %s ok in %ss — %s", command, result.duration_s, tail.replace("\n", " | "))
    else:
        log.error("dbt %s failed (rc=%s) — see %s", command, completed.returncode, log_path)
        log.error(tail)
    return result
