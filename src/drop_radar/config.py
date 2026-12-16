"""Configuration and path resolution.

Every path in the project is derived from the repository root so the pipeline runs the same
way from a laptop, from Airflow in Docker, or from CI. `DROP_RADAR_DATA_DIR` and
`DROP_RADAR_WAREHOUSE` exist so tests can point at a temporary directory without touching
the working data set.
"""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_PATH = REPO_ROOT / "config" / "pipeline.yml"


@lru_cache(maxsize=4)
def load_config(path: str | Path | None = None) -> dict[str, Any]:
    """Load and cache `config/pipeline.yml`."""
    cfg_path = Path(path) if path else DEFAULT_CONFIG_PATH
    with cfg_path.open("r", encoding="utf-8") as handle:
        config = yaml.safe_load(handle) or {}
    config.setdefault("project", {})
    config.setdefault("paths", {})
    return config


def _resolve_configured(configured: str) -> Path:
    """Resolve a path from the config file, honouring DROP_RADAR_DATA_DIR for `data/...`."""
    configured_path = Path(configured)
    data_override = os.environ.get("DROP_RADAR_DATA_DIR")
    if data_override and str(configured_path).startswith("data/"):
        remainder = str(configured_path)[len("data/") :]
        return (Path(data_override) / remainder).resolve()
    if configured_path.is_absolute():
        return configured_path
    return (REPO_ROOT / configured_path).resolve()


def data_dir() -> Path:
    override = os.environ.get("DROP_RADAR_DATA_DIR")
    if override:
        return Path(override).resolve()
    return (REPO_ROOT / "data").resolve()


def _path_setting(key: str, fallback: str) -> Path:
    configured = load_config()["paths"].get(key, fallback)
    return _resolve_configured(configured)


def bronze_dir() -> Path:
    return _path_setting("bronze", "data/bronze")


def silver_dir() -> Path:
    return _path_setting("silver", "data/silver")


def quality_dir() -> Path:
    return _path_setting("quality", "data/quality")


def state_dir() -> Path:
    return _path_setting("state", "data/state")


def warehouse_path() -> Path:
    override = os.environ.get("DROP_RADAR_WAREHOUSE")
    if override:
        return Path(override).resolve()
    return _path_setting("warehouse", "data/warehouse.duckdb")


def dbt_project_dir() -> Path:
    return (REPO_ROOT / "dbt_project").resolve()


def catalog_path() -> Path:
    configured = load_config()["collector"]["demo"].get("catalog", "config/demo_catalog.json")
    path = Path(configured)
    return path if path.is_absolute() else (REPO_ROOT / path).resolve()


def source_configs(source: str) -> list[dict[str, Any]]:
    """Return the configured feeds for `official` or `resale`."""
    return list(load_config().get("sources", {}).get(source, []))


def enabled_sources(source: str) -> list[dict[str, Any]]:
    return [item for item in source_configs(source) if item.get("enabled", False)]


def ensure_dirs() -> None:
    for path in (bronze_dir(), silver_dir(), quality_dir(), state_dir()):
        path.mkdir(parents=True, exist_ok=True)
    warehouse_path().parent.mkdir(parents=True, exist_ok=True)
