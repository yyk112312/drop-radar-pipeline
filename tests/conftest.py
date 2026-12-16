"""Shared fixtures: every test gets its own data lake and warehouse, nothing touches ./data."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC = REPO_ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from drop_radar import config  # noqa: E402


@pytest.fixture()
def data_home(tmp_path, monkeypatch):
    """Isolate DROP_RADAR_DATA_DIR / DROP_RADAR_WAREHOUSE into a temp directory."""
    data_dir = tmp_path / "data"
    monkeypatch.setenv("DROP_RADAR_DATA_DIR", str(data_dir))
    monkeypatch.setenv("DROP_RADAR_WAREHOUSE", str(data_dir / "warehouse.duckdb"))
    config.ensure_dirs()
    yield data_dir
