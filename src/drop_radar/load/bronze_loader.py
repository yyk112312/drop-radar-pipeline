"""Bronze/Silver -> DuckDB raw schema loader.

Design notes:

* DuckDB is the only "warehouse" needed. `data/warehouse.duckdb` holds three schemas —
  `raw` (this loader), `staging` and `marts` (dbt), plus `meta.dq_result` (quality gate).
* Loads are **partition-scoped delete + insert**. Re-running a day, or backfilling it after a
  fix, replaces exactly that partition and nothing else.
* `raw.load_manifest` keeps the SHA-256 of every file already loaded, so an unchanged file is
  skipped. That makes the loader safe to call on every Airflow retry.
"""

from __future__ import annotations

import hashlib
import sys
from dataclasses import asdict, dataclass, field
from typing import Any

import duckdb

from .. import config
from ..logging_utils import get_logger
from ..models import iso, utc_now
from ..extract import base

log = get_logger("loader")

DDL = [
    "CREATE SCHEMA IF NOT EXISTS raw",
    """
    CREATE TABLE IF NOT EXISTS raw.bronze_observations (
        source VARCHAR,
        source_name VARCHAR,
        observed_at TIMESTAMPTZ,
        brand VARCHAR,
        product_name VARCHAR,
        colorway VARCHAR,
        size VARCHAR,
        sku VARCHAR,
        category VARCHAR,
        status VARCHAR,
        price DOUBLE,
        currency VARCHAR,
        url VARCHAR,
        product_key VARCHAR,
        ingested_at TIMESTAMPTZ,
        batch_id VARCHAR,
        dt VARCHAR,
        hr VARCHAR,
        source_file VARCHAR,
        loaded_at TIMESTAMPTZ
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS raw.product_match (
        match_id VARCHAR,
        product_key VARCHAR,
        official_sku VARCHAR,
        official_brand VARCHAR,
        official_name VARCHAR,
        official_size VARCHAR,
        resale_sku VARCHAR,
        resale_brand VARCHAR,
        resale_name VARCHAR,
        resale_size VARCHAR,
        match_method VARCHAR,
        match_score DOUBLE,
        matched_at TIMESTAMPTZ,
        dt VARCHAR,
        source_file VARCHAR,
        loaded_at TIMESTAMPTZ
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS raw.load_manifest (
        file VARCHAR,
        content_hash VARCHAR,
        row_count BIGINT,
        table_name VARCHAR,
        dt VARCHAR,
        hr VARCHAR,
        status VARCHAR,
        loaded_at TIMESTAMPTZ
    )
    """,
]

BRONZE_INSERT = """
INSERT INTO raw.bronze_observations
SELECT
    CAST(source AS VARCHAR),
    CAST(source_name AS VARCHAR),
    CAST(observed_at AS TIMESTAMPTZ),
    CAST(brand AS VARCHAR),
    CAST(product_name AS VARCHAR),
    CAST(colorway AS VARCHAR),
    CAST(size AS VARCHAR),
    CAST(sku AS VARCHAR),
    CAST(category AS VARCHAR),
    CAST(status AS VARCHAR),
    TRY_CAST(price AS DOUBLE),
    CAST(currency AS VARCHAR),
    CAST(url AS VARCHAR),
    CAST(product_key AS VARCHAR),
    TRY_CAST(ingested_at AS TIMESTAMPTZ),
    CAST(batch_id AS VARCHAR),
    ? AS dt,
    ? AS hr,
    ? AS source_file,
    CAST(? AS TIMESTAMPTZ) AS loaded_at
FROM read_json_auto(?)
"""

MATCH_INSERT = """
INSERT INTO raw.product_match
SELECT
    CAST(match_id AS VARCHAR),
    CAST(product_key AS VARCHAR),
    CAST(official_sku AS VARCHAR),
    CAST(official_brand AS VARCHAR),
    CAST(official_name AS VARCHAR),
    CAST(official_size AS VARCHAR),
    CAST(resale_sku AS VARCHAR),
    CAST(resale_brand AS VARCHAR),
    CAST(resale_name AS VARCHAR),
    CAST(resale_size AS VARCHAR),
    CAST(match_method AS VARCHAR),
    TRY_CAST(match_score AS DOUBLE),
    TRY_CAST(matched_at AS TIMESTAMPTZ),
    ? AS dt,
    ? AS source_file,
    CAST(? AS TIMESTAMPTZ) AS loaded_at
FROM read_json_auto(?)
"""


@dataclass
class LoadStats:
    files_seen: int = 0
    files_loaded: int = 0
    files_skipped: int = 0
    rows_inserted: int = 0
    errors: list[str] = field(default_factory=list)
    tables: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def connect(read_only: bool = False) -> duckdb.DuckDBPyConnection:
    path = config.warehouse_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(path), read_only=read_only)


def ensure_schema(connection: duckdb.DuckDBPyConnection) -> None:
    for statement in DDL:
        connection.execute(statement)


def _file_hash(path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _already_loaded(connection: duckdb.DuckDBPyConnection, file_path: str, content_hash: str) -> bool:
    row = connection.execute(
        "SELECT status FROM raw.load_manifest WHERE file = ? AND content_hash = ? ORDER BY loaded_at DESC LIMIT 1",
        [file_path, content_hash],
    ).fetchone()
    return bool(row and row[0] == "loaded")


def _record_manifest(
    connection: duckdb.DuckDBPyConnection,
    *,
    file_path: str,
    content_hash: str,
    row_count: int,
    table_name: str,
    dt: str,
    hr: str,
    loaded_at: str,
) -> None:
    connection.execute(
        "DELETE FROM raw.load_manifest WHERE file = ?",
        [file_path],
    )
    connection.execute(
        "INSERT INTO raw.load_manifest VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        [file_path, content_hash, row_count, table_name, dt, hr, "loaded", loaded_at],
    )


def load_all() -> LoadStats:
    config.ensure_dirs()
    stats = LoadStats()
    loaded_at = iso(utc_now())
    connection = connect()
    try:
        ensure_schema(connection)

        for source, dt, hr, path in base.iter_partitions(config.bronze_dir()):
            stats.files_seen += 1
            file_path = str(path)
            content_hash = _file_hash(path)
            if _already_loaded(connection, file_path, content_hash):
                stats.files_skipped += 1
                continue
            with open(path, "r", encoding="utf-8") as handle:
                row_count = sum(1 for line in handle if line.strip())
            if row_count == 0:
                connection.execute(
                    "DELETE FROM raw.bronze_observations WHERE dt = ? AND hr = ? AND source = ?", [dt, hr, source]
                )
                _record_manifest(
                    connection,
                    file_path=file_path,
                    content_hash=content_hash,
                    row_count=0,
                    table_name="raw.bronze_observations",
                    dt=dt,
                    hr=hr,
                    loaded_at=loaded_at,
                )
                stats.files_loaded += 1
                continue
            try:
                connection.execute("BEGIN TRANSACTION")
                connection.execute(
                    "DELETE FROM raw.bronze_observations WHERE dt = ? AND hr = ? AND source = ?", [dt, hr, source]
                )
                connection.execute(BRONZE_INSERT, [dt, hr, source, loaded_at, file_path])
                _record_manifest(
                    connection,
                    file_path=file_path,
                    content_hash=content_hash,
                    row_count=row_count,
                    table_name="raw.bronze_observations",
                    dt=dt,
                    hr=hr,
                    loaded_at=loaded_at,
                )
                connection.execute("COMMIT")
                stats.files_loaded += 1
                stats.rows_inserted += row_count
                stats.tables["raw.bronze_observations"] = stats.tables.get("raw.bronze_observations", 0) + row_count
            except Exception as error:  # noqa: BLE001 - keep loading other partitions, report at the end
                connection.execute("ROLLBACK")
                message = f"{path}: {error}"
                log.warning("load failed %s", message)
                stats.errors.append(message)

        for _source, dt, hr, path in base.iter_partitions(config.silver_dir()):
            stats.files_seen += 1
            file_path = str(path)
            content_hash = _file_hash(path)
            if _already_loaded(connection, file_path, content_hash):
                stats.files_skipped += 1
                continue
            with open(path, "r", encoding="utf-8") as handle:
                row_count = sum(1 for line in handle if line.strip())
            if row_count == 0:
                continue
            try:
                connection.execute("BEGIN TRANSACTION")
                connection.execute("DELETE FROM raw.product_match WHERE dt = ?", [dt])
                connection.execute(MATCH_INSERT, [dt, "product_match", loaded_at, file_path])
                _record_manifest(
                    connection,
                    file_path=file_path,
                    content_hash=content_hash,
                    row_count=row_count,
                    table_name="raw.product_match",
                    dt=dt,
                    hr=hr,
                    loaded_at=loaded_at,
                )
                connection.execute("COMMIT")
                stats.files_loaded += 1
                stats.rows_inserted += row_count
                stats.tables["raw.product_match"] = stats.tables.get("raw.product_match", 0) + row_count
            except Exception as error:  # noqa: BLE001
                connection.execute("ROLLBACK")
                message = f"{path}: {error}"
                log.warning("load failed %s", message)
                stats.errors.append(message)
    finally:
        connection.close()

    log.info(
        "loaded %s files (%s unchanged), %s rows, errors=%s",
        stats.files_loaded,
        stats.files_skipped,
        stats.rows_inserted,
        len(stats.errors),
    )
    return stats


def table_counts() -> dict[str, int]:
    connection = connect(read_only=True)
    try:
        return {
            "raw.bronze_observations": connection.execute("select count(*) from raw.bronze_observations").fetchone()[0],
            "raw.product_match": connection.execute("select count(*) from raw.product_match").fetchone()[0],
        }
    finally:
        connection.close()


def main(argv: list[str] | None = None) -> int:
    stats = load_all()
    print(stats.to_dict())
    return 1 if stats.errors else 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
