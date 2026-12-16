"""Partitioned, idempotent writes to the Bronze/Silver data lake.

Layout (Hive-style, KST based):

    data/bronze/dt=2026-12-16/hr=09/official.jsonl
    data/bronze/dt=2026-12-16/hr=09/resale.jsonl
    data/bronze/_manifest/2026-12-16T09__official.json

The same `(dt, hr, source)` is always overwritten atomically, and the manifest keeps the
SHA-256 of what was written, so a retried Airflow task (or a re-run by hand) is a no-op when
the payload is identical. That is the whole idempotency story of the collector: replaying a
task can never duplicate a partition.
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Iterator, Sequence

from ..models import iso, utc_now


@dataclass(frozen=True)
class PartitionResult:
    source: str
    dt: str
    hr: str
    path: str
    row_count: int
    content_hash: str
    status: str  # written | skipped_identical

    def to_dict(self) -> dict:
        return {
            "source": self.source,
            "dt": self.dt,
            "hr": self.hr,
            "path": self.path,
            "row_count": self.row_count,
            "content_hash": self.content_hash,
            "status": self.status,
        }


def partition_dir(base_dir: Path, source: str, dt: str, hr: str) -> Path:
    return Path(base_dir) / f"dt={dt}" / f"hr={hr}"


def partition_file(base_dir: Path, source: str, dt: str, hr: str) -> Path:
    return partition_dir(base_dir, source, dt, hr) / f"{source}.jsonl"


def manifest_path(base_dir: Path, source: str, dt: str, hr: str) -> Path:
    return Path(base_dir) / "_manifest" / f"{dt}T{hr}__{source}.json"


def _serialise(records: Sequence[Any], sort_key) -> tuple[str, str, int]:
    ordered = sorted(records, key=sort_key)
    lines = [record.to_json() for record in ordered]
    payload = "\n".join(lines) + ("\n" if lines else "")
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    return payload, digest, len(lines)


def _snapshot_sort_key(record: Any) -> tuple:
    return (record.product_key, record.size, record.observed_at, record.source_name)


def write_partition(
    records: Sequence[Any],
    *,
    source: str,
    dt: str,
    hr: str,
    base_dir: Path,
    mode: str = "demo",
    force: bool = False,
    sort_key=None,
) -> PartitionResult:
    """Write one hourly partition atomically; skip when the payload hash is unchanged."""
    target = partition_file(base_dir, source, dt, hr)
    payload, digest, row_count = _serialise(records, sort_key or _snapshot_sort_key)
    manifest = manifest_path(base_dir, source, dt, hr)

    if not force and target.exists() and manifest.exists():
        try:
            previous = json.loads(manifest.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            previous = {}
        if previous.get("content_hash") == digest:
            return PartitionResult(source, dt, hr, str(target), row_count, digest, "skipped_identical")

    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(".jsonl.tmp")
    tmp.write_text(payload, encoding="utf-8")
    os.replace(tmp, target)

    manifest.parent.mkdir(parents=True, exist_ok=True)
    manifest.write_text(
        json.dumps(
            {
                "source": source,
                "dt": dt,
                "hr": hr,
                "row_count": row_count,
                "content_hash": digest,
                "mode": mode,
                "writer": "drop-radar-pipeline/0.1",
                "written_at": iso(utc_now()),
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    return PartitionResult(source, dt, hr, str(target), row_count, digest, "written")


def read_partition(path: Path) -> list[dict]:
    rows: list[dict] = []
    with Path(path).open("r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def iter_partitions(base_dir: Path, source: str | None = None) -> Iterator[tuple[str, str, str, Path]]:
    """Yield `(source, dt, hr, path)` in chronological order."""
    root = Path(base_dir)
    if not root.exists():
        return
    found: list[tuple[str, str, str, Path]] = []
    for dt_dir in sorted(root.glob("dt=*")):
        dt = dt_dir.name.split("=", 1)[1]
        for hr_dir in sorted(dt_dir.glob("hr=*")):
            hr = hr_dir.name.split("=", 1)[1]
            for file in sorted(hr_dir.glob("*.jsonl")):
                file_source = file.stem
                if source and file_source != source:
                    continue
                found.append((file_source, dt, hr, file))
    yield from found


def latest_partitions(base_dir: Path, sources: Iterable[str] | None = None) -> dict[str, tuple[str, str, Path]]:
    """Newest `(dt, hr)` partition file per source."""
    wanted = set(sources) if sources else None
    latest: dict[str, tuple[str, str, Path]] = {}
    for source, dt, hr, path in iter_partitions(base_dir):
        if wanted and source not in wanted:
            continue
        current = latest.get(source)
        if current is None or (dt, hr) > (current[0], current[1]):
            latest[source] = (dt, hr, path)
    return latest


def partition_kst_stamp(moment: datetime, tz) -> tuple[str, str]:
    local = moment.astimezone(tz)
    return local.strftime("%Y-%m-%d"), f"{local.hour:02d}"
