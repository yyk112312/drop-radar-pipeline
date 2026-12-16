"""Bronze collector: the `extract_bronze` stage.

    # offline, deterministic, 7 days of history at 3h granularity
    python -m drop_radar.extract.collector --mode demo --as-of 2026-12-16T09:00:00+09:00

    # one real snapshot from the public Shopify feed
    python -m drop_radar.extract.collector --mode live --source official

    # demonstrate the circuit breaker
    python -m drop_radar.extract.collector --mode demo --fault zero_price

Writes KST-partitioned JSONL (`data/bronze/dt=/hr=/<source>.jsonl`) with an atomic overwrite
and a content-hash manifest, so re-running a task never duplicates a partition.
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

from .. import config
from ..logging_utils import get_logger
from ..models import SOURCES, iso, utc_now
from . import base
from .chromehearts_source import ChromeHeartsUsSource
from .errors import SourceUnavailable
from .kream_source import KreamFeedSource
from .mock_source import apply_fault, generate_snapshots, group_by_partition
from .shopify_source import ShopifyFeedSource

log = get_logger("collector")


@dataclass
class CollectSummary:
    mode: str
    as_of: str
    fault: str
    partitions: list[base.PartitionResult] = field(default_factory=list)
    rows_by_source: dict[str, int] = field(default_factory=dict)
    live_sources: list[str] = field(default_factory=list)

    @property
    def written(self) -> int:
        return sum(1 for part in self.partitions if part.status == "written")

    @property
    def skipped(self) -> int:
        return sum(1 for part in self.partitions if part.status == "skipped_identical")

    @property
    def total_rows(self) -> int:
        return sum(part.row_count for part in self.partitions)

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "as_of": self.as_of,
            "fault": self.fault,
            "partitions": [part.to_dict() for part in self.partitions],
            "rows_by_source": self.rows_by_source,
            "live_sources": self.live_sources,
            "written": self.written,
            "skipped_identical": self.skipped,
            "total_rows": self.total_rows,
        }


def _timezone() -> ZoneInfo:
    return ZoneInfo(config.load_config()["project"].get("timezone", "Asia/Seoul"))


def collect_demo(
    *,
    as_of: datetime,
    window_days: int | None = None,
    interval_hours: int | None = None,
    fault: str = "none",
    force: bool = False,
) -> CollectSummary:
    tz = _timezone()
    records = generate_snapshots(as_of=as_of, window_days=window_days, interval_hours=interval_hours)
    if not records:
        raise RuntimeError("demo generator produced no rows — check config/demo_catalog.json")

    buckets = group_by_partition(records, tz)
    summary = CollectSummary(mode="demo", as_of=iso(as_of), fault=fault)
    newest: dict[str, tuple[str, str]] = {}
    for (source, dt, hr) in buckets:
        if source not in newest or (dt, hr) > newest[source]:
            newest[source] = (dt, hr)

    for (source, dt, hr), rows in sorted(buckets.items()):
        if fault != "none" and newest[source] == (dt, hr):
            # A regression hits the newest snapshot, not the archived history.
            rows = apply_fault(rows, fault)
        result = base.write_partition(
            rows, source=source, dt=dt, hr=hr, base_dir=config.bronze_dir(), mode="demo", force=force
        )
        summary.partitions.append(result)
        summary.rows_by_source[source] = summary.rows_by_source.get(source, 0) + result.row_count

    log.info(
        "demo mode: %s partitions (%s written / %s unchanged), %s rows",
        len(summary.partitions),
        summary.written,
        summary.skipped,
        summary.total_rows,
    )
    return summary


def build_live_source(feed_config: dict[str, Any]) -> Any:
    kind = feed_config.get("kind")
    if kind == "shopify_feed":
        return ShopifyFeedSource(
            base_url=feed_config["base_url"],
            brand=feed_config.get("brand", ""),
            name=feed_config.get("name"),
            **{
                key: value
                for key, value in {
                    "page_limit": config.load_config()["collector"]["live"].get("page_limit"),
                    "max_pages": config.load_config()["collector"]["live"].get("max_pages"),
                    "timeout": config.load_config()["collector"]["live"].get("request_timeout_seconds"),
                    "polite_delay_seconds": config.load_config()["collector"]["live"].get("polite_delay_seconds"),
                    "user_agent": config.load_config()["collector"]["live"].get("user_agent"),
                }.items()
                if value is not None
            },
        )
    if kind == "chrome_hearts_demandware":
        return ChromeHeartsUsSource(base_url=feed_config["base_url"], name=feed_config.get("name"))
    if kind == "kream_feed":
        return KreamFeedSource(name=feed_config.get("name", "kream_feed"))
    raise ValueError(f"unknown feed kind: {kind!r}")


def collect_live(*, as_of: datetime, source_types: tuple[str, ...] = SOURCES) -> CollectSummary:
    tz = _timezone()
    observed_at = iso(as_of)
    summary = CollectSummary(mode="live", as_of=observed_at, fault="none")
    records_by_source: dict[str, list] = {}

    for source_type in source_types:
        for feed_config in config.enabled_sources(source_type):
            adapter = build_live_source(feed_config)
            try:
                rows = adapter.fetch(observed_at=observed_at)
            except SourceUnavailable as error:
                log.warning("%s skipped: %s", feed_config.get("name"), error)
                continue
            records_by_source.setdefault(source_type, []).extend(rows)
            summary.live_sources.append(feed_config.get("name", "?"))
            log.info("%s: %s rows", feed_config.get("name"), len(rows))

    if not records_by_source:
        raise RuntimeError(
            "no live feed produced rows. Enable a feed in config/pipeline.yml or use --mode demo."
        )

    for source, rows in records_by_source.items():
        buckets = group_by_partition(rows, tz)
        for (_source, dt, hr), bucket in sorted(buckets.items()):
            result = base.write_partition(
                bucket, source=source, dt=dt, hr=hr, base_dir=config.bronze_dir(), mode="live"
            )
            summary.partitions.append(result)
    summary.rows_by_source = {source: len(rows) for source, rows in records_by_source.items()}
    log.info("live mode: %s partitions, %s rows", len(summary.partitions), summary.total_rows)
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Collect bronze snapshots for drop-radar-pipeline")
    parser.add_argument("--mode", choices=["demo", "live"], default="demo")
    parser.add_argument("--as-of", default=None, help="ISO timestamp anchoring the run (default: now)")
    parser.add_argument("--window-days", type=int, default=None)
    parser.add_argument("--interval-hours", type=int, default=None)
    parser.add_argument("--fault", default="none", choices=["none", "row_drop", "zero_price", "null_sku", "price_spike"])
    parser.add_argument("--source", default="all", choices=["all", "official", "resale"])
    parser.add_argument("--force", action="store_true", help="rewrite partitions even when identical")
    args = parser.parse_args(argv)

    as_of = datetime.fromisoformat(args.as_of).astimezone(timezone.utc) if args.as_of else utc_now()
    config.ensure_dirs()

    if args.mode == "demo":
        summary = collect_demo(
            as_of=as_of,
            window_days=args.window_days,
            interval_hours=args.interval_hours,
            fault=args.fault,
            force=args.force,
        )
    else:
        source_types = SOURCES if args.source == "all" else (args.source,)
        summary = collect_live(as_of=as_of, source_types=source_types)

    log.info("bronze rows by source: %s", summary.rows_by_source)
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
