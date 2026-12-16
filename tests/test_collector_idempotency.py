"""Idempotency of the collector: replaying a window must not duplicate or rewrite data."""

from __future__ import annotations

from datetime import datetime, timezone

from drop_radar import config
from drop_radar.extract import base, collector
from drop_radar.models import SnapshotRecord

AS_OF = datetime(2026, 12, 16, 0, 0, tzinfo=timezone.utc)


def _record() -> SnapshotRecord:
    return SnapshotRecord(
        source="official",
        source_name="test",
        observed_at="2026-12-16T00:00:00+00:00",
        brand="A",
        product_name="Thing",
        colorway="Black",
        size="M",
        sku="1",
        category="apparel",
        status="in_stock",
        price=10.0,
        currency="USD",
        url="https://example.invalid/1",
        ingested_at="2026-12-16T00:00:00+00:00",
        batch_id="b1",
    )


def test_second_run_is_a_no_op(data_home):
    first = collector.collect_demo(as_of=AS_OF, window_days=1, interval_hours=6)
    second = collector.collect_demo(as_of=AS_OF, window_days=1, interval_hours=6)

    assert first.written == len(first.partitions)
    assert second.written == 0
    assert second.skipped == len(second.partitions)
    assert first.rows_by_source == second.rows_by_source


def test_fault_rewrites_only_the_newest_partition(data_home):
    collector.collect_demo(as_of=AS_OF, window_days=1, interval_hours=6)
    faulted = collector.collect_demo(as_of=AS_OF, window_days=1, interval_hours=6, fault="zero_price")

    assert faulted.written == 2  # official + resale, newest hour only
    assert faulted.skipped == len(faulted.partitions) - 2

    zero_priced = []
    for _dt, _hr, path in base.latest_partitions(config.bronze_dir()).values():
        for row in base.read_partition(path):
            if row["status"] == "in_stock":
                zero_priced.append(row["price"])
    assert zero_priced and all(price == 0 for price in zero_priced)


def test_partitions_are_addressed_by_kst_hour(data_home):
    collector.collect_demo(as_of=AS_OF, window_days=1, interval_hours=6)
    partitions = list(base.iter_partitions(config.bronze_dir()))
    assert partitions
    assert {source for source, *_ in partitions} == {"official", "resale"}
    assert all(dt.count("-") == 2 for _s, dt, _h, _p in partitions)


def test_write_partition_is_atomic_and_hash_guarded(tmp_path):
    first = base.write_partition([_record()], source="official", dt="2026-12-16", hr="09", base_dir=tmp_path)
    second = base.write_partition([_record()], source="official", dt="2026-12-16", hr="09", base_dir=tmp_path)
    forced = base.write_partition(
        [_record()], source="official", dt="2026-12-16", hr="09", base_dir=tmp_path, force=True
    )
    assert (first.status, second.status, forced.status) == ("written", "skipped_identical", "written")
    assert not (tmp_path / "dt=2026-12-16" / "hr=09" / "official.jsonl.tmp").exists()
    assert first.content_hash == second.content_hash
