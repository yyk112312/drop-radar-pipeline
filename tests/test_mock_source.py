"""Demo feed behaviour: deterministic, timeline-correct, and able to fail on purpose."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from drop_radar.extract.mock_source import apply_fault, generate_snapshots, load_catalog

AS_OF = datetime(2026, 12, 16, 0, 0, tzinfo=timezone.utc)


def test_generation_is_deterministic():
    first = generate_snapshots(as_of=AS_OF, window_days=1, interval_hours=6)
    second = generate_snapshots(as_of=AS_OF, window_days=1, interval_hours=6)
    assert [record.to_json() for record in first] == [record.to_json() for record in second]
    assert len(first) > 100


def test_only_declared_statuses_and_non_negative_prices():
    records = generate_snapshots(as_of=AS_OF, window_days=2, interval_hours=3)
    assert {record.status for record in records} <= {"in_stock", "sold_out"}
    assert all(record.price is not None and record.price > 0 for record in records)
    assert all(record.product_key for record in records)


def test_official_and_resale_price_scales():
    records = generate_snapshots(as_of=AS_OF, window_days=1, interval_hours=6)
    official = [record for record in records if record.source == "official"]
    resale = [record for record in records if record.source == "resale"]
    assert official and resale
    assert {record.currency for record in official} == {"USD"}
    assert {record.currency for record in resale} == {"KRW"}
    # KRW resale prices must be on a different scale than USD drop prices.
    assert min(record.price for record in resale) > max(record.price for record in official)


def test_restock_produces_a_sold_out_then_in_stock_sequence():
    records = generate_snapshots(as_of=AS_OF, window_days=7, interval_hours=3)
    dunk = [
        record
        for record in records
        if record.source == "official" and record.sku and record.sku.startswith("FZ5044-133")
    ]
    timeline = [record.status for record in sorted(dunk, key=lambda r: (r.sku, r.observed_at))]
    assert "in_stock" in timeline and "sold_out" in timeline
    # A restock means the state goes in_stock -> sold_out -> in_stock for at least one size.
    per_size: dict[str, list[str]] = {}
    for record in sorted(dunk, key=lambda r: r.observed_at):
        per_size.setdefault(record.sku, []).append(record.status)
    assert any(
        "in_stock" in states and states.index("in_stock") < len(states) - 1 and "in_stock" in states[states.index("sold_out"):]
        for states in per_size.values()
        if "sold_out" in states
    )


def test_catalog_covers_all_tariff_categories():
    categories = {product.category for product in load_catalog()}
    assert {"apparel", "footwear", "headwear", "accessory"} <= categories


@pytest.mark.parametrize(
    "fault, assertion",
    [
        ("row_drop", lambda records: len(records) < 60),
        ("zero_price", lambda records: any(record.price == 0 for record in records)),
        ("null_sku", lambda records: any(record.sku is None for record in records)),
        ("price_spike", lambda records: max(record.price for record in records) > 500_000),
    ],
)
def test_faults_are_recognisable(fault, assertion):
    records = generate_snapshots(as_of=AS_OF, window_days=1, interval_hours=6)
    assert assertion(apply_fault(records, fault))


def test_unknown_fault_raises():
    records = generate_snapshots(as_of=AS_OF, window_days=1, interval_hours=6)
    with pytest.raises(ValueError):
        apply_fault(records, "meteor")
