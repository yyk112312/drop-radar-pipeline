"""Deterministic offline feed generator.

Why a synthetic feed is part of the deliverable: a portfolio pipeline must run end to end on a
fresh clone with no API keys, no scraping and no network. This generator behaves like a real
drop feed — products appear at their drop time, sell out minutes-to-hours later, occasionally
restock, and their resale price drifts around a premium — while being a pure function of
(catalog, timestamp, seed). Re-running the same window produces byte-identical partitions,
which is what lets the collector's idempotency be tested.
"""

from __future__ import annotations

import json
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .. import config
from ..keys import normalize_size
from ..models import OFFICIAL, RESALE, SnapshotRecord, iso, utc_now


@dataclass(frozen=True)
class CatalogProduct:
    brand: str
    base_sku: str
    name: str
    colorway: str
    category: str
    official_price_usd: float
    sizes: tuple[str, ...]
    drop_offset_hours: int
    sellout_after_hours: int | None
    restock_after_hours: int | None
    second_sellout_after_hours: int | None
    resale_multiplier: float
    resale_volatility: float
    resale_sku_prefix: str = ""
    resale_name_style: str = "branded"  # branded | official
    no_resale: bool = False
    price_step: dict[str, Any] | None = None

    def sku_for(self, size: str) -> str:
        return f"{self.base_sku}-{normalize_size(size).upper()}"

    @property
    def resale_sku_prefix_for(self) -> str:
        return self.resale_sku_prefix

    def official_price_at(self, hours: float) -> float:
        if self.price_step and hours >= float(self.price_step["at_hours"]):
            return float(self.price_step["new_price_usd"])
        return self.official_price_usd

    def status_at(self, hours: float) -> str | None:
        """`None` means the product is not listed yet (pre-drop)."""
        if hours < self.drop_offset_hours:
            return None
        if self.sellout_after_hours is None:
            return "in_stock"
        sold_out_at = self.drop_offset_hours + self.sellout_after_hours
        if hours < sold_out_at:
            return "in_stock"
        if self.restock_after_hours is None:
            return "sold_out"
        restocked_at = sold_out_at + self.restock_after_hours
        if hours < restocked_at:
            return "sold_out"
        if self.second_sellout_after_hours is None:
            return "in_stock"
        second_sold_out = restocked_at + self.second_sellout_after_hours
        return "in_stock" if hours < second_sold_out else "sold_out"

    def has_restocked_by(self, hours: float) -> bool:
        if self.sellout_after_hours is None or self.restock_after_hours is None:
            return False
        return hours >= self.drop_offset_hours + self.sellout_after_hours + self.restock_after_hours


def load_catalog(path: Path | None = None) -> list[CatalogProduct]:
    catalog_file = Path(path) if path else config.catalog_path()
    raw = json.loads(catalog_file.read_text(encoding="utf-8"))
    products: list[CatalogProduct] = []
    for item in raw["products"]:
        products.append(
            CatalogProduct(
                brand=item["brand"],
                base_sku=item["base_sku"],
                name=item["name"],
                colorway=item.get("colorway", ""),
                category=item["category"],
                official_price_usd=float(item["official_price_usd"]),
                sizes=tuple(item["sizes"]),
                drop_offset_hours=int(item["drop_offset_hours"]),
                sellout_after_hours=item.get("sellout_after_hours"),
                restock_after_hours=item.get("restock_after_hours"),
                second_sellout_after_hours=item.get("second_sellout_after_hours"),
                resale_multiplier=float(item.get("resale_multiplier", 1.0)),
                resale_volatility=float(item.get("resale_volatility", 0.05)),
                resale_sku_prefix=item.get("resale_sku_prefix", ""),
                resale_name_style=item.get("resale_name_style", "branded"),
                no_resale=bool(item.get("no_resale", False)),
                price_step=item.get("price_step"),
            )
        )
    return products


def _resale_noise(seed_key: str, volatility: float) -> float:
    """Deterministic pseudo-noise in [-volatility, +volatility]."""
    rng = random.Random(seed_key)
    return rng.uniform(-volatility, volatility)


def _resale_price_krw(product: CatalogProduct, size: str, hours: float, fx_usd_krw: float) -> int:
    base_krw = product.official_price_at(hours) * fx_usd_krw
    drift = 0.03 * min(hours, 72) / 72.0  # slow upward drift as stock dries up
    noise = _resale_noise(f"{product.base_sku}|{size}|{int(hours)}", product.resale_volatility)
    price = base_krw * product.resale_multiplier * (1 + drift) * (1 + noise)
    return int(round(price / 100.0) * 100)


def generate_snapshots(
    *,
    as_of: datetime,
    window_days: int | None = None,
    interval_hours: int | None = None,
    catalog_path: Path | None = None,
    fx_usd_krw: float | None = None,
    sources: tuple[str, ...] = (OFFICIAL, RESALE),
) -> list[SnapshotRecord]:
    """Generate every snapshot in the window ending at `as_of` (UTC)."""
    demo_cfg = config.load_config()["collector"]["demo"]
    window_days = window_days or int(demo_cfg.get("window_days", 7))
    interval_hours = interval_hours or int(demo_cfg.get("interval_hours", 3))
    fx_rate = fx_usd_krw or float(demo_cfg.get("base_fx_usd_krw", config.load_config()["currency"]["default_fx_usd_krw"]))
    products = load_catalog(catalog_path)

    as_of = as_of.astimezone(timezone.utc)
    window_start = (as_of - timedelta(days=window_days)).replace(minute=0, second=0, microsecond=0)
    steps = int(window_days * 24 / interval_hours)
    records: list[SnapshotRecord] = []

    for step in range(steps + 1):
        observed_at_dt = window_start + timedelta(hours=step * interval_hours)
        if observed_at_dt > as_of:
            break
        observed_at = iso(observed_at_dt)
        # The demo feed is generated as if each snapshot were ingested the moment it was taken.
        # That keeps a replay byte-identical, which is what makes the collector's "skip when the
        # content hash is unchanged" path observable in the unit test.
        ingested_at = observed_at
        batch_id = f"demo-{observed_at_dt.strftime('%Y%m%dT%H%M')}"
        hours = step * interval_hours

        for product in products:
            official_status = product.status_at(hours)
            if official_status is None:
                continue
            official_price = product.official_price_at(hours)
            for size in product.sizes:
                sku = product.sku_for(size)
                if OFFICIAL in sources:
                    records.append(
                        SnapshotRecord(
                            source=OFFICIAL,
                            source_name="demo_official",
                            observed_at=observed_at,
                            brand=product.brand,
                            product_name=product.name,
                            colorway=product.colorway,
                            size=size,
                            sku=sku,
                            category=product.category,
                            status=official_status,
                            price=official_price,
                            currency="USD",
                            url=f"https://demo.drop-radar.local/products/{sku.lower()}",
                            ingested_at=ingested_at,
                            batch_id=batch_id,
                        )
                    )
                # Resale listings appear one interval after the drop and never sell out.
                if (
                    RESALE in sources
                    and not product.no_resale
                    and hours >= product.drop_offset_hours + interval_hours
                ):
                    resale_sku = f"{product.resale_sku_prefix}{sku}"
                    resale_name = (
                        product.name
                        if product.resale_name_style == "official"
                        else f"{product.brand} {product.name} {product.colorway}".strip()
                    )
                    records.append(
                        SnapshotRecord(
                            source=RESALE,
                            source_name="demo_resale",
                            observed_at=observed_at,
                            brand=product.brand,
                            product_name=resale_name,
                            colorway=product.colorway,
                            size=size,
                            sku=resale_sku,
                            category=product.category,
                            status="in_stock",
                            price=float(_resale_price_krw(product, size, hours, fx_rate)),
                            currency="KRW",
                            url=f"https://demo.drop-radar.local/resale/{resale_sku.lower()}",
                            ingested_at=ingested_at,
                            batch_id=batch_id,
                        )
                    )
    return records


def group_by_partition(records: list[SnapshotRecord], tz) -> dict[tuple[str, str, str], list[SnapshotRecord]]:
    """Group records into `(source, dt, hr)` buckets using the project timezone."""
    buckets: dict[tuple[str, str, str], list[SnapshotRecord]] = {}
    for record in records:
        local = datetime.fromisoformat(record.observed_at).astimezone(tz)
        key = (record.source, local.strftime("%Y-%m-%d"), f"{local.hour:02d}")
        buckets.setdefault(key, []).append(record)
    return buckets


def apply_fault(records: list[SnapshotRecord], fault: str | None) -> list[SnapshotRecord]:
    """Inject a realistic upstream failure so the quality gate can be demonstrated.

    `row_drop`     — feed loses 90% of its rows (the classic broken-selector failure)
    `zero_price`   — prices come back as 0 (currency/parse regression)
    `null_sku`     — SKU disappears from the payload (schema change)
    `price_spike`  — a decimal-shift bug (price x1000)
    """
    if not fault or fault == "none":
        return records
    if fault == "row_drop":
        keep = max(1, len(records) // 10)
        return sorted(records, key=lambda r: r.product_key)[:keep]
    if fault == "zero_price":
        return [
            SnapshotRecord(**{**record.to_dict(), "price": 0.0}) if record.status == "in_stock" else record
            for record in records
        ]
    if fault == "null_sku":
        return [
            SnapshotRecord(**{**record.to_dict(), "sku": None, "product_key": ""})
            if index % 3 == 0
            else record
            for index, record in enumerate(records)
        ]
    if fault == "price_spike":
        return [
            SnapshotRecord(**{**record.to_dict(), "price": float((record.price or 0) * 1000)})
            if record.price
            else record
            for record in records
        ]
    raise ValueError(f"unknown fault: {fault!r}")
