"""The two record contracts that cross layer boundaries: bronze observations and silver matches.

Keeping them as dataclasses (instead of ad-hoc dicts) means the JSONL written to the data lake,
the DuckDB loader and the unit tests all agree on field names and value domains.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any

from .keys import build_product_key

OFFICIAL = "official"
RESALE = "resale"
SOURCES = (OFFICIAL, RESALE)
STATUSES = ("in_stock", "sold_out")


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds")


@dataclass(frozen=True)
class SnapshotRecord:
    """One product-size observation from one feed at one point in time (bronze)."""

    source: str
    source_name: str
    observed_at: str
    brand: str
    product_name: str
    colorway: str
    size: str
    sku: str | None
    category: str
    status: str
    price: float | None
    currency: str
    url: str
    ingested_at: str
    batch_id: str
    product_key: str = field(default="")

    def __post_init__(self) -> None:
        if self.source not in SOURCES:
            raise ValueError(f"unknown source: {self.source!r}")
        if self.status not in STATUSES:
            raise ValueError(f"unknown status: {self.status!r}")
        if self.currency not in ("USD", "KRW"):
            raise ValueError(f"unknown currency: {self.currency!r}")
        if self.price is not None and self.price < 0:
            raise ValueError("price must not be negative")
        if not self.product_key and self.sku:
            object.__setattr__(self, "product_key", build_product_key(self.brand, self.sku))

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False, sort_keys=True)


@dataclass(frozen=True)
class MatchRecord:
    """A resolved link between an official SKU and a resale listing (silver)."""

    match_id: str
    product_key: str
    official_sku: str
    official_brand: str
    official_name: str
    official_size: str
    resale_sku: str
    resale_brand: str
    resale_name: str
    resale_size: str
    match_method: str  # sku_exact | name_exact | fuzzy_name
    match_score: float
    matched_at: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False, sort_keys=True)
