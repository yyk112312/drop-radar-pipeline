"""Resale feed reader (KREAM-style), disabled until credentials exist.

KREAM has no public, unauthenticated price API, and scraping a logged-in marketplace would be
both fragile and against its terms. So the resale side ships as a *contract* plus a working
parser, and stays off until a feed actually exists:

    export KREAM_FEED_URL=https://<partner feed endpoint>
    export KREAM_API_KEY=<key>

Expected payload (a normalised partner feed, documented here so the parser is testable):

    {"items": [
        {"sku": "KR-DZ5485-612-9", "name": "Nike Air Jordan 1 Retro High OG Chicago",
         "brand": "Nike", "size": "9", "price": 329000, "currency": "KRW",
         "url": "https://kream.co.kr/products/12345", "inStock": true}
    ]}

The same contract is what a marketplace partner feed, a price-aggregator subscription or your
own scraped table would hand over, which is the point: the pipeline is agnostic about where
resale prices come from.
"""

from __future__ import annotations

import os
from typing import Any

from ..models import RESALE, SnapshotRecord, iso, utc_now
from .errors import SourceUnavailable

def parse_partner_feed(
    payload: dict[str, Any],
    *,
    observed_at: str | None = None,
    source_name: str = "kream_feed",
) -> list[SnapshotRecord]:
    observed_at = observed_at or iso(utc_now())
    ingested_at = iso(utc_now())
    batch_id = f"live-{source_name}-{observed_at[:16].replace(':', '')}"
    records: list[SnapshotRecord] = []

    for item in payload.get("items") or []:
        try:
            price = float(item.get("price"))
        except (TypeError, ValueError):
            continue
        records.append(
            SnapshotRecord(
                source=RESALE,
                source_name=source_name,
                observed_at=observed_at,
                brand=str(item.get("brand", "")).strip(),
                product_name=str(item.get("name", "")).strip(),
                colorway=str(item.get("colorway", "")),
                size=str(item.get("size", "")),
                sku=(str(item["sku"]).strip() if item.get("sku") else None),
                category=str(item.get("category", "default")),
                status="in_stock" if item.get("inStock", True) else "sold_out",
                price=price,
                currency=str(item.get("currency", "KRW")).upper(),
                url=str(item.get("url", "")),
                ingested_at=ingested_at,
                batch_id=batch_id,
            )
        )
    return records


class KreamFeedSource:
    kind = "kream_feed"

    def __init__(self, *, name: str = "kream_feed", timeout: int = 30, **_: Any) -> None:
        self.source_name = name
        self.timeout = timeout
        self.feed_url = os.environ.get("KREAM_FEED_URL")
        self.api_key = os.environ.get("KREAM_API_KEY")

    def fetch(self, *, observed_at: str | None = None) -> list[SnapshotRecord]:
        if not self.feed_url or not self.api_key:
            raise SourceUnavailable(
                "resale feed is not configured: set KREAM_FEED_URL and KREAM_API_KEY "
                "(see src/drop_radar/extract/kream_source.py for the expected payload)"
            )
        import requests

        response = requests.get(
            self.feed_url,
            timeout=self.timeout,
            headers={"Authorization": f"Bearer {self.api_key}", "Accept": "application/json"},
        )
        if response.status_code != 200:
            raise SourceUnavailable(f"resale feed returned HTTP {response.status_code}")
        return parse_partner_feed(response.json(), observed_at=observed_at, source_name=self.source_name)
