"""Chrome Hearts US storefront reader (structure only, disabled by default).

Finding worth recording: `chromehearts.com` is **not** a Shopify storefront — it runs on
Salesforce Commerce Cloud (Demandware). There is no `products.json`; a GET of
`https://www.chromehearts.com/products.json` returns HTTP 404 with the Demandware page shell.
So the only legitimate path is to read the category listing pages and parse what they expose.

The parser below targets the two things such pages actually give you without executing the
site's JavaScript:

1. `<script type="application/ld+json">` blocks with `schema.org/Product` objects, whose
   `offers.availability` carries `InStock` / `OutOfStock`.
2. Product tiles carrying `data-pid` / `data-price` attributes, used as a fallback when a
   category page has no JSON-LD.

It is kept `enabled: false` in `config/pipeline.yml` because category HTML changes without
notice and a portfolio repository should not depend on a third-party DOM. Enable it and watch
the parse rate when you want real Chrome Hearts data; the output contract is identical to every
other feed, so nothing downstream changes.
"""

from __future__ import annotations

import json
import re
from typing import Any

from ..models import OFFICIAL, SnapshotRecord, iso, utc_now
from .errors import SourceUnavailable

_LD_JSON = re.compile(r'<script[^>]+type="application/ld\+json"[^>]*>(.*?)</script>', re.S | re.I)
_TILE = re.compile(r'<div[^>]+class="[^"]*product-tile[^"]*"[^>]*>', re.I)


def parse_listing_html(
    html: str,
    *,
    base_url: str,
    observed_at: str | None = None,
    source_name: str = "chrome_hearts_us",
) -> list[SnapshotRecord]:
    observed_at = observed_at or iso(utc_now())
    ingested_at = iso(utc_now())
    batch_id = f"live-{source_name}-{observed_at[:16].replace(':', '')}"
    records: list[SnapshotRecord] = []

    for payload in _LD_JSON.findall(html or ""):
        try:
            parsed = json.loads(payload.strip())
        except json.JSONDecodeError:
            continue
        items = parsed if isinstance(parsed, list) else [parsed]
        for item in items:
            if str(item.get("@type", "")).lower() != "product":
                continue
            offers = item.get("offers") or {}
            if isinstance(offers, list):
                offers = offers[0] if offers else {}
            availability = str(offers.get("availability", "")).lower()
            try:
                price = float(str(offers.get("price", "")).replace(",", ""))
            except ValueError:
                price = None
            sku = item.get("sku") or item.get("productID")
            records.append(
                SnapshotRecord(
                    source=OFFICIAL,
                    source_name=source_name,
                    observed_at=observed_at,
                    brand="Chrome Hearts",
                    product_name=str(item.get("name", "")).strip(),
                    colorway=str((item.get("color") or "")),
                    size=str((item.get("size") or "OS")),
                    sku=str(sku) if sku else None,
                    category=_guess_category(str(item.get("name", ""))),
                    status="in_stock" if "instock" in availability else "sold_out",
                    price=price,
                    currency=str(offers.get("priceCurrency", "USD")).upper(),
                    url=str(item.get("url") or base_url),
                    ingested_at=ingested_at,
                    batch_id=batch_id,
                )
            )

    if not records:
        # Fallback: attribute-level scraping of product tiles.
        for tile in _TILE.findall(html or ""):
            pid = _attr(tile, "data-pid")
            if not pid:
                continue
            name = _attr(tile, "data-name") or ""
            price_text = _attr(tile, "data-price")
            records.append(
                SnapshotRecord(
                    source=OFFICIAL,
                    source_name=source_name,
                    observed_at=observed_at,
                    brand="Chrome Hearts",
                    product_name=name,
                    colorway=_attr(tile, "data-color") or "",
                    size=_attr(tile, "data-size") or "OS",
                    sku=pid,
                    category=_guess_category(name),
                    status="sold_out" if _attr(tile, "data-available") in ("false", "0") else "in_stock",
                    price=float(price_text) if price_text and _price_ok(price_text) else None,
                    currency="USD",
                    url=base_url,
                    ingested_at=ingested_at,
                    batch_id=batch_id,
                )
            )
    return records


def _attr(tile: str, attribute: str) -> str | None:
    match = re.search(attribute + r'="([^"]*)"', tile, re.I)
    return match.group(1) if match else None


def _price_ok(value: str) -> bool:
    try:
        float(value)
        return True
    except ValueError:
        return False


def _guess_category(name: str) -> str:
    lowered = name.lower()
    for token, category in (
        ("ring", "accessory"),
        ("necklace", "accessory"),
        ("pendant", "accessory"),
        ("bracelet", "accessory"),
        ("belt", "accessory"),
        ("glasses", "accessory"),
        ("hoodie", "apparel"),
        ("tee", "apparel"),
        ("shirt", "apparel"),
        ("jacket", "apparel"),
        ("pants", "apparel"),
        ("cap", "headwear"),
        ("hat", "headwear"),
        ("beanie", "headwear"),
        ("boot", "footwear"),
        ("sneaker", "footwear"),
    ):
        if token in lowered:
            return category
    return "default"


class ChromeHeartsUsSource:
    """Fetches a category listing and hands the HTML to `parse_listing_html`."""

    kind = "chrome_hearts_demandware"

    def __init__(self, *, base_url: str, category_path: str = "/new-arrivals/", timeout: int = 30, **_: Any) -> None:
        self.base_url = base_url.rstrip("/")
        self.category_path = category_path
        self.timeout = timeout

    def fetch(self, *, observed_at: str | None = None) -> list[SnapshotRecord]:
        import requests

        url = f"{self.base_url}{self.category_path}"
        response = requests.get(url, timeout=self.timeout, headers={"User-Agent": "drop-radar-pipeline/0.1"})
        if response.status_code != 200:
            raise SourceUnavailable(f"{url} returned HTTP {response.status_code}")
        records = parse_listing_html(response.text, base_url=self.base_url, observed_at=observed_at)
        if not records:
            raise SourceUnavailable(
                f"{url} returned HTML but no products parsed — the category markup likely changed."
            )
        return records


__all__ = ["ChromeHeartsUsSource", "parse_listing_html"]
