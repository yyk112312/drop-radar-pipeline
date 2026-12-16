"""Live feed reader for public Shopify storefronts (`<base_url>/products.json`).

Shopify exposes a read-only, unauthenticated product feed for every store front. It is the
cheapest legitimate way to get real drop data: prices, per-size availability and SKUs, with
no scraping of rendered HTML and no credentials. The feed is paginated (`limit` up to 250), so
the collector walks pages politely with a small delay.

Verified against https://www.stussy.com/products.json (see README "Live mode").
"""

from __future__ import annotations

import time
from typing import Any

import requests

from ..models import OFFICIAL, SnapshotRecord, iso, utc_now
from ..logging_utils import get_logger

log = get_logger("collector.shopify")

# Shopify `product_type` values are free text (stores even mix "Headwear" and "HEADWEAR"), so
# map them onto the tariff categories the warehouse uses. Anything unknown falls back to a
# keyword guess on the title, then to "default" and its generic duty rate.
CATEGORY_MAP = {
    "tops": "apparel",
    "shirts": "apparel",
    "tees": "apparel",
    "t-shirts": "apparel",
    "sweatshirts": "apparel",
    "sweaters": "apparel",
    "knitwear": "apparel",
    "knit/jersey": "apparel",
    "wovens": "apparel",
    "hoodies": "apparel",
    "jackets": "apparel",
    "outerwear": "apparel",
    "pants": "apparel",
    "bottoms": "apparel",
    "shorts": "apparel",
    "footwear": "footwear",
    "shoes": "footwear",
    "sneakers": "footwear",
    "headwear": "headwear",
    "hats": "headwear",
    "caps": "headwear",
    "beanies": "headwear",
    "accessories": "accessory",
    "jewelry": "accessory",
    "bags": "accessory",
}

TITLE_KEYWORDS = (
    ("ring", "accessory"),
    ("necklace", "accessory"),
    ("bracelet", "accessory"),
    ("belt", "accessory"),
    ("sunglasses", "accessory"),
    ("bag", "accessory"),
    ("cap", "headwear"),
    ("hat", "headwear"),
    ("beanie", "headwear"),
    ("bonnie", "headwear"),
    ("skullcap", "headwear"),
    ("shoe", "footwear"),
    ("sneaker", "footwear"),
    ("boot", "footwear"),
    ("hoodie", "apparel"),
    ("tee", "apparel"),
    ("shirt", "apparel"),
    ("jacket", "apparel"),
    ("sweater", "apparel"),
    ("pant", "apparel"),
    ("short", "apparel"),
)


class ShopifyFeedSource:
    kind = "shopify_feed"

    def __init__(
        self,
        *,
        base_url: str,
        brand: str,
        name: str | None = None,
        page_limit: int = 250,
        max_pages: int = 3,
        timeout: int = 30,
        polite_delay_seconds: float = 1.0,
        user_agent: str = "drop-radar-pipeline/0.1",
        session: requests.Session | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.brand = brand
        self.source_name = name or self.base_url.split("//")[-1].split("/")[0]
        self.page_limit = page_limit
        self.max_pages = max_pages
        self.timeout = timeout
        self.polite_delay_seconds = polite_delay_seconds
        self.user_agent = user_agent
        self.session = session or requests.Session()

    def fetch(self, *, observed_at: str | None = None) -> list[SnapshotRecord]:
        observed_at = observed_at or iso(utc_now())
        ingested_at = iso(utc_now())
        batch_id = f"live-{self.source_name}-{observed_at[:16].replace(':', '')}"
        records: list[SnapshotRecord] = []

        for page in range(1, self.max_pages + 1):
            url = f"{self.base_url}/products.json"
            params = {"limit": self.page_limit, "page": page}
            response = self.session.get(
                url,
                params=params,
                timeout=self.timeout,
                headers={"User-Agent": self.user_agent, "Accept": "application/json"},
            )
            if response.status_code != 200:
                log.warning("%s returned HTTP %s on page %s", self.source_name, response.status_code, page)
                break
            payload = response.json()
            products = payload.get("products") or []
            if not products:
                break
            for product in products:
                records.extend(self._parse_product(product, observed_at, ingested_at, batch_id))
            if len(products) < self.page_limit:
                break
            time.sleep(self.polite_delay_seconds)

        log.info("%s: %s rows from %s", self.source_name, len(records), self.base_url)
        return records

    # ---- parsing -------------------------------------------------------------
    def _parse_product(
        self, product: dict[str, Any], observed_at: str, ingested_at: str, batch_id: str
    ) -> list[SnapshotRecord]:
        title = (product.get("title") or "").strip()
        handle = product.get("handle") or ""
        category = self._category(product.get("product_type") or "", title)
        url = f"{self.base_url}/products/{handle}"
        rows: list[SnapshotRecord] = []
        for variant in product.get("variants") or []:
            size = self._variant_size(variant, product)
            sku = (variant.get("sku") or "").strip() or f"SHOPIFY-{product.get('id')}-{variant.get('id')}"
            try:
                price = float(variant.get("price"))
            except (TypeError, ValueError):
                price = None
            rows.append(
                SnapshotRecord(
                    source=OFFICIAL,
                    source_name=self.source_name,
                    observed_at=observed_at,
                    brand=self.brand,
                    product_name=title,
                    colorway=variant.get("title") or "",
                    size=size,
                    sku=sku,
                    category=category,
                    status="in_stock" if variant.get("available") else "sold_out",
                    price=price,
                    currency="USD",
                    url=url,
                    ingested_at=ingested_at,
                    batch_id=batch_id,
                )
            )
        return rows

    @staticmethod
    def _variant_size(variant: dict[str, Any], product: dict[str, Any]) -> str:
        options = product.get("options") or []
        option_names = [str(option.get("name", "")).lower() for option in options]
        for index, option_name in enumerate(option_names):
            if option_name in ("size", "sizes", "사이즈"):
                try:
                    return str(variant.get("option" + str(index + 1)) or "").strip()
                except Exception:  # pragma: no cover - defensive
                    return ""
        title = str(variant.get("title") or "").strip()
        if title.lower() in ("default title", "default", ""):
            return "OS"
        return title

    @staticmethod
    def _category(product_type: str, title: str = "") -> str:
        key = product_type.strip().lower()
        if key in CATEGORY_MAP:
            return CATEGORY_MAP[key]
        for token, category in CATEGORY_MAP.items():
            if token in key:
                return category
        lowered = title.lower()
        for token, category in TITLE_KEYWORDS:
            if token in lowered:
                return category
        return "default"


def build_source(feed_config: dict[str, Any], live_config: dict[str, Any]) -> ShopifyFeedSource:
    return ShopifyFeedSource(
        base_url=feed_config["base_url"],
        brand=feed_config.get("brand", ""),
        name=feed_config.get("name"),
        page_limit=int(live_config.get("page_limit", 250)),
        max_pages=int(live_config.get("max_pages", 3)),
        timeout=int(live_config.get("request_timeout_seconds", 30)),
        polite_delay_seconds=float(live_config.get("polite_delay_seconds", 1.0)),
        user_agent=live_config.get("user_agent", "drop-radar-pipeline/0.1"),
    )
