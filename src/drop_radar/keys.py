"""Normalisation helpers shared by the collector, matcher and quality gate.

The `product_key` format is mirrored in dbt by the `product_key()` macro
(dbt_project/macros/product_key.sql). Both sides must stay byte-identical, which is what
`tests/test_keys.py` pins down.
"""

from __future__ import annotations

import re
import unicodedata

_NON_ALNUM = re.compile(r"[^a-z0-9]+")
_SIZE_NOISE = re.compile(r"\b(us|uk|eu|kr|size|사이즈|mm)\b", re.IGNORECASE)
_PUNCT = re.compile(r"[^0-9a-z가-힣\.\s]+")

# Colour words are noise when a resale listing appends them to the title.
_COLOR_WORDS = {
    "black",
    "white",
    "silver",
    "gold",
    "grey",
    "gray",
    "brown",
    "red",
    "blue",
    "green",
    "sail",
    "cream",
    "varsity",
    "hamilton",
    "university",
    "retro",
}


def brand_key(brand: str | None) -> str:
    """`Chrome Hearts` -> `chrome_hearts` (same result in DuckDB's regexp_replace)."""
    text = unicodedata.normalize("NFKC", (brand or "")).strip().lower()
    return _NON_ALNUM.sub("_", text).strip("_")


def build_product_key(brand: str | None, sku: str | None) -> str:
    """Canonical join key used across every layer: `<brand_key>:<UPPER_SKU>`."""
    return f"{brand_key(brand)}:{normalize_sku(sku)}"


def normalize_sku(sku: str | None) -> str:
    return re.sub(r"\s+", "", (sku or "").strip()).upper()


def normalize_size(size: str | None) -> str:
    """`US 8` -> `8`, `Size M` -> `m`, `8.5 (265mm)` -> `8.5`."""
    text = unicodedata.normalize("NFKC", (size or "")).strip().lower()
    text = _SIZE_NOISE.sub(" ", text)
    text = re.sub(r"\(.*?\)", " ", text)
    text = text.replace("size", " ")
    text = re.sub(r"[^0-9a-z\.]+", "", text) if re.search(r"\d", text) else re.sub(r"[^0-9a-z가-힣]+", "", text)
    return text.strip(".")


def normalize_name(name: str | None) -> str:
    """Lower-case, strip punctuation/quotes and collapse whitespace for matching."""
    text = unicodedata.normalize("NFKC", (name or "")).lower()
    text = text.replace("&", " and ").replace("'", "")
    text = _PUNCT.sub(" ", text)
    return re.sub(r"\s+", " ", text).strip()


def name_tokens(name: str | None) -> list[str]:
    """Meaningful tokens of a product name (colour words kept; they help disambiguate)."""
    return [token for token in normalize_name(name).split(" ") if token]


def strip_color_words(tokens: list[str]) -> list[str]:
    return [token for token in tokens if token not in _COLOR_WORDS]


def extract_size_token(name: str | None) -> str:
    """Pull a size out of a free-text title such as `... Hoodie size L`."""
    lowered = (name or "").lower()
    match = re.search(r"(?:size|사이즈)\s*([0-9]+(?:\.[0-9])?|[xsml]{1,3})\b", lowered)
    return match.group(1) if match else ""
