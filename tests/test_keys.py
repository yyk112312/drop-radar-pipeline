"""The product_key contract: Python (collector/matcher) and SQL (dbt macro) must agree."""

from __future__ import annotations

from drop_radar.keys import brand_key, build_product_key, normalize_name, normalize_size, normalize_sku


def test_brand_key_handles_accents_and_spaces():
    assert brand_key("Chrome Hearts") == "chrome_hearts"
    assert brand_key("Stüssy") == "st_ssy"          # non-ASCII dropped, same as DuckDB's regexp
    assert brand_key("  New Balance  ") == "new_balance"
    assert brand_key("BAPE!") == "bape"


def test_product_key_is_stable_and_uppercases_sku():
    assert build_product_key("Chrome Hearts", "ch-fsr-8") == "chrome_hearts:CH-FSR-8"
    assert build_product_key("Chrome Hearts", " CH-FSR-8 ") == "chrome_hearts:CH-FSR-8"
    assert build_product_key(None, "X") == ":X"


def test_normalize_size_strips_vendor_noise():
    assert normalize_size("US 8") == "8"
    assert normalize_size("US 8.5") == "8.5"
    assert normalize_size("Size M") == "m"
    assert normalize_size("8 (265mm)") == "8"
    assert normalize_size("OS") == "os"
    assert normalize_size(None) == ""


def test_normalize_name_removes_punctuation_and_expands_ampersand():
    assert normalize_name('Air Jordan 1 Retro High OG "Chicago Lost & Found"') == (
        "air jordan 1 retro high og chicago lost and found"
    )
    assert normalize_name("Air Force 1 '07 Premium") == "air force 1 07 premium"


def test_normalize_sku():
    assert normalize_sku(" dz5485-612 ") == "DZ5485-612"
