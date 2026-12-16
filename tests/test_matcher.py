"""Matching behaviour, including the two regression cases that matter most:

* two sizes of the same product must never be interchangeable (size-blind name matching);
* when the best candidate is already taken, the next best must be used, not dropped.
"""

from __future__ import annotations

from drop_radar.extract.matcher import match_observations, name_similarity, sku_similarity


def _official(sku: str, name: str, size: str, brand: str = "Nike") -> dict:
    from drop_radar.keys import build_product_key

    return {
        "source": "official",
        "brand": brand,
        "product_name": name,
        "size": size,
        "sku": sku,
        "product_key": build_product_key(brand, sku),
        "observed_at": "2026-12-16T00:00:00+00:00",
    }


def _resale(sku: str, name: str, size: str, brand: str = "Nike", price: float = 300_000) -> dict:
    return {
        "source": "resale",
        "brand": brand,
        "product_name": name,
        "size": size,
        "sku": sku,
        "price": price,
        "observed_at": "2026-12-16T00:00:00+00:00",
    }


def test_sku_similarity_cases():
    assert sku_similarity("DZ5485-612-9", "DZ5485-612-9") == 1.0
    assert sku_similarity("DZ5485-612-9", "KR-DZ5485-612-9") == 0.97
    assert sku_similarity("DZ5485-612-9", "KREAM24-DZ5485-612-9") is None  # long prefix: not a SKU match
    assert sku_similarity(None, "X") is None


def test_exact_sku_match_is_preferred():
    official = [_official("DZ5485-612-9", "Air Jordan 1 Retro High OG", "US 9")]
    resale = [_resale("DZ5485-612-9", "Nike Air Jordan 1 Retro High OG", "9")]
    outcome = match_observations(official, resale)
    assert outcome.stats.by_method == {"sku_exact": 1}
    assert outcome.matches[0].official_sku == "DZ5485-612-9"


def test_partial_name_similarity_still_matches_without_sku():
    official = [_official("BP-SHARK-M", "Shark Full Zip Hoodie", "M", brand="BAPE")]
    resale = [_resale("KREAM24-BP-SHARK-M", "BAPE Shark Full Zip Hoodie Black", "M", brand="BAPE")]
    outcome = match_observations(official, resale)
    assert outcome.stats.matched == 1
    assert outcome.matches[0].match_method == "fuzzy_name"
    assert outcome.matches[0].match_score >= 0.86


def test_sizes_are_not_interchangeable():
    """Regression: a size-blind name match used to pair a US 9 listing with the US 8 SKU."""
    official = [
        _official("M990GL6-8.5", "990v6 Made in USA", "US 8.5", brand="New Balance"),
        _official("M990GL6-9.5", "990v6 Made in USA", "US 9.5", brand="New Balance"),
    ]
    resale = [
        _resale("KREAM24-M990GL6-9.5", "990v6 Made in USA", "US 9.5", brand="New Balance"),
    ]
    outcome = match_observations(official, resale)
    assert len(outcome.matches) == 1
    assert outcome.matches[0].official_sku == "M990GL6-9.5"
    assert outcome.stats.unmatched_official == 1


def test_next_best_candidate_is_used_when_the_best_is_taken():
    official = [
        _official("A-1", "Same Product", "M"),
        _official("A-2", "Same Product", "M"),
    ]
    resale = [
        _resale("R-1", "Same Product", "M"),
        _resale("R-2", "Same Product", "M"),
    ]
    outcome = match_observations(official, resale)
    assert outcome.stats.matched == 2
    assert {match.official_sku for match in outcome.matches} == {"A-1", "A-2"}


def test_unrelated_products_stay_unmatched():
    official = [_official("X-1", "Wool Beanie", "OS")]
    resale = [_resale("R-9", "Leather Weekender Bag", "OS")]
    outcome = match_observations(official, resale)
    assert outcome.stats.matched == 0
    assert outcome.stats.unmatched_official == 1
    assert outcome.stats.unmatched_resale == 1


def test_name_similarity_applies_a_size_penalty():
    base = {"brand": "Nike", "product_name": "Air Force 1 '07 Premium"}
    same_size = name_similarity({**base, "size": "US 9"}, {**base, "size": "US 9"})
    other_size = name_similarity({**base, "size": "US 9"}, {**base, "size": "US 10"})
    assert same_size > other_size
