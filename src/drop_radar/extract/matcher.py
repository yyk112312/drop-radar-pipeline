"""Silver matcher: official drop SKU <-> resale listing.

Resale marketplaces never reuse the brand's SKU, and listings append colour, brand and size to
the title ("Chrome Hearts Forever Spacer Ring Silver 8"). So matching is a three-pass cascade,
cheapest and most reliable first:

    1. sku_exact   — identical SKU, or the resale SKU with a short vendor prefix (KR-…)
    2. name_exact  — same normalised brand + size + title
    3. fuzzy_name  — token/sequence similarity inside a brand+size block, accepted only when the
                     best candidate clears `fuzzy_threshold` *and* beats the runner-up by
                     `ambiguity_gap` (otherwise the pair is left unmatched on purpose)

Unmatched beats wrong: a false match silently corrupts the premium mart, an unmatched row only
loses coverage, and coverage is reported in the run log.

Output (silver layer): `data/silver/product_match/dt=YYYY-MM-DD/product_match.jsonl`.
"""

from __future__ import annotations

import argparse
import difflib
import hashlib
import sys
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

from .. import config
from ..keys import (
    brand_key,
    build_product_key,
    extract_size_token,
    name_tokens,
    normalize_name,
    normalize_size,
    normalize_sku,
    strip_color_words,
)
from ..logging_utils import get_logger
from ..models import MatchRecord, iso, utc_now
from . import base

log = get_logger("matcher")

_MAX_VENDOR_PREFIX = 6


@dataclass
class MatchStats:
    official_rows: int = 0
    resale_rows: int = 0
    matched: int = 0
    by_method: dict[str, int] = field(default_factory=dict)
    unmatched_official: int = 0
    unmatched_resale: int = 0
    ambiguous_rejected: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class MatchOutcome:
    matches: list[MatchRecord]
    stats: MatchStats


# --------------------------------------------------------------------------- similarity
def _brand_tokens(brand: str | None) -> set[str]:
    return {token for token in brand_key(brand).split("_") if token}


def _comparable_tokens(name: str | None, brand: str | None) -> list[str]:
    tokens = strip_color_words(name_tokens(name))
    brand_words = _brand_tokens(brand)
    return [token for token in tokens if token not in brand_words]


def _jaccard(a: list[str], b: list[str]) -> float:
    set_a, set_b = set(a), set(b)
    if not set_a or not set_b:
        return 0.0
    return len(set_a & set_b) / len(set_a | set_b)


def _sequence(a: str, b: str) -> float:
    if not a or not b:
        return 0.0
    return difflib.SequenceMatcher(None, a, b).ratio()


def name_similarity(official: dict, resale: dict) -> float:
    """0..1 blend of token overlap (order-insensitive) and character sequence (typos)."""
    official_tokens = _comparable_tokens(official.get("product_name"), official.get("brand"))
    resale_tokens = _comparable_tokens(resale.get("product_name"), resale.get("brand"))
    token_score = _jaccard(official_tokens, resale_tokens)
    sequence_score = _sequence(" ".join(official_tokens), " ".join(resale_tokens))
    score = 0.65 * token_score + 0.35 * sequence_score
    if normalize_size(official.get("size")) != normalize_size(resale.get("size")):
        score *= 0.90  # wrong size is a different product: allow, but only if the name is strong
    return round(score, 4)


def sku_similarity(official_sku: str | None, resale_sku: str | None) -> float | None:
    official, resale = normalize_sku(official_sku), normalize_sku(resale_sku)
    if not official or not resale:
        return None
    if official == resale:
        return 1.0
    if resale.endswith(official) and len(resale) - len(official) <= _MAX_VENDOR_PREFIX:
        return 0.97
    if official.endswith(resale) and len(official) - len(resale) <= _MAX_VENDOR_PREFIX:
        return 0.97
    return None


# --------------------------------------------------------------------------- matching
def _latest_by_key(rows: list[dict], key_fn) -> list[dict]:
    latest: dict[Any, dict] = {}
    for row in rows:
        key = key_fn(row)
        current = latest.get(key)
        if current is None or str(row.get("observed_at", "")) >= str(current.get("observed_at", "")):
            latest[key] = row
    return [latest[key] for key in sorted(latest, key=str)]


def match_observations(
    official_rows: list[dict],
    resale_rows: list[dict],
    *,
    fuzzy_threshold: float | None = None,
    ambiguity_gap: float | None = None,
    matched_at: str | None = None,
) -> MatchOutcome:
    matcher_cfg = config.load_config().get("matcher", {})
    fuzzy_threshold = float(fuzzy_threshold if fuzzy_threshold is not None else matcher_cfg.get("fuzzy_threshold", 0.86))
    ambiguity_gap = float(ambiguity_gap if ambiguity_gap is not None else matcher_cfg.get("ambiguity_gap", 0.03))
    matched_at = matched_at or iso(utc_now())

    official = _latest_by_key(
        official_rows,
        lambda row: (row.get("product_key") or build_product_key(row.get("brand"), row.get("sku")), normalize_size(row.get("size"))),
    )
    resale = _latest_by_key(
        resale_rows,
        lambda row: (normalize_sku(row.get("sku")), normalize_size(row.get("size"))),
    )
    stats = MatchStats(official_rows=len(official), resale_rows=len(resale))

    by_brand: dict[str, list[dict]] = {}
    for row in official:
        by_brand.setdefault(brand_key(row.get("brand")), []).append(row)

    # Candidate generation: rank every plausible official row per resale listing, then assign
    # greedily with a fallback. Two rules matter:
    #   * `name_exact` still requires the same size — otherwise two sizes of one product are
    #     interchangeable, which is the classic silent double-match.
    #   * when the best candidate is already taken, the next best is tried instead of dropping
    #     the listing entirely.
    ranked_by_resale: dict[str, list[tuple[float, str, dict]]] = {}
    resale_by_sku: dict[str, dict] = {normalize_sku(row.get("sku")): row for row in resale}
    ambiguous = 0

    for resale_row in resale:
        block = by_brand.get(brand_key(resale_row.get("brand")), [])
        scored: list[tuple[float, str, dict]] = []
        for official_row in block:
            sku_score = sku_similarity(official_row.get("sku"), resale_row.get("sku"))
            if sku_score is not None:
                scored.append((sku_score, "sku_exact", official_row))
                continue
            if (
                normalize_name(official_row.get("product_name")) == normalize_name(resale_row.get("product_name"))
                and normalize_size(official_row.get("size")) == normalize_size(resale_row.get("size"))
            ):
                scored.append((1.0, "name_exact", official_row))
                continue
            scored.append((name_similarity(official_row, resale_row), "fuzzy_name", official_row))

        scored.sort(key=lambda item: (-item[0], str(item[2].get("product_key"))))
        if not scored:
            continue

        best_score, best_method, best_row = scored[0]
        if best_method == "fuzzy_name" and best_score < fuzzy_threshold:
            continue
        if best_method == "fuzzy_name":
            runner_up = next(
                (
                    item
                    for item in scored[1:]
                    if item[2].get("product_key") != best_row.get("product_key") and item[1] == "fuzzy_name"
                ),
                None,
            )
            if runner_up is not None and (best_score - runner_up[0]) < ambiguity_gap:
                ambiguous += 1
                continue

        acceptable = [
            item for item in scored if item[1] != "fuzzy_name" or item[0] >= fuzzy_threshold
        ]
        ranked_by_resale[normalize_sku(resale_row.get("sku"))] = acceptable

    used_official: set[str] = set()
    matches: list[MatchRecord] = []

    for resale_sku in sorted(ranked_by_resale):
        resale_row = resale_by_sku[resale_sku]
        for score, method, official_row in ranked_by_resale[resale_sku]:
            product_key = str(official_row.get("product_key"))
            if product_key in used_official:
                continue
            used_official.add(product_key)
            match_id = hashlib.md5(f"{product_key}|{resale_sku}".encode("utf-8")).hexdigest()[:16]
            matches.append(
                MatchRecord(
                    match_id=match_id,
                    product_key=product_key,
                    official_sku=normalize_sku(official_row.get("sku")),
                    official_brand=str(official_row.get("brand", "")),
                    official_name=str(official_row.get("product_name", "")),
                    official_size=str(official_row.get("size", "")),
                    resale_sku=resale_sku,
                    resale_brand=str(resale_row.get("brand", "")),
                    resale_name=str(resale_row.get("product_name", "")),
                    resale_size=str(resale_row.get("size", "")),
                    match_method=method,
                    match_score=float(score),
                    matched_at=matched_at,
                )
            )
            stats.by_method[method] = stats.by_method.get(method, 0) + 1
            break

    matches.sort(key=lambda match: (match.product_key, match.resale_sku))
    stats.matched = len(matches)
    stats.unmatched_official = len({str(row.get("product_key")) for row in official} - used_official)
    stats.unmatched_resale = len({normalize_sku(row.get("sku")) for row in resale} - set(ranked_by_resale))
    stats.ambiguous_rejected = ambiguous
    return MatchOutcome(matches=matches, stats=stats)


# --------------------------------------------------------------------------- IO
def load_latest_observations(source: str, *, since: datetime) -> list[dict]:
    """Newest observation per product/size from bronze partitions inside the window."""
    since_dt = since.astimezone(timezone.utc).strftime("%Y-%m-%d")
    rows: list[dict] = []
    for file_source, dt, _hr, path in base.iter_partitions(config.bronze_dir(), source):
        if dt >= since_dt:
            rows.extend(base.read_partition(path))
    return rows


def run_match(as_of: datetime, *, window_days: int | None = None) -> MatchOutcome:
    config.ensure_dirs()
    window_days = window_days or int(config.load_config()["collector"]["demo"].get("window_days", 7))
    since = as_of - timedelta(days=window_days)
    official_rows = load_latest_observations("official", since=since)
    resale_rows = load_latest_observations("resale", since=since)
    # `matched_at` is the run's anchor, not wall-clock time: replaying the same window must
    # produce a byte-identical silver partition (the loader then skips it).
    outcome = match_observations(official_rows, resale_rows, matched_at=iso(as_of))

    tz = ZoneInfo(config.load_config()["project"].get("timezone", "Asia/Seoul"))
    dt = as_of.astimezone(tz).strftime("%Y-%m-%d")
    result = base.write_partition(
        outcome.matches,
        source="product_match",
        dt=dt,
        hr="00",
        base_dir=config.silver_dir(),
        mode="silver",
        sort_key=lambda match: (match.product_key, match.resale_sku),
    )
    log.info(
        "matched %s of %s official rows (%s) -> %s [%s]",
        outcome.stats.matched,
        outcome.stats.official_rows,
        outcome.stats.by_method,
        result.path,
        result.status,
    )
    return outcome


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Match official drop SKUs to resale listings")
    parser.add_argument("--as-of", default=None)
    parser.add_argument("--window-days", type=int, default=None)
    args = parser.parse_args(argv)
    as_of = datetime.fromisoformat(args.as_of).astimezone(timezone.utc) if args.as_of else utc_now()
    outcome = run_match(as_of, window_days=args.window_days)
    print(outcome.stats.to_dict())
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
