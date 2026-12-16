"""Errors shared by the live feed adapters.

`collector.collect_live` catches this one type to skip a feed and keep the run going, so every
adapter must raise it rather than a generic exception.
"""

from __future__ import annotations


class SourceUnavailable(RuntimeError):
    """A live feed cannot be read right now: network, HTTP status, markup change or missing key."""
