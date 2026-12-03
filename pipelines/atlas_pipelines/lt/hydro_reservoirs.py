"""Observed hydro reservoir filling (ENTSO-E 16.1.D) for LT rolling-horizon solves (LT-E2).

Why: with 14-day windows PyPSA-Eur starts every reservoir empty and has no end-of-window value
for water, so reservoirs stay near empty all year (2023 run: 0-4% full; SE3 winter prices far too
high). Observed weekly filling gives each window a start level and an end target.
Who calls it: scripts/lt_hydro_reservoir_fetch.py (fetch/build). Pure functions; no network here.

Invariants:
- request = one area, one calendar year, A72/A16 (the platform's maximum span is one year);
- observed values are kept unchanged; nothing is interpolated or filled in this module.
"""

from __future__ import annotations

CODE_VERSION = "lt_hydro_reservoirs-1"


def request_params(eic: str, year: int) -> dict:
    """ENTSO-E 16.1.D Aggregated Filling Rate of Water Reservoirs and Hydro Storage Plants for one
    area and one calendar year (UTC). Weeks overlapping the year boundary may appear in two years'
    documents; the build keeps one copy and requires both to agree."""
    return {"documentType": "A72", "processType": "A16", "in_Domain": eic,
            "periodStart": f"{year}01010000", "periodEnd": f"{year + 1}01010000"}
