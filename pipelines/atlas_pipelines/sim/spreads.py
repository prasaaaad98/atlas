"""Top-bottom spread indices TB1/TB2/TB4 for one zone and local day (Phase C, C2).

Why it exists: the cheapest sanity check on the simulator and a product in its own right
(PHASE_C_PLAN.md §2.1): TBn = mean of the day's n highest hourly prices − mean of its n lowest.
Finer prices are first averaged to the index period, the local clock hour, by the same code as
gold.block_profiles (a fall-back day's repeated hour is two separate hours, never merged).
Who calls it: defs/sim_spreads.py, tests, `make demo-c2`.
Invariants: computed only from a complete day (blocking input_complete, from block_profiles);
TB1 ≥ TB2 ≥ TB4 ≥ 0; TB1 = highest hourly mean − lowest hourly mean; same input, same bytes.
"""

from __future__ import annotations

from datetime import date

import polars as pl

from atlas_pipelines.core.schemas import SPREAD_INDEX, schema_check
from atlas_pipelines.core.task import CheckResult
from atlas_pipelines.gold import block_profiles

PRODUCTS = {"tb1": 1, "tb2": 2, "tb4": 4}
METHODOLOGY_VERSION = "vbi-1"   # methodology v1 (docs/methodology/virtual-battery-index-v1.md); v0 was the C0 draft


def compute(silver: pl.DataFrame, local_date: date, expected_intervals: int, tz, source_uri: str,
            source_hash: str) -> tuple[pl.DataFrame, list[CheckResult]]:
    hours, checks = block_profiles.compute(silver, local_date, expected_intervals, tz, source_uri, source_hash)
    schema = {c: t for c, (t, _) in SPREAD_INDEX.items()}
    if hours.is_empty():
        return pl.DataFrame(schema=schema), checks
    means = sorted(hours["mean_price"].to_list())
    rows = []
    for product, n in PRODUCTS.items():
        bottom, top = sum(means[:n]) / n, sum(means[-n:]) / n
        rows.append({"market": hours["market"][0], "zone": hours["zone"][0], "local_date": local_date,
                     "product": product, "hours_used": n, "hours_in_day": len(means),
                     "top_mean_price": top, "bottom_mean_price": bottom, "spread_per_mwh": top - bottom,
                     "currency": silver["currency"][0], "interval_minutes": int(hours["interval_minutes"][0]),
                     "methodology_version": METHODOLOGY_VERSION, "source_uri": source_uri, "source_hash": source_hash})
    df = pl.DataFrame(rows, schema=schema)
    tb = dict(zip(df["product"], df["spread_per_mwh"]))
    checks += [
        schema_check(df, SPREAD_INDEX, "spread_index"),
        CheckResult("spreads_ordered", "blocking", tb["tb1"] >= tb["tb2"] >= tb["tb4"] >= 0, {k: round(v, 6) for k, v in tb.items()}),
        CheckResult("single_currency", "blocking", silver["currency"].n_unique() == 1,
                    {"currencies": sorted(silver["currency"].unique().to_list())}),
    ]
    return df, checks
