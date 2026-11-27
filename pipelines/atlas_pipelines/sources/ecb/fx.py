"""ECB euro reference rates (USD per EUR): parse the Data Portal CSV answer → silver.fx_rates (C5).

Why it exists: the index is reported in EUR and USD (PHASE_C_PLAN.md §4.4); USD uses the ECB's
daily reference rate (series EXR.D.USD.EUR.SP00.A, "2.15 pm (C.E.T.)").
Who calls it: defs/fx_ecb.py, tests on real saved answers (local-only fixtures).
Invariants: only the expected series, currency USD per EUR, unit multiplier 0 (blocking); every
rate positive and finite; one row per date, all inside the requested month; rows are exactly the
published days (no weekend/holiday rows are added: the gold rule for those days lives in sim/index.py).
"""

from __future__ import annotations

import csv
import io
import math
from datetime import date, datetime

import polars as pl

from atlas_pipelines.core.schemas import FX_RATES, schema_check
from atlas_pipelines.core.task import CheckResult

SERIES = "EXR.D.USD.EUR.SP00.A"
CODE_VERSION = "ecb_fx-1"
BASE_URL = "https://data-api.ecb.europa.eu/service/data/EXR/D.USD.EUR.SP00.A"


def request_params(month_start: date, month_end: date) -> dict:
    return {"startPeriod": month_start.isoformat(), "endPeriod": month_end.isoformat(), "format": "csvdata"}


def parse(raw: bytes, fetched_at: datetime, uri: str) -> tuple[pl.DataFrame, list[dict]]:
    rows = list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig"))))
    out = []
    for r in rows:
        try:
            value = float(r.get("OBS_VALUE") or "nan")
        except ValueError:
            value = float("nan")
        out.append({"rate_date": date.fromisoformat(r["TIME_PERIOD"]), "base": r.get("CURRENCY_DENOM"),
                    "quote": r.get("CURRENCY"), "rate": value, "obs_status": r.get("OBS_STATUS") or None,
                    "source_series": r.get("KEY"), "fetched_at_utc": fetched_at, "source_uri": uri})
    schema = {c: t for c, (t, _) in FX_RATES.items()}
    df = pl.DataFrame(out, schema=schema) if out else pl.DataFrame(schema=schema)
    return df.sort("rate_date"), rows


def checks(df: pl.DataFrame, rows: list[dict], month_start: date, month_end: date) -> list[CheckResult]:
    keys = sorted({r.get("KEY") for r in rows})
    mult = sorted({r.get("UNIT_MULT") for r in rows})
    bad_values = [str(d) for d, v in zip(df["rate_date"], df["rate"]) if not (math.isfinite(v) and v > 0)]
    outside = [str(d) for d in df["rate_date"] if not (month_start <= d <= month_end)]
    weekend = [str(d) for d in df["rate_date"] if d.weekday() >= 5]
    return [
        schema_check(df, FX_RATES, "fx_rates"),
        CheckResult("rows_present", "blocking", df.height > 0, {"rows": df.height}),
        CheckResult("series_is_usd_per_eur", "blocking",
                    keys == [SERIES] and set(df["base"]) <= {"EUR"} and set(df["quote"]) <= {"USD"} and mult == ["0"],
                    {"keys": keys, "unit_mult": mult}),
        CheckResult("rates_positive", "blocking", not bad_values, {"bad": bad_values[:10]}),
        CheckResult("dates_in_month_unique", "blocking", not outside and df["rate_date"].n_unique() == df.height,
                    {"outside": outside[:10], "rows": df.height, "unique": df["rate_date"].n_unique()}),
        CheckResult("no_weekend_rates", "warn", not weekend, {"weekend": weekend}),
    ]
