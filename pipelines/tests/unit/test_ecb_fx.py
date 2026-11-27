"""ECB euro reference rates (C5) on REAL saved answers (scripts/fetch_ecb_fixtures.py; local-only, skip in CI).

Every silver row equals its raw CSV value re-read independently; TARGET holidays are simply absent
(2025-12-25/26), never added; the series must be USD per EUR; failure cases change one thing in a
real answer. The pipeline keeps the raw CSV in bronze unchanged. No network.
"""

import csv
import io
from datetime import date, datetime, timezone
from pathlib import Path

import polars as pl
import pytest

from atlas_pipelines.core.http import RateLimiter
from atlas_pipelines.core.manifest import read_pointer
from atlas_pipelines.core.pipeline import Pipeline
from atlas_pipelines.core.runner import run_pipeline
from atlas_pipelines.defs.fx_ecb import make_fx_task
from atlas_pipelines.sources.ecb import fx
from conftest import FIXTURES

FX = FIXTURES / "ecb"
CASES = {"2026-10": (date(2026, 10, 1), date(2026, 10, 31), 22), "2025-12": (date(2025, 12, 1), date(2025, 12, 31), 21)}
pytestmark = pytest.mark.skipif(not all((FX / f"usd_eur_{m}.csv").exists() for m in CASES), reason="ECB fixtures are local-only")
T = datetime(2026, 11, 27, tzinfo=timezone.utc)


def raw(month):
    return (FX / f"usd_eur_{month}.csv").read_bytes()


@pytest.mark.parametrize("month", list(CASES))
def test_real_month_parses_exactly(month):
    start, end, n = CASES[month]
    df, rows = fx.parse(raw(month), T, "fixture")
    assert all(c.passed for c in fx.checks(df, rows, start, end))
    assert df.height == n
    again = {r["TIME_PERIOD"]: float(r["OBS_VALUE"]) for r in csv.DictReader(io.StringIO(raw(month).decode()))}
    assert {str(d): v for d, v in zip(df["rate_date"], df["rate"])} == again


def test_target_holidays_stay_absent():
    df, _ = fx.parse(raw("2025-12"), T, "fixture")
    days = set(df["rate_date"])
    assert date(2025, 12, 24) in days and date(2025, 12, 29) in days
    assert date(2025, 12, 25) not in days and date(2025, 12, 26) not in days


@pytest.mark.parametrize("old,new,check", [
    (b",USD,EUR,", b",GBP,EUR,", "series_is_usd_per_eur"),
    (b",2026-10-01,1.1298,", b",2026-10-01,-1.1298,", "rates_positive"),
    (b",2026-10-01,1.1298,", b",2026-11-01,1.1298,", "dates_in_month_unique"),
    (b"EXR.D.USD.EUR.SP00.A,D", b"EXR.D.USD.EUR.SP00.X,D", "series_is_usd_per_eur"),
])
def test_one_change_in_a_real_answer_blocks(old, new, check):
    body = raw("2026-10")
    assert old in body
    df, rows = fx.parse(body.replace(old, new, 1), T, "fixture")
    failed = [c.check_name for c in fx.checks(df, rows, date(2026, 10, 1), date(2026, 10, 31)) if c.severity == "blocking" and not c.passed]
    assert check in failed


class Resp:
    def __init__(self, data):
        self.status, self._d, self.headers = 200, data, {}

    def read(self, n=-1):
        return self._d

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def test_pipeline_writes_bronze_unchanged_and_silver(lake):
    seen = []

    def opener(req, timeout):
        seen.append(req.full_url)
        return Resp(raw("2026-10"))
    task = make_fx_task(opener=opener, now=lambda: T, limiter=RateLimiter(rpm=60_000, sleep=lambda s: None))
    r = run_pipeline(Pipeline("fx_ecb_monthly", "Europe/Berlin", (task,)), "2026-10-01", lake)
    assert r.status == "SUCCEEDED", [(t.task, t.error) for t in r.tasks]
    assert "startPeriod=2026-10-01" in seen[0] and "endPeriod=2026-10-31" in seen[0]
    b = read_pointer(lake, "bronze.ecb_usd_eur", "2026-10-01")
    assert (Path(lake) / b["uri"]).read_bytes() == raw("2026-10")
    s = pl.read_parquet(Path(lake) / read_pointer(lake, "silver.fx_rates__ecb_usd_eur", "2026-10-01")["uri"])
    assert s.height == 22 and set(s["quote"]) == {"USD"}
