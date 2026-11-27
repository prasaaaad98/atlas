"""Canonical schema check and registry-driven price checks.

Values below are derived from the registry limits themselves (exactly at the
cap, cap + 1, ...) to test check logic. They are not market data; golden tests
on real fetched files cover real prices.
"""

import math
from datetime import date, datetime, timezone

import polars as pl
import pytest

from atlas_pipelines.checks.prices import price_checks
from atlas_pipelines.core.markets import load_market
from atlas_pipelines.core.schemas import POWER_PRICES, UTC, WEATHER_HOURLY, empty_frame, schema_check

MARKET = """registry_version: 1
id: t
name: Test
timezone: UTC
currency: EUR
products:
  DAM:
    canonical_market: T_DAM
    intervals: [{effective_from: 2024-01-01, minutes: 60}]
@LIMITS@
"""


def market(tmp_path, limits=""):
    p = tmp_path / "t.yaml"
    p.write_text(MARKET.replace("@LIMITS@", limits))
    return load_market(p)


SOURCED = (
    "    price_floor: -10\n    price_floor_meta: {status: sourced, source: doc}\n"
    "    price_cap: 100\n    price_cap_meta: {status: sourced, source: doc}"
)


def frame(prices, currency="EUR"):
    n = len(prices)
    t = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return pl.DataFrame(
        {
            "market": ["T_DAM"] * n,
            "zone": ["Z"] * n,
            "interval_start_utc": [t] * n,
            "interval_end_utc": [t] * n,
            "interval_minutes": [60] * n,
            "local_date": [date(2026, 1, 1)] * n,
            "local_block": list(range(1, n + 1)),
            "price": prices,
            "currency": [currency] * n,
            "source_uri": ["bronze/x"] * n,
        },
        schema={c: dt for c, (dt, _) in POWER_PRICES.items()},
    )


def by_name(checks):
    return {c.check_name: c for c in checks}


def test_prices_at_limits_pass_and_block_when_sourced(tmp_path):
    c = by_name(price_checks(frame([-10.0, 100.0]), market(tmp_path, SOURCED), "DAM"))
    assert c["price_within_limits"].passed and c["price_within_limits"].severity == "blocking"
    assert c["price_finite"].passed and c["currency_matches_registry"].passed


def test_price_above_sourced_cap_is_blocking_failure(tmp_path):
    c = by_name(price_checks(frame([100.0 + 1]), market(tmp_path, SOURCED), "DAM"))["price_within_limits"]
    assert (c.passed, c.severity, c.metrics["above_cap"]) == (False, "blocking", 1)


def test_negative_prices_allowed_when_floor_is_negative(tmp_path):
    assert by_name(price_checks(frame([-5.0]), market(tmp_path, SOURCED), "DAM"))["price_within_limits"].passed


def test_assumed_limit_only_warns(tmp_path):
    limits = SOURCED.replace("price_cap_meta: {status: sourced, source: doc}", "price_cap_meta: {status: assumed}")
    c = by_name(price_checks(frame([100.0 + 1]), market(tmp_path, limits), "DAM"))["price_within_limits"]
    assert (c.passed, c.severity) == (False, "warn")


def test_unset_limits_warn_and_say_so(tmp_path):
    c = by_name(price_checks(frame([1.0]), market(tmp_path), "DAM"))["price_within_limits"]
    assert (c.passed, c.severity, c.metrics["unset_limits"]) == (False, "warn", ["price_floor", "price_cap"])


@pytest.mark.parametrize("bad", [math.nan, math.inf])
def test_non_finite_price_is_blocking(tmp_path, bad):
    c = by_name(price_checks(frame([1.0, bad]), market(tmp_path, SOURCED), "DAM"))["price_finite"]
    assert (c.passed, c.severity) == (False, "blocking")


def test_wrong_currency_is_blocking(tmp_path):
    c = by_name(price_checks(frame([1.0], currency="USD"), market(tmp_path, SOURCED), "DAM"))
    assert not c["currency_matches_registry"].passed


def test_schema_check_passes_canonical_and_catches_drift():
    assert schema_check(empty_frame(POWER_PRICES), POWER_PRICES, "power_prices").passed
    assert schema_check(empty_frame(WEATHER_HOURLY), WEATHER_HOURLY, "weather_hourly").passed
    df = frame([1.0])
    bad_type = df.with_columns(pl.col("price").cast(pl.Float32))
    assert not schema_check(bad_type, POWER_PRICES, "p").passed
    missing = df.drop("currency")
    assert "missing columns" in schema_check(missing, POWER_PRICES, "p").metrics["problems"][0]
    null_price = df.with_columns(pl.lit(None, dtype=pl.Float64).alias("price"))
    assert not schema_check(null_price, POWER_PRICES, "p").passed
    naive_ts = df.with_columns(pl.col("interval_start_utc").dt.replace_time_zone(None))
    assert not schema_check(naive_ts, POWER_PRICES, "p").passed  # UTC-only rule
    assert df.schema["interval_start_utc"] == UTC


NO_LIMITS = "    price_limits: none\n    price_limits_meta: {decided_by: owner, date: 2026-11-26, reason: take data as sent}"


def test_no_limits_policy_passes_any_finite_price_and_records_range(tmp_path):
    """Owner policy (ENTSO-E, 2026-11-26): no range limits; prices are taken as the source sends them."""
    c = by_name(price_checks(frame([-500.0, 0.0, 9999.0]), market(tmp_path, NO_LIMITS), "DAM"))
    lim = c["price_within_limits"]
    assert lim.passed and lim.metrics["policy"] == "none" and (lim.metrics["min"], lim.metrics["max"]) == (-500.0, 9999.0)
    assert lim.metrics["decided_by"] == "owner"


def test_no_limits_policy_still_blocks_non_finite(tmp_path):
    c = by_name(price_checks(frame([1.0, math.nan]), market(tmp_path, NO_LIMITS), "DAM"))
    assert (c["price_finite"].passed, c["price_finite"].severity) == (False, "blocking")


@pytest.mark.parametrize("limits", [
    NO_LIMITS + "\n    price_floor: 0\n    price_floor_meta: {status: assumed}",   # policy contradicts a limit
    "    price_limits: none",                                                     # decision without who/when
    "    price_limits: loose\n    price_limits_meta: {decided_by: owner, date: 2026-11-26}",
])
def test_no_limits_policy_is_validated(tmp_path, limits):
    from atlas_pipelines.core.markets import RegistryError
    with pytest.raises(RegistryError):
        market(tmp_path, limits)


# --- Dated harmonised limits (SDAC HMMCP, owner-sourced 2026-11-27) --------------------------------

DATED = """    price_limits:
      - {effective_from: 2022-01-01, floor: -500, cap: 3000, source: "ACER Decision 04/2017, Annex I, Art. 3"}
      - {effective_from: 2022-05-11, floor: -500, cap: 4000, source: "SDAC communication 2022-04-11"}
      - {effective_from: 2026-05-29, floor: -600, cap: 4000, source: "SDAC communication 2026-05-07"}
    price_limits_meta: {decided_by: owner, date: 2026-11-27}"""


def test_dated_limits_apply_by_delivery_day(tmp_path):
    p = market(tmp_path, DATED).product("DAM")
    assert p.limits_for(date(2022, 5, 10)) == (-500, 3000, "ACER Decision 04/2017, Annex I, Art. 3")
    assert p.limits_for(date(2022, 5, 11))[:2] == (-500, 4000)
    assert p.limits_for(date(2026, 5, 28))[:2] == (-500, 4000)
    assert p.limits_for(date(2026, 5, 29))[:2] == (-600, 4000)
    assert p.limits_for(date(2021, 12, 31)) is None  # before the first rule: unset, never guessed


@pytest.mark.parametrize("limits", [
    DATED.replace("2022-05-11", "2022-01-01"),                       # dates not strictly increasing
    DATED.replace(', source: "SDAC communication 2022-04-11"', ""),  # a limit without its source
    DATED.replace("floor: -600, cap: 4000", "floor: 4000, cap: -600"),
    DATED.replace("    price_limits_meta: {decided_by: owner, date: 2026-11-27}", ""),
    DATED + "\n    price_cap: 100\n    price_cap_meta: {status: sourced, source: doc}",  # two answers
])
def test_dated_limits_are_validated(tmp_path, limits):
    from atlas_pipelines.core.markets import RegistryError
    with pytest.raises(RegistryError):
        market(tmp_path, limits)


def real_day(stem):
    """A real ENTSO-E day-ahead document → silver (local-only fixture; skip without it)."""
    from conftest import FIXTURES, REPO
    from atlas_pipelines.core.markets import load_registry
    from atlas_pipelines.sources.entsoe import day_ahead as da
    path = FIXTURES / "entsoe" / f"{stem}.xml"
    if not path.exists():
        pytest.skip("ENTSO-E fixtures are local-only")
    m = load_registry(REPO / "config" / "markets")["entsoe"]
    zone, day = stem.split("_20")[0], date.fromisoformat("20" + stem.split("_20")[1][:8])
    s, _ = da.select_series(da.parse_document(path.read_bytes()), da.series_rule(m, zone))
    return da.build_silver(s, m, zone, day, "fixture"), m


@pytest.mark.parametrize("stem,floor", [("ES_2025-10-26_fall_dst", -500), ("ES_2026-11-18_normal", -600)])
def test_real_days_pass_their_own_dates_limits_and_one_changed_price_is_judged_by_its_date(stem, floor):
    """The registry's ENTSO-E limits on real days; then one price set to -550 (the one change):
    outside the -500 floor of 2025-10-26 (blocks), inside the -600 floor of 2026-11-18 (passes)."""
    df, m = real_day(stem)
    c = by_name(price_checks(df, m, "DAM"))["price_within_limits"]
    assert (c.severity, c.passed) == ("blocking", True) and c.metrics["floor"] == floor and c.metrics["cap"] == 4000
    changed = df.with_columns(pl.when(pl.int_range(pl.len()) == 10).then(-550.0).otherwise(pl.col("price")).alias("price"))
    c = by_name(price_checks(changed, m, "DAM"))["price_within_limits"]
    assert c.passed is (floor == -600) and c.metrics["below_floor"] == (0 if floor == -600 else 1)
