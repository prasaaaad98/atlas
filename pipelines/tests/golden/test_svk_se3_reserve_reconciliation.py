"""SE3 reserve feed check: ENTSO-E 17.1.B&C answers vs Svenska kraftnät's own published capacity
prices (open data, CC BY 4.0), hour by hour. Both are real saved responses (local-only; skip in CI):
ENTSO-E from the owner's fixture fetch, Svenska kraftnät from scripts/fetch_svk_fixtures.py
(owner, 2026-11-27).

Why it exists: the registry records SE3 reserve prices as "EUR/MW per hour" (Swedish convention);
whether ENTSO-E's feed carries those numbers unscaled is settled only numerically (owner decision
2026-11-27). Invariants proved here, per day (one normal, both DST days):
  - every (product, hour) present in both sources has the same price and the same volume;
  - FCR symmetric (A52/A03) equals Svenska kraftnät's FCR-N, both auction rounds;
  - every ENTSO-E row Svenska kraftnät lacks has 0 MW procured (ENTSO-E publishes a price for
    hours where nothing was procured; Svenska kraftnät omits those hours), except FCR after
    2026-06-11, when FCR left the open-data archive: there, Mimer's SE3 FCR-N volume (local_only,
    licence unconfirmed) equals the sum of ENTSO-E's two auction rounds every hour. Mimer's price
    is a national volume-weighted average, so FCR prices on such days are not compared.
No network.
"""

import json
from collections import defaultdict
from datetime import date, datetime, timezone

import pytest

from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.sources.entsoe import balancing as bal
from conftest import FIXTURES, REPO

M = load_registry(REPO / "config" / "markets")["entsoe"]
FX, SVK = FIXTURES / "entsoe", FIXTURES / "svk"
DAYS = {"2026-11-18": "normal", "2026-03-29": "spring_forward", "2025-10-26": "fall_back"}
NEED = [FX / f"SE3_{d}_{t}_reserves_daily.zip" for d, t in DAYS.items()] + \
       [SVK / f"{k}_{d}.json" for d in DAYS for k in ("afrr", "mfrr")]
pytestmark = pytest.mark.skipif(not all(p.exists() for p in NEED), reason="ENTSO-E / Svenska kraftnät fixtures are local-only")
DIRECTION = {"up": "up", "down": "down", "symmetric": "up_down"}
SVK_PRODUCT = {"aFRRCapacityMarket": "afrr", "mFRRCapacityMarket": "mfrr", "FCRN": "fcr"}  # FCR-D: no ENTSO-E SE3 series


def entsoe(day, tag):
    docs = bal.parse_answer((FX / f"SE3_{day}_{tag}_reserves_daily.zip").read_bytes())
    df, problems = bal.build_silver(docs, "reserves", M, "SE3", docs[0].area, date.fromisoformat(day),
                                    datetime(2026, 11, 27, tzinfo=timezone.utc), "fixture", {"imbalance": "-", "reserves": "-"})
    assert not problems
    out = defaultdict(list)
    for r in df.iter_rows(named=True):
        out[(r["product"], r["interval_start_utc"])].append((r["price"], r["quantity_mw"]))
    return out


def svk(day):
    out, fcr_d = defaultdict(list), 0
    for name in ("afrr", "mfrr", "fcr_archive"):
        f = SVK / f"{name}_{day}.json"
        if not f.exists():  # FCR open data ends 2026-06-11 (later days are in Mimer only)
            continue
        payload = json.loads(f.read_text(encoding="utf-8"))
        assert payload["success"] is True and len(payload["result"]["records"]) == payload["result"]["total"]
        for r in payload["result"]["records"]:
            if r["bidding_zone"] != "SE3":
                continue
            assert r["price_unit"] == "EUR-MW" and r["volume_unit"] == "MW"
            if r["reserve_product"].startswith("FCRD"):
                fcr_d += 1
                continue
            key = f"{SVK_PRODUCT[r['reserve_product']]}_capacity_{DIRECTION[r['reserve_direction']]}"
            t = datetime.fromisoformat(r["start_time_utc"]).replace(tzinfo=timezone.utc)
            out[(key, t)].append((r["price"], r["volume"]))
    return out, fcr_d


@pytest.mark.parametrize("day", list(DAYS))
def test_entsoe_se3_reserve_values_equal_svk_published_values(day):
    ours, (theirs, _) = entsoe(day, DAYS[day]), svk(day)
    both = set(ours) & set(theirs)
    assert both, "no overlapping hours"
    for k in sorted(both):
        assert sorted(ours[k]) == sorted(theirs[k]), (day, k)  # price and volume, every auction round
    assert not set(theirs) - set(ours), sorted(set(theirs) - set(ours))[:3]  # nothing SVK has that ENTSO-E lacks
    archive = (SVK / f"fcr_archive_{day}.json").exists()
    for k in set(ours) - set(theirs):
        if k[0] == "fcr_capacity_up_down" and not archive:
            continue  # not in SVK open data that day; volumes checked against Mimer below
        assert all(q == 0.0 for _, q in ours[k]), (day, k, ours[k])  # ENTSO-E-only hours: nothing procured


def test_fcr_after_the_archive_ends_matches_mimer_se3_volumes():
    """2026-11-18: no FCR open data; Mimer (local_only) SE3 FCR-N volume = sum of both ENTSO-E rounds."""
    from zoneinfo import ZoneInfo
    f = SVK / "local_only" / "fcr_mimer_2026-11-18.json"
    if not f.exists():
        pytest.skip("Mimer fixture is local-only")
    ours = entsoe("2026-11-18", "normal")
    hours = [x for x in json.loads(f.read_text(encoding="utf-8")) if x["Period"].startswith("2026-11-18")]
    assert len(hours) == 24
    for x in hours:
        fcrn = next(p for p in x["Products"] if p["ProductName"] == "FCR-N")
        se3 = next(a["Volume"] for a in fcrn["Areas"] if a["AreaShort"] == "SE3")
        t = datetime(2026, 11, 18, x["hour"], tzinfo=ZoneInfo("Europe/Stockholm")).astimezone(timezone.utc)
        rows = ours[("fcr_capacity_up_down", t)]
        assert len(rows) == 2 and sum(q for _, q in rows) == pytest.approx(se3, abs=1e-6), (x["hour"], rows, se3)


def test_overlap_covers_every_product_svk_publishes_for_se3():
    """mFRR both directions every day; aFRR down and FCR-N both auctions on the DST days."""
    seen = set()
    for day, tag in DAYS.items():
        ours, (theirs, fcr_d) = entsoe(day, tag), svk(day)
        seen |= {k[0] for k in set(ours) & set(theirs)}
        if (SVK / f"fcr_archive_{day}.json").exists():
            assert fcr_d > 0  # FCR-D is published by SVK but has no ENTSO-E SE3 series
    assert seen == {"mfrr_capacity_up", "mfrr_capacity_down", "afrr_capacity_down", "fcr_capacity_up_down"}
