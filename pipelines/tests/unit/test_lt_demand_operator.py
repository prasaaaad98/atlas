"""Operator demand (RTE eco2mix, Energinet) for hours ENTSO-E lacks: real saved responses only.

Called by pipelines-test. Parser and resolution tests read the owner-fetched responses in
local_only/lt/raw/operator-demand-gaps-*/ and skip until they exist (nothing invented). Mutations
of the real responses test: missing half-hour, missing price area, unknown area, duplicates,
candidate order and refusal on mismatch.
"""
import json
from datetime import date, datetime

import pytest
import yaml

from atlas_pipelines.lt import demand_gaps as g
from atlas_pipelines.lt import demand_operator as op
from conftest import REPO

CFG = yaml.safe_load((REPO / "config/lt/demand_gaps.yaml").read_text())
# The saved responses are the 2023 ones; never pick another year's directory (a name sort would).
RAW = g.latest_dir(REPO / "local_only/lt/raw", "operator-demand-gaps", CFG["year"], CFG["year"])


def saved(name):
    if RAW is None or not (RAW / name).exists():
        pytest.skip("owner-fetched operator responses required")
    return (RAW / name).read_bytes()


def test_requests_pad_the_utc_day_and_never_carry_a_key():
    url, q = op.request("rte_eco2mix_cons_def", date(2023, 3, 26))
    assert url.endswith("/eco2mix-national-cons-def/exports/json")
    assert q["where"] == "date_heure >= date'2023-03-25' AND date_heure < date'2023-03-28'"
    url, q = op.request("energinet_electricitybalancenonv", date(2023, 10, 29))
    assert url.endswith("/dataset/ElectricityBalanceNonv")
    assert (q["start"], q["end"], q["columns"]) == ("2023-10-28", "2023-10-31", "HourUTC,PriceArea,TotalLoad")
    _, q = op.request("energinet_productionconsumptionsettlement", date(2023, 10, 29))
    assert q["columns"].endswith("GrossConsumptionMWh")
    with pytest.raises(ValueError):
        op.request("made_up_source", date(2023, 1, 1))


def test_configured_candidates_are_known_and_ordered():
    srcs = CFG["operator_sources"]
    assert [c["id"] for c in srcs["FR"]] == ["rte_eco2mix_cons_def"]
    assert [c["id"] for c in srcs["DK"]] == ["energinet_electricitybalancenonv", "energinet_productionconsumptionsettlement"]
    assert all(c["id"] in op.SOURCES and c["licence"] and c["hourly"] for v in srcs.values() for c in v)


def test_rte_hour_is_mean_of_both_half_hours_and_needs_both():
    raw = saved("rte_eco2mix_cons_def_FR_2023-01-12.json")
    rows = json.loads(raw)
    h = op.parse_rte(raw)
    assert h.problem is None and h.values
    hour = sorted(h.values)[3]
    halves = [r["consommation"] for r in rows
              if op._utc_naive(r["date_heure"]).replace(minute=0) == hour
              and op._utc_naive(r["date_heure"]).minute in (0, 30) and r["consommation"] is not None]
    assert h.values[hour] == pytest.approx(sum(halves) / 2) and len(halves) == 2
    drop = [r for r in rows if not (op._utc_naive(r["date_heure"]) == hour.replace(minute=30))]
    h2 = op.parse_rte(json.dumps(drop).encode())
    assert hour not in h2.values and hour in h2.incomplete
    dup = rows + [next(r for r in rows if op._utc_naive(r["date_heure"]) == hour)]
    assert "duplicate" in op.parse_rte(json.dumps(dup).encode()).problem


def test_energinet_hour_needs_both_areas_and_rejects_others():
    raw = saved("energinet_electricitybalancenonv_DK_2023-10-29.json")
    body = json.loads(raw)
    h = op.parse_energinet(raw, "TotalLoad")
    assert h.problem is None and h.values
    hour = sorted(h.values)[5]
    stamp = hour.strftime("%Y-%m-%dT%H:%M:%S")
    parts = [r["TotalLoad"] for r in body["records"] if r["HourUTC"].startswith(stamp)]
    assert len(parts) == 2 and h.values[hour] == pytest.approx(sum(parts))
    no_dk2 = {**body, "records": [r for r in body["records"] if not (r["HourUTC"].startswith(stamp) and r["PriceArea"] == "DK2")]}
    h2 = op.parse_energinet(json.dumps(no_dk2).encode(), "TotalLoad")
    assert hour not in h2.values and hour in h2.incomplete
    odd = {**body, "records": body["records"] + [{**body["records"][0], "PriceArea": "SE4"}]}
    assert "unexpected PriceArea" in op.parse_energinet(json.dumps(odd).encode(), "TotalLoad").problem


def test_resolve_takes_first_passing_candidate_and_refuses_mismatch():
    raw = saved("energinet_electricitybalancenonv_DK_2023-10-29.json")
    raw2 = saved("energinet_productionconsumptionsettlement_DK_2023-10-29.json")
    gap = datetime(2023, 10, 29, 0)
    first = op.parse_energinet(raw, "TotalLoad").values
    day = {h: v for h, v in first.items() if h.date() == gap.date() and h != gap}
    docs = {("energinet_electricitybalancenonv", "DK", gap.date()): {"raw": raw, "sha256": "a", "file": "a.json"},
            ("energinet_productionconsumptionsettlement", "DK", gap.date()): {"raw": raw2, "sha256": "b", "file": "b.json"}}
    unresolved = [{"country": "DK", "utc": gap.isoformat()}]
    # Archive built from the first candidate's own values: it passes iff the gap hour exists there.
    rows, still, checks = op.resolve(unresolved, docs, {("DK", gap.date()): {**day, gap: None}}, CFG)
    if gap in first:
        assert [r["source_file"] for r in rows] == ["a.json"] and still == [] and len(checks) == 1
    else:
        assert checks[0]["result"] == "gap hours absent in source"
    shifted = {h: v * 1.05 for h, v in day.items()}
    rows, still, checks = op.resolve(unresolved, docs, {("DK", gap.date()): {**shifted, gap: None}}, CFG)
    assert checks[0]["result"] == "overlap check failed"
    assert rows == [] or rows[0]["source_file"] == "b.json"


class _R:
    def __init__(self, error_class, retry_after_s=None):
        self.error_class, self.retry_after_s = error_class, retry_after_s
        self.outcome = "succeeded" if error_class is None else "failed_definite"


def test_rate_limited_requests_wait_and_retry_then_give_up():
    """Energinet answered 429 "try again in 295 seconds" (real 2025 run, 2026-12-04): the fetcher
    must wait the server's time and retry, not burn the rest of the requests."""
    from atlas_pipelines.lt import demand_operator as op

    answers, waits = [_R("rate_limited", 2.0), _R(None)], []
    res = op.get_with_backoff(lambda: answers.pop(0), waits.append, max_tries=3, default_wait_s=300)
    assert res.outcome == "succeeded" and waits == [2.0]
    waits = []
    res = op.get_with_backoff(lambda: _R("rate_limited"), waits.append, max_tries=3, default_wait_s=300)
    assert res.error_class == "rate_limited" and waits == [300, 300]     # no header: default; 3 tries max
    waits = []
    res = op.get_with_backoff(lambda: _R("server_error"), waits.append, max_tries=3, default_wait_s=300)
    assert res.error_class == "server_error" and waits == []             # only 429 is retried here
