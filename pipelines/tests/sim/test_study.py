"""C6 custom studies: sweeps, re-validation, capture on matching days, skipped days, publishing gate,
and an end-to-end CLI run on a real saved day (local-only fixture). Revenue values in the capture
test are hand-made aggregation inputs, not market data. No network.
"""

from datetime import date

import polars as pl
import pytest

from atlas_pipelines.sim import study
from atlas_pipelines.sim.battery import SpecError, load_spec
from conftest import REPO
from sim_helpers import PRICE_DAYS, price_day, put_silver

BASE = load_spec(REPO / "config" / "assets" / "representative" / "2h.yaml")


def test_sweep_makes_every_combination_and_names_it():
    specs = study.variants(BASE, study.parse_sweep(["duration=1,2,4", "rte=0.85,0.92"]))
    assert len(specs) == 6 and {s.duration_h for s in specs} == {1, 2, 4}
    assert "rep-2h-v1[duration2-rte0.85]" in {s.spec_id for s in specs}


@pytest.mark.parametrize("items,err", [(["rte=1.2"], SpecError), (["colour=1"], ValueError), (["cycles="], ValueError)])
def test_impossible_sweep_values_fail_before_any_solve(items, err):
    with pytest.raises(err):
        study.variants(BASE, study.parse_sweep(items))


def test_capture_compares_the_same_days_only():
    rows = [{"spec_id": "s", "foresight": f, "local_date": date(2026, 10, d), "revenue": rev, "cycles": 1.0}
            for d in range(1, 4) for f, rev in (("perfect", 100.0), ("persistence", 50.0)) if not (d == 1 and f == "persistence")]
    m = study.monthly(pl.DataFrame(rows), [BASE.__class__(**{**BASE.__dict__, "spec_id": "s"})])
    pers = m.filter(pl.col("foresight") == "persistence").row(0, named=True)
    assert pers["days"] == 2 and pers["capture_ratio"] == pytest.approx(0.5)  # 100 / 200, not 100 / 300


@pytest.mark.skipif(not PRICE_DAYS, reason="ENTSO-E fixtures are local-only")
def test_cli_study_on_a_real_day_counts_missing_days_and_refuses_public(lake, tmp_path):
    from atlas_pipelines.cli import main
    put_silver(lake, price_day("ES", "2026-11-18"))
    out = tmp_path / "study"
    rc = main(["--lake-root", lake, "sim", "run", "--spec", str(REPO / "config/assets/representative/2h.yaml"), "--zone", "ES",
               "--from", "2026-11-17", "--to", "2026-11-18", "--sweep", "duration=1,2", "--out", str(out)])
    assert rc == 0
    d = pl.read_parquet(out / "daily.parquet")
    assert set(d["local_date"]) == {date(2026, 11, 18)} and set(d["foresight"]) == {"perfect"}  # no D-1/D-7 saved
    text = (out / "summary.md").read_text(encoding="utf-8")
    assert "Internal: not for distribution" in text and "2026-11-17: no complete price day" in text
    rc = main(["--lake-root", lake, "sim", "run", "--spec", str(REPO / "config/assets/representative/2h.yaml"), "--zone", "ES",
               "--from", "2026-11-18", "--to", "2026-11-18", "--public", "--out", str(tmp_path / "pub")])
    assert rc == 3 and not (tmp_path / "pub").exists()
