"""Coverage auditing rejects duplicate hours and stale input lineage on real data."""
import runpy
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from atlas_pipelines.sources.gridstatus.prices import contracts, parse_day
from atlas_pipelines.defs.sim_entsoe import representative_specs
from atlas_pipelines.sim.run import run_day

ROOT = Path(__file__).resolve().parents[2]
AUDIT = runpy.run_path(str(ROOT/'scripts/gridstatus_audit.py'))


def prices():
    c = contracts()['pjm']
    path = ROOT/'local_only/gridstatus/20261130T135847Z'/f'datasets__{c["dataset"]}__query.json'
    if not path.exists():
        pytest.skip('owner-fetched real fixture absent')
    return parse_day(path.read_bytes(), c, date(2026, 11, 23), 'fixture.json'), c


def test_audit_rejects_duplicate_hour_with_unchanged_count():
    df, c = prices()
    check = AUDIT['check_intervals']
    check(df, c, date(2026, 11, 23))
    damaged = pl.concat([df.head(1), df.head(1), df.slice(2)])
    assert damaged.height == df.height
    with pytest.raises(ValueError, match='interval'):
        check(damaged, c, date(2026, 11, 23))


def test_audit_dispatch_checks_each_spec_and_current_lineage():
    df, c = prices()
    day = date(2026, 11, 23)
    specs = representative_specs()
    dispatch, daily, checks = run_day(df, df, specs, 'perfect', day, 24, ['current-price-hash'])
    assert all(x.passed for x in checks if x.severity == 'blocking')
    AUDIT['check_intervals'](dispatch, c, day, {s.spec_id for s in specs})
    damaged = pl.concat([dispatch.head(1), dispatch.head(1), dispatch.slice(2)])
    with pytest.raises(ValueError, match='interval'):
        AUDIT['check_intervals'](damaged, c, day, {s.spec_id for s in specs})
    AUDIT['check_lineage'](daily, 'current-price-hash')
    with pytest.raises(ValueError, match='lineage'):
        AUDIT['check_lineage'](daily, 'different-price-hash')
