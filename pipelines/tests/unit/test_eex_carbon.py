"""E0 carbon proxy tests on saved EEX observations; no network or invented prices.

Called by pipelines-test; local fixture absence skips these internal-research tests.
Mutations test duplicate, missing-month and invalid-value rejection.
"""
import json
import subprocess
from copy import deepcopy

import pytest
import yaml

from atlas_pipelines.sources.eex.auctions import monthly_proxy
from conftest import REPO


@pytest.fixture
def observations():
    path = REPO / "pipelines/tests/fixtures_local/eex_auctions/rows.json"
    if not path.exists():
        pytest.skip("owner-fetched EEX observations required")
    return json.loads(path.read_text())


def policy():
    return yaml.safe_load((REPO / "config/lt/carbon.yaml").read_text())


def test_real_history_covers_all_months_without_aviation(observations):
    result = monthly_proxy(observations, [2023, 2024, 2025], policy())
    assert len(result["months"]) == 36
    assert result["excluded_contract_rows"] == sum(r["contract"] == "EAA3" for r in observations)
    assert sum(m["auction_count"] for m in result["months"]) == sum(
        r["contract"] == "T3PA" for r in observations)
    assert result["point_in_time"] is False
    for month in result["months"]:
        source = [r for r in observations if r["contract"] == "T3PA"
                  and r["auction_date"].startswith(month["month"])]
        expected = sum(r["price_eur_per_tonne"] * r["volume_tonnes"] for r in source)
        expected /= sum(r["volume_tonnes"] for r in source)
        assert month["price_eur_per_tonne"] == pytest.approx(expected)


def test_duplicate_auction_fails(observations):
    with pytest.raises(ValueError, match="duplicate"):
        monthly_proxy(observations + [observations[0]], [2023, 2024, 2025], policy())


def test_missing_month_stays_missing(observations):
    remaining = [r for r in observations if not r["auction_date"].startswith("2024-02")]
    with pytest.raises(ValueError, match="missing months.*2024-02"):
        monthly_proxy(remaining, [2023, 2024, 2025], policy())


def test_missing_price_is_not_zero(observations):
    rows = deepcopy(observations)
    next(r for r in rows if r["contract"] == "T3PA")["price_eur_per_tonne"] = None
    with pytest.raises(ValueError, match="price"):
        monthly_proxy(rows, [2023, 2024, 2025], policy())


def test_real_archive_reader_matches_saved_observations(observations):
    python = REPO / "local_only/lt/pypsa-eur/.pixi/envs/default/python.exe"
    pointer = REPO / "local_only/lt/source-audit/latest-eex-batch.txt"
    if not python.exists() or not pointer.exists():
        pytest.skip("isolated reader and owner-fetched archive required")
    result = subprocess.run([str(python), str(REPO / "scripts/lt_e0_carbon.py")],
                            capture_output=True, text=True, encoding="utf-8", timeout=60)
    assert result.returncode == 0, result.stderr
    actual = json.loads(result.stdout)
    expected = monthly_proxy(observations, [2023, 2024, 2025], policy())
    assert actual["months"] == expected["months"]
    assert actual["excluded_contract_rows"] == expected["excluded_contract_rows"]
    assert len(actual["source"]["sha256"]) == 64
