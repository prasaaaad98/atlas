"""Hydro reservoir inputs for LT rolling-horizon solves (atlas_pipelines.lt.hydro_reservoirs).

Called by pipelines-test; no network. Parser and target tests run on real saved ENTSO-E documents
once the owner-run fetch exists (local-only; they skip otherwise).
"""
import yaml

from atlas_pipelines.lt import hydro_reservoirs as h
from conftest import REPO

CFG = yaml.safe_load((REPO / "config/lt/hydro_reservoirs.yaml").read_text())


def test_request_is_one_area_one_calendar_year():
    assert h.request_params("10Y1001A1001A46L", 2023) == {
        "documentType": "A72", "processType": "A16", "in_Domain": "10Y1001A1001A46L",
        "periodStart": "202301010000", "periodEnd": "202401010000"}


def test_config_maps_every_modelled_reservoir_zone_once():
    # Buses holding PyPSA-Eur "hydro" (reservoir) storage units in the 2023 runs.
    reservoir_buses = {"AT00AC", "BE00AC", "CH00AC", "CZ00AC", "DE00AC", "ES00AC", "FI00AC", "FR00AC",
                       "NOM1AC", "NON1AC", "NOS1AC", "NOS2AC", "NOS5AC", "PL00AC", "PT00AC",
                       "SE01AC", "SE02AC", "SE03AC", "SE04AC"}
    assert set(CFG["zones"]) == reservoir_buses
    eics = [v["eic"] for v in CFG["zones"].values()]
    assert len(eics) == len(set(eics))
    for c in CFG["cross_check"].values():
        assert set(c["zones"]) <= set(CFG["zones"])
