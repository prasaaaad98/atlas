"""Inspect real TYNDP inputs offline; called by demo-lt-e0-inputs in isolated Python.

Why: preserve source units, cells and hashes before any model conversion. This emits
an incomplete research draft, never executable scenarios or predicted revenue.
openpyxl 3.1.5 (MIT) is pinned in the upstream runtime; no main-venv dependency.
"""
import argparse
from contextlib import closing
import hashlib
from io import BytesIO
import json
import math
from pathlib import Path
import sys
from zipfile import ZipFile, BadZipFile

import openpyxl
import yaml

REPO = Path(__file__).resolve().parents[1]
FUEL = "TYNDP2026Scenarios_Fuel_CO2_Prices.xlsx"
METHOD = "TYNDP_2026_Scenario_Methodology_DataTables.xlsx"
CAPACITY = "PEMMDB_2.X.zip"


def verified(raw, name):
    path = raw / name
    receipt = json.loads((raw / (name + ".provenance.json")).read_text())
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    if (receipt.get("outcome") != "succeeded" or digest != receipt.get("sha256")
            or path.stat().st_size != receipt.get("bytes")):
        raise ValueError(f"input integrity failure: {name}")
    return path, {"file": name, "url": receipt["url"], "sha256": digest}


def number(value):
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(value) or value < 0):
        raise ValueError("missing or invalid nonnegative source assumption")
    return value


def inspect(raw):
    config = yaml.safe_load((REPO / "config/lt/preparation.yaml").read_text())
    files = {}
    sources = []
    for name in (FUEL, METHOD, CAPACITY):
        files[name], receipt = verified(raw, name)
        sources.append(receipt)
    with closing(openpyxl.load_workbook(files[METHOD], read_only=True, data_only=True)) as book:
        note = book["T5"]["B2"].value
        if not isinstance(note, str) or "2024 Euros" not in note:
            raise ValueError("source currency basis changed; review methodology T5!B2")
    with closing(openpyxl.load_workbook(files[FUEL], read_only=True, data_only=True)) as book:
        sheet = book["NT"]
        years = [sheet.cell(4, c).value for c in range(4, 8)]
        if not all(isinstance(y, int) for y in years) or len(set(years)) != len(years):
            raise ValueError("invalid source year headers")
        matches = [r for r in sheet.iter_rows() if r[1].value == "CO2 price"]
        if len(matches) != 1 or matches[0][0].value != "€/ton":
            raise ValueError("CO2 source row or unit changed")
        row = matches[0]
        co2 = {y: number(row[i + 3].value) for i, y in enumerate(years)}
        cells = {y: f"NT!{row[i + 3].coordinate}" for i, y in enumerate(years)}
    selected = config["milestone_years"]
    # These are source node IDs, not an approved mapping or aggregation to Atlas zones.
    batteries = {}
    with ZipFile(files[CAPACITY]) as archive:
        for node in ("DE00", "LUG1", "ES00", "SE03"):
            batteries[node] = {}
            for year in selected:
                if year not in years:
                    batteries[node][year] = None
                    continue
                member = f"PEMMDB_2.X/{year}/PEMMDB_{node}_NationalTrends_{year}.xlsx"
                info = archive.getinfo(member)
                if info.file_size > 20 * 1024 * 1024:
                    raise ValueError("source workbook exceeds inspection size limit")
                # Read only a named workbook; never extract paths from external archives.
                with closing(openpyxl.load_workbook(
                        BytesIO(archive.read(member)), read_only=True, data_only=True)) as book:
                    sheet = book["Battery"]
                    if sheet["B4"].value != node or sheet["A12"].value != "Battery Total":
                        raise ValueError(f"battery source layout changed: {member}")
                    for cell, unit in (("C8", "(MW)"), ("D8", "(MW)"), ("E8", "(MWh)")):
                        if unit not in str(sheet[cell].value):
                            raise ValueError(f"battery source unit changed: {member}")
                    batteries[node][year] = {
                        "scope": "Battery Total; includes residential, not all merchant capacity",
                        "discharge_mw": number(sheet["C12"].value),
                        "charge_mw": number(sheet["D12"].value),
                        "energy_mwh": number(sheet["E12"].value),
                        "source_member": member, "source_cells": "Battery!C12:E12",
                    }
    return {
        "ready": False, "kind": "source_input_inspection",
        "source_scenario": "National Trends", "source_currency_base_year": 2024,
        "requested_currency_base_year": config["real_price_base_year"],
        "co2_eur_per_tonne": {y: co2.get(y) for y in selected},
        "co2_source_cells": {y: cells.get(y) for y in selected},
        "battery_source_nodes": batteries, "source_files": sources,
        "scenarios": {"central": "candidate source inputs only", "low": None, "high": None},
        "pending": ["currency_conversion", "2027_assumptions", "zone_aggregation",
                    "low_high_inputs", "weather_cases", "complete_network_inputs",
                    "historical_co2_integration", "workflow_verification", "benchmark"],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-dir", type=Path)
    args = parser.parse_args()
    try:
        raw = args.raw_dir or Path((REPO / "local_only/lt/source-audit/latest-approved-batch.txt")
                                  .read_text().strip())
        print(json.dumps(inspect(raw), indent=2, sort_keys=True, allow_nan=False))
    except FileNotFoundError as exc:
        print(f"missing input: {exc.filename}", file=sys.stderr)
        return 2
    except (ValueError, KeyError, OSError, BadZipFile) as exc:
        print(f"input draft failed: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
