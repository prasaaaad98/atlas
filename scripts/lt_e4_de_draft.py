"""Extract Germany's (DE00 + LUG1) TYNDP 2026 National Trends inputs for the E4 scenario draft, offline.

Why: E4 scenarios must use sourced numbers only (ADR-E05: no invented scenario values). This reads the
owner-approved, hash-verified TYNDP batch (same receipts as lt_e0_draft.py) and records, per milestone
year, the fleet and fuel/CO2 assumptions with the exact workbook member, sheet and cell of every
value. Rows are found by their label, never by a fixed position, and a missing or ambiguous label is
an error. Output is a research draft (ready: false), written to local_only (TYNDP terms: CC BY 4.0,
attribution "TYNDP 2026 Scenarios"; kept local until the scenario set is approved).
Run with the isolated PyPSA env (openpyxl is pinned there): make lt-e4-de-draft
"""
import argparse
import json
import sys
from contextlib import closing
from datetime import date
from pathlib import Path
from zipfile import BadZipFile, ZipFile

import openpyxl

from lt_e0_draft import CAPACITY, FUEL, number, verified

REPO = Path(__file__).resolve().parents[1]
NODES = ("DE00", "LUG1")          # DE_LU = TYNDP nodes DE00 + LUG1 (aggregation itself is an owner decision)
YEARS = (2030, 2035, 2040)        # owner milestones; 2027 has no TYNDP source year (pending method)
FUEL_ROWS = ("Natural Gas", "Gas", "Hard coal", "Lignite G2", "Nuclear", "CO2 price")
WIND = {"onshore_gw": "Installed capacities Onshore wind Total(GW):",
        "offshore_gw": "Installed capacities Offshore wind Total (GW):"}
SOLAR = {"pv_gw": "Installed capacities Photovoltaic (GW):"}
BATTERY = ("Battery Utility Scale", "Battery Residential")


def label_row(sheet, col_label: int, label: str, max_row: int = 80):
    hits = [r for r in range(1, max_row + 1) if str(sheet.cell(r, col_label).value or "").strip() == label.strip()]
    if len(hits) != 1:
        raise ValueError(f"{sheet.title}: label {label!r} found {len(hits)} times")
    return hits[0]


def fuel_prices(path, sheet: str = "NT", years=YEARS):
    """Fuel and CO2 rows of a TYNDP price workbook (NT; the economic variants use HEV / LEV, same layout)."""
    with closing(openpyxl.load_workbook(path, read_only=False, data_only=True)) as book:
        sh = book[sheet]
        cols = {sh.cell(4, c).value: c for c in range(4, 8)}
        out = {}
        for label in FUEL_ROWS:
            r = label_row(sh, 3, label, 40)
            unit = "EUR/t" if label == "CO2 price" else "EUR/net GJ"
            out[label] = {str(y): {"value": number(sh.cell(r, cols[y]).value), "unit": unit,
                                   "cell": f"{sheet}!{openpyxl.utils.get_column_letter(cols[y])}{r}"} for y in years}
        return out


def node_year(z: ZipFile, node: str, year: int) -> dict:
    member = f"PEMMDB_2.X/{year}/PEMMDB_{node}_NationalTrends_{year}.xlsx"
    with z.open(member) as f, closing(openpyxl.load_workbook(f, read_only=False, data_only=True)) as book:
        out = {"member": member}
        for sheet in ("Battery", "Wind", "Solar", "Thermal"):
            r = label_row(book[sheet], 1, "Market Node:", 10)
            if book[sheet].cell(r, 2).value != node:
                raise ValueError(f"{member} {sheet}: market node is {book[sheet].cell(r, 2).value!r}, not {node}")
        b = book["Battery"]
        for label in BATTERY:
            r = label_row(b, 1, label, 20)
            out[label.lower().replace(" ", "_")] = {
                "discharge_mw": number(b.cell(r, 3).value), "charge_mw": number(b.cell(r, 4).value),
                "energy_mwh": number(b.cell(r, 5).value), "cells": f"Battery!C{r}:E{r}"}
        for sheet, labels in (("Wind", WIND), ("Solar", SOLAR)):
            sh = book[sheet]
            for key, label in labels.items():
                r = label_row(sh, 1, label, 25)
                out[key] = {"value": number(sh.cell(r, 2).value), "cell": f"{sheet}!B{r}"}
        # Thermal: fuel label in column A starts a block; capacity (MW) in column C on unit rows.
        th, fuel, thermal = book["Thermal"], None, {}
        head = label_row(th, 1, "Fuel & Plant type", 15)
        if "Net generating capacity" not in str(th.cell(head, 3).value):
            raise ValueError(f"{member} Thermal: unexpected header {th.cell(head, 3).value!r}")
        for r in range(head + 1, th.max_row + 1):
            a, cap = th.cell(r, 1).value, th.cell(r, 3).value
            if a not in (None, ""):
                fuel = str(a).strip()
            if fuel and cap is not None:
                t = thermal.setdefault(fuel, {"mw": 0.0, "rows": []})
                t["mw"] += number(cap)
                t["rows"].append(r)
        out["thermal_mw_by_fuel"] = {k: {"mw": v["mw"], "cells": f"Thermal!C{v['rows'][0]}:C{v['rows'][-1]}"}
                                     for k, v in thermal.items()}
        return out


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw-dir", type=Path)
    p.add_argument("--out", type=Path, help="output file (default: local_only/lt/scenario-drafts/e4-de-nt-<date>.json)")
    args = p.parse_args()
    try:
        raw = args.raw_dir or Path((REPO / "local_only/lt/source-audit/latest-approved-batch.txt").read_text().strip())
        fuel_path, fuel_src = verified(raw, FUEL)
        cap_path, cap_src = verified(raw, CAPACITY)
        with ZipFile(cap_path) as z:
            nodes = {n: {str(y): node_year(z, n, y) for y in YEARS} for n in NODES}
        draft = {"kind": "e4_scenario_source_draft", "ready": False, "zone": "DE_LU", "nodes": list(NODES),
                 "source_scenario": "TYNDP 2026 National Trends (draft edition, June 2026)",
                 "source_currency_basis": "real 2024 EUR (methodology workbook T5!B2)",
                 "attribution": "TYNDP 2026 Scenarios (ENTSO-E/ENTSOG), CC BY 4.0",
                 "extracted": date.today().isoformat(), "source_files": [fuel_src, cap_src],
                 "fuel_and_co2": fuel_prices(fuel_path), "fleet": nodes,
                 "pending": ["2027 method (no TYNDP 2027 source year)", "demand series (not in the approved batch)",
                             "hydro/pumped storage, interconnectors (not extracted)",
                             "real 2024 -> 2026 EUR conversion (ADR-E05)", "low/high lever magnitudes",
                             "merchant share of utility-scale batteries", "DE00+LUG1 aggregation"]}
        out = args.out or REPO / "local_only/lt/scenario-drafts" / f"e4-de-nt-{date.today().strftime('%Y%m%d')}.json"
        out.write_text(json.dumps(draft, indent=2, sort_keys=True, allow_nan=False) + "\n", encoding="utf-8")
        de = nodes["DE00"]
        print(f"{'DE00':8} {'PV GW':>7} {'on GW':>7} {'off GW':>7} {'BESS util MW':>13} {'MWh':>8} {'resid MW':>9} {'gas MW':>8} {'coal+lig MW':>11}")
        for y in map(str, YEARS):
            d, th = de[y], de[y]["thermal_mw_by_fuel"]
            gas = sum(v["mw"] for k, v in th.items() if "gas" in k.lower())
            coal = sum(v["mw"] for k, v in th.items() if "coal" in k.lower() or "lignite" in k.lower())
            print(f"{y:8} {d['pv_gw']['value']:7.1f} {d['onshore_gw']['value']:7.1f} {d['offshore_gw']['value']:7.1f} "
                  f"{d['battery_utility_scale']['discharge_mw']:13.0f} {d['battery_utility_scale']['energy_mwh']:8.0f} "
                  f"{d['battery_residential']['discharge_mw']:9.0f} {gas:8.0f} {coal:11.0f}")
        print("thermal fuels seen:", sorted(de["2030"]["thermal_mw_by_fuel"]))
        print(f"written to {out}")
    except (ValueError, KeyError, OSError, BadZipFile) as exc:
        print(f"e4 DE draft failed: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
