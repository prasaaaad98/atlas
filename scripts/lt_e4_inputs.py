"""Extract E4 scenario inputs for every modelled country from the owner-run E4 fetch, offline.

Why: the E4 scenarios need demand, fleet, hydro, interconnector, behind-the-meter, economic-variant
fuel/CO2 and currency inputs per target year. The model covers DE_LU and its neighbours (the countries
of the hindcast config) so cross-border flows are realistic (PHASE_E_PLAN 3; owner 2026-12-06: TYNDP
inputs for every modelled country, not only DE_LU). ADR-E05: no invented scenario values, so every
number carries its archive member and sheet/cell (or CSV column), and every file is checked against
its fetch receipt before it is opened.

Aggregation: TYNDP nodes are summed per zone. Zone = country, except DE and LU which form DE_LU
(DE00 + LUG1 demand, LUV1 Vianden storage; owner 2026-12-05/06). Within-country splits onto model
buses are NOT made here (the scenario config builder uses the hindcast's own bus shares). Excluded
nodes are listed with the reason.
Rules: fixed demand = market + prosumer + fixed EV + BTM load, used as given (the NT+ KPI energy
balance closes without a loss term, so T39 losses are already in or not modelled; adding them would
double count; T39 totals kept for reference only); flexible EV charging, hybrid heat pumps and
electrolysers left out (owner 2026-12-06, known limitation; sized from the KPI dashboard); grid
connected wind/solar = TYNDP "Total" minus "dedicated" and "Shared RES" (KPI dashboard: shared RES
produce 0 TWh electricity, they feed electrolysers). Every zone is checked against the NT+ KPI dashboard.

Caller: `make lt-e4-inputs` (isolated PyPSA env: openpyxl, pyyaml). Pure helpers are imported by
pipelines/tests/unit/test_lt_e4_inputs.py. Output: local_only/lt/scenario-drafts/e4-inputs-<date>.json
(research draft, ready: false). Attribution: "TYNDP 2026 Scenarios" (CC BY 4.0); Eurostat HICP.
"""
import argparse
import csv
import io
import json
import math
import sys
from datetime import date
from pathlib import Path
from zipfile import BadZipFile, ZipFile

import yaml

from lt_e4_fetch import latest_batch, verified

REPO = Path(__file__).resolve().parents[1]
CODE_VERSION = "lt-e4-inputs-3"
KPI = "NT+_KPI_Dashboard.xlsx"
COUNTRIES_FROM = REPO / "config/lt/pypsa/atlas-hist-year-2023-vre.yaml"   # the hindcast's country set
ZONE_OF = {"DE": "DE_LU", "LU": "DE_LU"}                                    # other countries: zone = country
STORAGE_NODES = ("LUV1",)                      # Vianden pumped storage, inside DE_LU (owner 2026-12-06)
EXCLUDED_NODES = {
    "LUF1": "no demand sheet; PEMMDB capacities are zero; not part of the DE_LU decision (owner 2026-12-06)",
    "FR15": "no demand sheet in Demand.zip; not on the FR mainland node; meaning not stated in the files",
    "LU00": "hydro inflow files identical to LUG1 for every year (checked); LUG1 only, never both",
}
PEMMDB_YEARS = (2030, 2035, 2040, 2050)
CENTRAL_YEARS = (2030, 2035, 2040, 2050)       # target years in Demand.zip / Line-data / BTM
VARIANT_YEARS = (2035, 2040)                   # the economic variants ship demand for these only
PRICE_YEARS = (2030, 2035, 2040, 2050)
# Electricity demand components (file name prefix inside Demand/<year>/). Hydrogen, methane and
# synthetic-fuel files are other carriers and are not read here.
DEMAND_PARTS = ("ELECTRICITY_MARKET", "ELECTRICITY_PROSUMER", "EV_FIXED_LOAD_PROFILES_ELECTRICITY_MARKET",
                "EV_FIXED_LOAD_PROFILES_ELECTRICITY_PROSUMER", "ELECTRICITY_PROSUMER_BEHIND_THE_METER_FIXED_LOAD")
NET_PARTS = ("ELECTRICITY_PROSUMER_BEHIND_THE_METER_FIXED_LOAD",)   # net loads: may be negative in an hour
GRID_HEAD = ("Border", "TY2026_2025TY Direct NTC (MW)", "TY2026_2025TY Indirect NTC (MW)",
             "Summary Direction 1", "Summary Direction 2")
METHODOLOGY = "TYNDP_2026_Scenario_Methodology_DataTables.xlsx"
HICP_FROM = 2024                               # TYNDP values are real 2024 EUR (methodology T5!B2)
HICP_WANTED = 2025                             # owner 2026-12-06: real 2025 EUR (no 2026 HICP in the fetch)
HICP_GEO = "EA20"                              # owner 2026-12-05: euro-area deflator; DE for comparison


def countries(path: Path = COUNTRIES_FROM) -> list[str]:
    return [str(c) for c in yaml.safe_load(path.read_text(encoding="utf-8"))["countries"]]


def zone_of(node: str, model: list[str]) -> str | None:
    """Zone of a TYNDP node (e.g. DKW1 -> DK, LUG1 -> DE_LU); None if outside the model or excluded."""
    if node in EXCLUDED_NODES or node[:2] not in model:
        return None
    return ZONE_OF.get(node[:2], node[:2])


# ---------- pure helpers (stdlib only; unit-tested on the real files) ----------

def hicp_value(js: dict, **coords) -> float | None:
    """One value of a Eurostat JSON-stat 2.0 dataset; None when that cell is not published."""
    idx, stride = 0, 1
    for dim, size in reversed(list(zip(js["id"], js["size"]))):
        cat = js["dimension"][dim]["category"]["index"]
        pos = cat[coords[dim]] if isinstance(cat, dict) else cat.index(coords[dim])
        idx += pos * stride
        stride *= size
    v = js["value"].get(str(idx)) if isinstance(js["value"], dict) else js["value"][idx]
    return None if v is None else float(v)


def hicp_conversion(annual: dict, monthly: dict, geo: str = HICP_GEO, wanted: int = HICP_WANTED) -> dict:
    """Real-EUR factor from HICP_FROM to `wanted` (annual averages), or the reason it cannot be made.

    Rule recorded in central.yaml: annual average if published, else the mean of the published months
    of `wanted`. If neither exists the factor is NOT invented: available False, plus the latest full
    year that could be used instead (an owner decision).
    """
    years = list(annual["dimension"]["time"]["category"]["index"])
    months = list(monthly["dimension"]["time"]["category"]["index"])
    base = hicp_value(annual, freq="A", unit="INX_A_AVG", coicop="CP00", geo=geo, time=str(HICP_FROM))
    if base is None:
        raise ValueError(f"HICP {geo} {HICP_FROM} annual average missing")
    out = {"geo": geo, "from_year": HICP_FROM, "from_index": base, "wanted_year": wanted,
           "annual_last": years[-1], "monthly_last": months[-1],
           "annual_updated": annual.get("updated"), "monthly_updated": monthly.get("updated"),
           "index_unit": "INX_A_AVG (annual average index, 2015=100)"}
    target = hicp_value(annual, freq="A", unit="INX_A_AVG", coicop="CP00", geo=geo, time=str(wanted)) \
        if str(wanted) in years else None
    if target is not None:
        return {**out, "available": True, "basis": "annual average", "to_index": target, "factor": target / base}
    got = [m for m in months if m.startswith(f"{wanted}-")]
    vals = [hicp_value(monthly, freq="M", unit="I15", coicop="CP00", geo=geo, time=m) for m in got]
    vals = [v for v in vals if v is not None]
    if vals:
        mean = sum(vals) / len(vals)        # I15 and INX_A_AVG are both 2015=100
        return {**out, "available": True, "basis": f"mean of {len(vals)} published months", "months": got,
                "to_index": mean, "factor": mean / base}
    latest = max(int(y) for y in years
                 if hicp_value(annual, freq="A", unit="INX_A_AVG", coicop="CP00", geo=geo, time=y) is not None)
    li = hicp_value(annual, freq="A", unit="INX_A_AVG", coicop="CP00", geo=geo, time=str(latest))
    return {**out, "available": False,
            "reason": f"no {wanted} annual or monthly HICP in the fetched files (last month {months[-1]})",
            "latest_full_year": latest, "latest_full_year_index": li, "latest_full_year_factor": li / base}


def hydro_csv_stats(text: str) -> dict:
    """Inflow CSV, daily (DAY) or weekly (WEEK), columns WS..: periods, columns, annual sum per column.

    The unit is not stated in the file; sums are reported in the file's own unit.
    """
    rows = list(csv.reader(io.StringIO(text)))
    head, body = rows[0], [r for r in rows[1:] if r]
    width = len(head)
    while width > 1 and head[width - 1] == "":            # trailing blank columns (e.g. PT00 HPI files)...
        width -= 1
    if any(c.strip() for r in body for c in r[width:]):   # ...are dropped only if every cell in them is blank
        raise ValueError("hydro CSV: values under a blank header")
    head, body = head[:width], [r[:width] for r in body]
    if head[0] not in ("DAY", "WEEK") or not all(h.startswith("WS") for h in head[1:]):
        raise ValueError(f"unexpected hydro header {head[:3]}")
    if [int(r[0]) for r in body] != list(range(1, len(body) + 1)):
        raise ValueError(f"hydro {head[0]} column is not 1..n")
    sums = {}
    for j, h in enumerate(head[1:], start=1):
        vals = [float(r[j]) for r in body]
        if any(not math.isfinite(v) or v < 0 for v in vals):
            raise ValueError(f"hydro column {h}: negative or non-finite value")
        sums[h] = sum(vals)
    s = list(sums.values())
    return {"resolution": head[0].lower(), "periods": len(body), "columns": len(sums),
            "first_column": head[1], "last_column": head[-1], "annual_sum_mean": sum(s) / len(s),
            "annual_sum_min": min(s), "annual_sum_max": max(s), "annual_sum_by_column": sums}


def column_stats(rows, first_col: int = 3, allow_negative: bool = False) -> dict:
    """Per filled column of an hourly block (rows of cell values): hours, sum, min, max.

    A column counts as filled when it has any value; a filled column with a gap is an error (missing
    stays missing, never filled). Negative values are refused unless allow_negative (a net load,
    e.g. behind-the-meter load after rooftop PV, can export).
    """
    acc: dict[int, list[float]] = {}
    n = 0
    for r in rows:
        n += 1
        for j, v in enumerate(r[first_col - 1:], start=first_col):
            if v is None:
                if j in acc:
                    raise ValueError(f"column {j}: gap at data row {n}")
                continue
            if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) \
                    or (v < 0 and not allow_negative):
                raise ValueError(f"column {j}: invalid value {v!r} at data row {n}")
            if j not in acc:
                if n != 1:
                    raise ValueError(f"column {j}: starts at data row {n}, not 1")
                acc[j] = []
            acc[j].append(float(v))
    bad = [j for j, v in acc.items() if len(v) != n]
    if bad:
        raise ValueError(f"columns {bad}: shorter than the block ({n} rows)")
    return {"hours": n, "columns": {j: {"sum": sum(v), "min": min(v), "max": max(v)} for j, v in acc.items()}}


# ---------- demand totals and losses ----------

def demand_totals(dem: dict, zones: dict[str, str], losses: dict | None = None, reference: dict | None = None) -> dict:
    """Per zone, target year and climate column: fixed demand (sum of DEMAND_PARTS over the zone's nodes).

    `zones` maps demand node -> zone. Climate columns must be the same set in every part and node of a
    zone (else error: no mixing of weather scenarios). An absent part or sheet contributes nothing and is
    listed. With `losses` (node -> year -> {"value"}, T39) a second total adds them per node; a node
    without a T39 row makes that zone's with_losses None (listed, not guessed). With `reference` (the
    central demand) a part absent from `dem` is taken from it (README 6: NT+ is the reference).
    """
    out: dict = {}
    for y, parts in dem.items():
        acc: dict = {}
        for part in DEMAND_PARTS:
            f = parts.get(part, {"absent": True})
            borrowed = False
            if f.get("absent") and reference is not None and not reference.get(y, {}).get(part, {"absent": True}).get("absent"):
                f, borrowed = reference[y][part], True
            for node, zone in zones.items():
                z = acc.setdefault(zone, {"cols": None, "totals": {}, "absent": [], "no_t39": set()})
                if f.get("absent"):
                    if part not in z["absent"]:
                        z["absent"].append(part)
                    continue
                if borrowed and f"{part} (taken from central)" not in z["absent"]:
                    z["absent"].append(f"{part} (taken from central)")
                nd = f["nodes"].get(node, {"absent": True})
                if nd.get("absent"):
                    z["absent"].append(f"{part}/{node}")
                    continue
                these = set(nd["climate_columns"])
                if z["cols"] is None:
                    z["cols"] = these
                elif these != z["cols"]:
                    raise ValueError(f"{zone} {y} {part}/{node}: climate columns {sorted(these)} differ from {sorted(z['cols'])}")
                for c, v in nd["climate_columns"].items():
                    t = z["totals"].setdefault(c, {"net": 0.0, "by_node": {}})
                    t["net"] += v["sum"]
                    t["by_node"][node] = t["by_node"].get(node, 0.0) + v["sum"]
        for zone, z in acc.items():
            for c, t in z["totals"].items():
                if losses is None:
                    continue
                missing = [n for n in t["by_node"] if n not in losses]
                z["no_t39"].update(missing)
                t["with_losses_reference"] = None if missing else sum(v * (1 + losses[n][y]["value"]) for n, v in t["by_node"].items())
                # Selected total: the series as given. The NT+ KPI energy balance closes without a loss term
                # (generation + net imports = demand + pumping + electrolysers + heat + batteries + EVs), so
                # TYNDP uses these series unchanged; adding T39 losses would double count (2026-12-06).
                t["selected"], t["selected_basis"] = t["net"], "as given (TYNDP NT+ energy balance has no loss term)"
            out.setdefault(zone, {})[y] = {"climate_columns": z["totals"], "absent": z["absent"],
                                           "nodes_without_t39": sorted(z["no_t39"])}
    return out


def loss_factors(path: Path, nodes: list[str]) -> dict:
    """T39 transmission+distribution loss shares (fraction of net demand) for the nodes that have a row."""
    import openpyxl
    wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
    try:
        rows = list(wb["T39"].iter_rows(min_row=1, max_row=120, max_col=6, values_only=True))
    finally:
        wb.close()
    heads = [i for i, r in enumerate(rows) if r[1] == "Year"]          # labels sit in column B
    units = [r for r in rows if r[1] == "Unit"]
    if len(heads) != 1 or not units or "Net Demand" not in str(units[0][2]):
        raise ValueError("T39: Year/Unit header rows not found in column B")
    years = {str(v): j for j, v in enumerate(rows[heads[0]]) if isinstance(v, int)}
    out = {}
    for node in nodes:
        hit = [i for i, r in enumerate(rows) if r[1] == node]
        if len(hit) > 1:
            raise ValueError(f"T39: node {node} found {len(hit)} times")
        if hit:
            out[node] = {y: {"value": rows[hit[0]][j], "cell": f"T39!{_col(j + 1)}{hit[0] + 1}"} for y, j in years.items()}
    return out


# ---------- workbook readers (openpyxl, isolated env) ----------

def _book(data: bytes):
    import openpyxl
    return openpyxl.load_workbook(io.BytesIO(data), read_only=True, data_only=True)


def _col(j: int) -> str:
    from openpyxl.utils import get_column_letter
    return get_column_letter(j)


def _node_tag_ok(rows, node: str) -> bool:
    tags = [r[1] for r in rows[:10] if r and r[0] == "Market Node:"]
    return tags in ([node], [node.removesuffix("_OFF")])         # offshore workbooks say "DEKF", not "DEKF_OFF"


def _labelled(rows, sheet: str, member: str, stop: str = "Date") -> dict:
    """Column-A label -> {value, cell} for numeric column-B rows, until `stop`; duplicate labels refused."""
    out = {}
    for i, r in enumerate(rows, start=1):
        a, b = r[0], r[1] if len(r) > 1 else None
        if a == stop:
            break
        if a == "Market Node:" or not (isinstance(a, str) and a.strip()):
            continue
        if isinstance(b, (int, float)) and not isinstance(b, bool):
            label = " ".join(a.split())
            if label in out:
                raise ValueError(f"{member} {sheet}: label {label!r} twice")
            if not math.isfinite(b) or b < 0:
                raise ValueError(f"{member} {sheet}: {label!r} = {b!r}")
            out[label] = {"value": b, "cell": f"{sheet}!B{i}"}
    return out


def pemmdb_node(z: ZipFile, node: str, year: int) -> dict:
    """Fleet of one PEMMDB node workbook, read by label: wind/solar/hydro rows, batteries, thermal per fuel."""
    member = f"PEMMDB_2.X/{year}/PEMMDB_{node}_NationalTrends_{year}.xlsx"
    wb = _book(z.read(member))
    try:
        out = {"member": member}
        for sheet in ("Wind", "Solar", "Hydro"):
            rows = list(wb[sheet].iter_rows(min_row=1, max_row=80, max_col=2, values_only=True))
            if not _node_tag_ok(rows, node):
                raise ValueError(f"{member} {sheet}: market node label is not {node}")
            out[sheet.lower()] = _labelled(rows, sheet, member)
        rows = list(wb["Battery"].iter_rows(min_row=1, max_row=20, max_col=5, values_only=True))
        if not _node_tag_ok(rows, node):
            raise ValueError(f"{member} Battery: market node label is not {node}")
        out["battery"] = {}
        for i, r in enumerate(rows, start=1):
            if r[0] in ("Battery Utility Scale", "Battery Residential"):
                key = r[0].lower().replace(" ", "_")
                if key in out["battery"]:
                    raise ValueError(f"{member} Battery: {r[0]!r} twice")
                vals = [0 if v in (None, "") else v for v in r[2:5]]
                if any(isinstance(v, bool) or not isinstance(v, (int, float)) or v < 0 for v in vals):
                    raise ValueError(f"{member} Battery: {r[0]!r} has {r[2:5]!r}")
                out["battery"][key] = {"discharge_mw": vals[0], "charge_mw": vals[1], "energy_mwh": vals[2],
                                       "cells": f"Battery!C{i}:E{i}"}
        rows = list(wb["Thermal"].iter_rows(min_row=1, max_col=3, values_only=True))
        if not _node_tag_ok(rows, node):
            raise ValueError(f"{member} Thermal: market node label is not {node}")
        head = [i for i, r in enumerate(rows) if r[0] == "Fuel & Plant type"]
        if len(head) != 1 or "Net generating capacity" not in str(rows[head[0]][2]):
            raise ValueError(f"{member} Thermal: header not found")
        fuel, thermal = None, {}
        for i in range(head[0] + 1, len(rows)):
            a, cap = rows[i][0], rows[i][2]
            if a not in (None, ""):
                fuel = str(a).strip()
            if fuel and isinstance(cap, (int, float)) and not isinstance(cap, bool):
                if cap < 0 or not math.isfinite(cap):
                    raise ValueError(f"{member} Thermal: row {i + 1} capacity {cap!r}")
                t = thermal.setdefault(fuel, {"mw": 0.0, "rows": []})
                t["mw"] += cap
                t["rows"].append(i + 1)
        out["thermal_mw_by_fuel"] = {k: {"mw": v["mw"], "cells": f"Thermal!C{v['rows'][0]}:C{v['rows'][-1]}"}
                                     for k, v in thermal.items()}
        return out
    finally:
        wb.close()


def _sum_labels(rows: dict, include: str, exclude: str = "\x00") -> float:
    return sum(v["value"] for k, v in rows.items() if include in k and exclude not in k)


def fleet_zone(nodes: dict) -> dict:
    """Zone aggregate of node fleets (node -> pemmdb_node) for one year. Grid-connected = Total - dedicated - shared."""
    def one(label_total: str, tech: str, sheet: str) -> float:
        tot = sum(n[sheet].get(label_total, {"value": 0})["value"] for n in nodes.values())
        off = sum(v["value"] for n in nodes.values() for k, v in n[sheet].items()
                  if tech in k and ("dedicated" in k or "Shared RES" in k))
        return tot - off
    agg = {
        "onshore_gw": one("Installed capacities Onshore wind Total(GW):", "Onshore wind", "wind"),
        "offshore_gw": one("Installed capacities Offshore wind Total (GW):", "Offshore wind", "wind"),
        "pv_gw": one("Installed capacities Photovoltaic (GW):", "Photovoltaic", "solar"),
        "battery_utility": {k: sum(n["battery"].get("battery_utility_scale", {}).get(k, 0) for n in nodes.values())
                            for k in ("discharge_mw", "charge_mw", "energy_mwh")},
        "battery_residential": {k: sum(n["battery"].get("battery_residential", {}).get(k, 0) for n in nodes.values())
                                for k in ("discharge_mw", "charge_mw", "energy_mwh")},
        "thermal_mw_by_fuel": {}, "hydro": {}, "nodes": sorted(nodes)}
    for n in nodes.values():
        for fuel, v in n["thermal_mw_by_fuel"].items():
            agg["thermal_mw_by_fuel"][fuel] = agg["thermal_mw_by_fuel"].get(fuel, 0.0) + v["mw"]
        for label, v in n["hydro"].items():
            agg["hydro"][label] = agg["hydro"].get(label, 0.0) + v["value"]
    return agg


def fleet(path: Path, model: list[str]) -> tuple[dict, dict]:
    with ZipFile(path) as z:
        names = [n for n in z.namelist() if n.endswith(".xlsx") and "__MACOSX" not in n]
        by_node: dict = {}
        for y in PEMMDB_YEARS:
            prefix = f"PEMMDB_2.X/{y}/PEMMDB_"
            for n in names:
                if not n.startswith(prefix):
                    continue
                node = n[len(prefix):].split("_NationalTrends_")[0]
                if zone_of(node, model) is not None:
                    by_node.setdefault(node, {})[str(y)] = pemmdb_node(z, node, y)
    zones: dict = {}
    for node, years in by_node.items():
        for y, d in years.items():
            zones.setdefault(zone_of(node, model), {}).setdefault(y, {})[node] = d
    return by_node, {zn: {y: fleet_zone(nodes) for y, nodes in ys.items()} for zn, ys in zones.items()}


def demand_file(z: ZipFile, member: str, year: int, model: list[str], allow_negative: bool = False) -> dict:
    """Every in-model node sheet of one hourly demand workbook: per filled climate column, annual sum and peak."""
    wb = _book(z.read(member))
    try:
        out = {"member": member, "nodes": {}}
        for node in wb.sheetnames:
            if zone_of(node, model) is None:
                continue
            ws = wb[node]
            head = list(ws.iter_rows(min_row=1, max_row=11, values_only=True))
            if head[2][0] != "Country" or head[2][1] != node or head[4][0] != "Target Year" or head[4][1] != year:
                raise ValueError(f"{member}!{node}: header says {head[2][:2]} / {head[4][:2]}, expected {node} / {year}")
            if head[10][0] != "Date" or head[10][1] != "Hour":
                raise ValueError(f"{member}!{node}: row 11 is not Date/Hour")
            stats = column_stats(ws.iter_rows(min_row=12, values_only=True), allow_negative=allow_negative)
            if stats["hours"] != 8760:
                raise ValueError(f"{member}!{node}: {stats['hours']} hourly rows, expected 8760")
            cols = {}
            for j, st in stats["columns"].items():
                cols[str(head[9][j - 1])] = {"ws": head[10][j - 1], "sum": st["sum"], "peak": st["max"], "min": st["min"],
                                            "cells": f"{node}!{_col(j)}12:{_col(j)}{11 + stats['hours']}"}
            out["nodes"][node] = {"hours": stats["hours"], "climate_columns": cols}
        return out
    finally:
        wb.close()


def demand_member(names: list[str], folder: str, part: str) -> str | None:
    """The single workbook `<part> <year>[ _X].xlsx` in folder; None if absent; error if ambiguous."""
    hits = [n for n in names if n.startswith(folder) and "/" not in n[len(folder):]
            and n[len(folder):].rsplit(" ", 1)[0] == part and n.endswith(".xlsx")]
    if len(hits) > 1:
        raise ValueError(f"{folder}{part}: {len(hits)} candidate files {hits}")
    return hits[0] if hits else None


def demand(path: Path, root: str, years, model: list[str]) -> dict:
    out = {}
    with ZipFile(path) as z:
        names = [n for n in z.namelist() if "__MACOSX" not in n]
        for y in years:
            folder = f"{root}/Demand/{y}/" if root != "Demand" else f"Demand/{y}/"
            out[str(y)] = {}
            for part in DEMAND_PARTS:
                m = demand_member(names, folder, part)
                out[str(y)][part] = demand_file(z, m, y, model, part in NET_PARTS) if m else {"absent": True}
                print(f"  demand {root} {y} {part}: {'read' if m else 'absent'}", file=sys.stderr, flush=True)
    return out


def demand_zones(dem: dict) -> dict[str, str]:
    """Demand node -> zone, from the nodes actually present in any central part (LUG1 -> DE_LU etc.)."""
    nodes = {n for parts in dem.values() for f in parts.values() if not f.get("absent") for n in f["nodes"]}
    return {n: ZONE_OF.get(n[:2], n[:2]) for n in sorted(nodes)}


def hydro(path: Path, model: list[str]) -> dict:
    out, raw = {}, {}
    with ZipFile(path) as z:
        for n in z.namelist():
            if "__MACOSX" in n or not n.startswith("Hydro-Inflow/Hydro Inflows/") or not n.endswith(".csv"):
                continue
            stem = n.rsplit("/", 1)[1][:-4]                      # e.g. DE00_Hydro_Inflows_HRR_2030
            node, _, _, kind, year = stem.split("_")
            if node[:2] not in model:
                continue
            data = z.read(n)
            raw[(node, kind, year)] = data
            if zone_of(node, model) is not None:
                out.setdefault(year, {}).setdefault(node, {})[kind] = {"member": n, **hydro_csv_stats(data.decode("utf-8"))}
    checks = {}
    for (node, kind, year), data in raw.items():
        if node == "LU00":
            twin = raw.get(("LUG1", kind, year))
            checks[f"{year}_{kind}"] = "identical" if twin == data else ("LUG1 absent" if twin is None else "differs")
    if any(v != "identical" for v in checks.values()):
        raise ValueError(f"LU00 hydro is not identical to LUG1: {checks} (exclusion rule no longer holds)")
    return {"by_year": out, "lu00_vs_lug1": checks,
            "kinds_note": "README: HRR run-of-river, HPI pondage, HRI reservoir, HOL open-loop pumping, HCL closed-loop pumping"}


def grid(path: Path, model: list[str]) -> dict:
    wb = _book(ZipFile(path).read("Line-data/ReferenceGrid_Electricity.xlsx"))
    try:
        out = {"member": "Line-data/ReferenceGrid_Electricity.xlsx"}
        for y in CENTRAL_YEARS:
            rows = list(wb[f"Year_{y}"].iter_rows(min_row=1, max_col=5, values_only=True))
            if tuple(rows[0]) != GRID_HEAD:
                raise ValueError(f"Year_{y}: unexpected header {rows[0]}")
            borders = {}
            for i, r in enumerate(rows[1:], start=2):
                b = str(r[0] or "")
                ends = b.split("-")
                if len(ends) != 2 or not any(e[:2] in model for e in ends):
                    continue
                if b in borders:
                    raise ValueError(f"Year_{y}: border {b} listed twice")
                borders[b] = {"direct_2025_mw": r[1], "indirect_2025_mw": r[2], "dir1_mw": r[3], "dir2_mw": r[4],
                              "zones": [zone_of(e, model) for e in ends], "cells": f"Year_{y}!B{i}:E{i}"}
            out[str(y)] = borders
        out["columns_note"] = ("B/C: 2025 reference NTC; D/E: target-year summary per direction "
                               "(direction 1 = first node to second in the border name); zones None = outside the model or excluded")
        return out
    finally:
        wb.close()


def btm(path: Path, model: list[str]) -> dict:
    wb = _book(ZipFile(path).read("BTM-behind_the_meter/Capacities.xlsx"))
    try:
        out = {"member": "BTM-behind_the_meter/Capacities.xlsx", "countries_in_file": wb.sheetnames, "by_country": {}}
        for cc in wb.sheetnames:
            if cc not in model:
                continue
            rows = list(wb[cc].iter_rows(min_row=1, max_row=11, max_col=9, values_only=True))
            if rows[0][0] != cc or rows[1][1] != "Renewables" or rows[7][1] != "Batteries":
                raise ValueError(f"BTM Capacities {cc}: section labels moved")
            if tuple(rows[2][1:5]) != CENTRAL_YEARS:
                raise ValueError(f"BTM {cc} renewables years {rows[2][1:5]}")
            d = {"renewables_note": rows[1][3], "renewables_gw": {}, "batteries": {}}
            for k, y in enumerate(CENTRAL_YEARS):
                d["renewables_gw"][str(y)] = {"value": rows[4][1 + k], "cell": f"{cc}!{_col(2 + k)}5"}
                j = 1 + 2 * k
                if rows[8][j] != y or rows[9][j] != "Gen / GW" or rows[9][j + 1] != "Sto / GWh":
                    raise ValueError(f"BTM {cc} batteries columns for {y} moved")
                d["batteries"][str(y)] = {"gw": rows[10][j], "gwh": rows[10][j + 1], "cells": f"{cc}!{_col(j + 1)}11:{_col(j + 2)}11"}
            out["by_country"][cc] = d
        return out
    finally:
        wb.close()


def kpi_sheet(wb, cc: str) -> dict:
    """One country sheet of the NT+ KPI dashboard: (section, carrier, label) -> {year: {ws: value}}, by label."""
    rows = list(wb[cc].iter_rows(min_row=1, max_col=22, values_only=True))
    years, ws = rows[2], rows[3]
    if rows[2][2] != "I/R" or not str(ws[3]).startswith("WS"):
        raise ValueError(f"KPI {cc}: header rows moved")
    cols, cur = {}, None
    for j in range(3, len(ws)):
        if isinstance(years[j], int):
            cur = years[j]
        if ws[j]:
            cols[j] = (str(cur), str(ws[j]))
    out, section, carrier = {}, None, None
    for r in rows[4:]:
        a, b = r[0], r[1]
        if a and b is None and r[2] is None:                 # section header, e.g. "Consumption [TWh]"
            section, carrier = str(a).strip(), None
            continue
        if a:
            carrier = str(a).strip()
        if b is None or section is None:
            continue
        key = (section, carrier, str(b).strip())
        if key in out:
            raise ValueError(f"KPI {cc}: {key} twice")
        out[key] = {}
        for j, (y, w) in cols.items():
            v = r[j] if j < len(r) else None
            out[key].setdefault(y, {})[w] = v if isinstance(v, (int, float)) and not isinstance(v, bool) else None
    return out


def _kv(sheets: list[dict], key: tuple, y: str, w: str) -> float | None:
    vals = [s.get(key, {}).get(y, {}).get(w) for s in sheets]
    return None if all(v is None for v in vals) else sum(v or 0.0 for v in vals)


def check_residuals(zone: str, year: str, demand_twh: dict, tol_twh: float = 0.01) -> None:
    """Refuse a zone whose fixed demand differs from TYNDP's own (KPI) after the e-market fixed load."""
    for w, v in demand_twh.items():
        r = v["residual_after_supplement"]
        if r is not None and abs(r) > tol_twh:
            raise ValueError(f"{zone} {year} {w}: fixed demand differs from TYNDP's own by {r:+.3f} TWh "
                             "after the e-market fixed load")


def kpi_check(path: Path, model: list[str], fleet_zones: dict, dem: dict | None) -> dict:
    """Compare each zone with TYNDP's own NT+ results: capacities, fixed demand, and size the flexible loads.

    Records differences; never adjusts our values. Flexible load = KPI charging-station load minus our fixed
    EV files, plus electrolyser and heat-pump electricity (the loads the first runs leave out).
    """
    import openpyxl
    wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
    try:
        by_zone: dict = {}
        for cc in model:
            if cc not in wb.sheetnames:
                raise ValueError(f"KPI dashboard has no sheet for {cc}")
            by_zone.setdefault(ZONE_OF.get(cc, cc), []).append(kpi_sheet(wb, cc))
    finally:
        wb.close()
    cap = "Installed Capacity [GW]"
    out = {}
    for zone, sheets in by_zone.items():
        for y in map(str, CENTRAL_YEARS):
            wss = sorted({w for s in sheets for k, v in s.items() for w in v.get(y, {}) if w.startswith("WS")})
            w0 = wss[0]
            f = fleet_zones.get(zone, {}).get(y)
            rec = {"climate_columns": wss}
            if f:
                kp = {"onshore_gw": _kv(sheets, (cap, "Electricity", "Wind Onshore"), y, w0),
                      "offshore_gw": (_kv(sheets, (cap, "Electricity", "Wind Offshore Radial"), y, w0) or 0)
                      + (_kv(sheets, (cap, "Electricity", "Wind Offshore Hub"), y, w0) or 0),
                      "pv_gw": _kv(sheets, (cap, "Electricity", "Solar PV"), y, w0)}
                rec["capacity"] = {k: {"ours": f[k], "kpi": kp[k], "diff": None if kp[k] is None else f[k] - kp[k]} for k in kp}
            if dem is not None and y in dem:
                rec["demand_twh"] = {}
                for w in wss:
                    ours_fixed, ours_ev = 0.0, 0.0
                    for part, fpart in dem[y].items():
                        if fpart.get("absent"):
                            continue
                        for node, nd in fpart["nodes"].items():
                            if ZONE_OF.get(node[:2], node[:2]) != zone:
                                continue
                            v = sum(c["sum"] for c in nd["climate_columns"].values() if c["ws"] == w) / 1e6
                            if part.startswith("EV_"):
                                ours_ev += v
                            else:
                                ours_fixed += v
                    kpi_fixed = _kv(sheets, ("Energy Balance [TWh]", "Electricity -", "Electricity Demand (Native + Fixed)"), y, w)
                    # A fixed e-market load that no Demand.zip file holds (ES: 7.34 TWh in 2030) is taken from its
                    # KPI cell as annual energy; the scenario uses annual energy only (hourly shape = weather year).
                    supplement = _kv(sheets, ("Consumption [TWh]", "Electricity", "Fixed Load (Emarket)"), y, w) or 0.0
                    residual = None if kpi_fixed is None else ours_fixed + supplement - kpi_fixed
                    charging = (_kv(sheets, ("Consumption [TWh]", "Electricity", "Charging Station Load (Prosumer)"), y, w) or 0) \
                        + (_kv(sheets, ("Consumption [TWh]", "Electricity", "Charging Station Load (E-Market)"), y, w) or 0)
                    rec["demand_twh"][w] = {
                        "ours_fixed_without_ev": ours_fixed, "kpi_native_plus_fixed": kpi_fixed,
                        "diff": None if kpi_fixed is None else ours_fixed - kpi_fixed,
                        "emarket_fixed_supplement": supplement, "residual_after_supplement": residual,
                        "annual_selected_twh": ours_fixed + ours_ev + supplement,
                        "ours_fixed_ev": ours_ev, "kpi_ev_charging": charging,
                        "flexible_left_out": {"ev_flexible": charging - ours_ev,
                                              "electrolysers": _kv(sheets, ("Energy Balance [TWh]", "Electricity -", "Electrolyzer Load"), y, w),
                                              "heat": _kv(sheets, ("Energy Balance [TWh]", "Electricity -", "Heat Electrical Usage"), y, w)},
                        "kpi_price_load_weighted_eur_mwh_real2024": _kv(sheets, ("Prices [€/MWh]", "Electricity", "Load-Weighted Average"), y, w)
                        if len(sheets) == 1 else None}
            check_residuals(zone, y, rec.get("demand_twh", {}))
            out.setdefault(zone, {})[y] = rec
    return out


def variant_prices(path: Path, root: str, sheet: str) -> dict:
    from lt_e4_de_draft import fuel_prices
    member = f"{root}/TYNDP2026Scenarios_Fuel_CO2_Prices_{sheet}.xlsx"
    with ZipFile(path) as z:
        data = z.read(member)
    wb = _book(data)
    try:
        header = wb[sheet]["D3"].value
    finally:
        wb.close()
    return {"member": member, "sheet_header_D3": header, "rows": fuel_prices(io.BytesIO(data), sheet, PRICE_YEARS)}


def compare_prices(central: dict, variant: dict) -> dict:
    """variant / central per row and year (both real 2024 EUR)."""
    return {row: {y: (v["value"] / central[row][y]["value"]) if central[row][y]["value"] else None
                  for y, v in by_year.items()} for row, by_year in variant.items()}


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--raw-dir", type=Path, help="e4-<stamp> fetch folder (default: newest with Demand.zip)")
    p.add_argument("--out", type=Path)
    p.add_argument("--skip-demand", action="store_true", help="faster run without the large demand workbooks")
    p.add_argument("--countries", help="comma list overriding the hindcast set (tests use a subset)")
    args = p.parse_args(argv)
    try:
        from lt_e0_draft import CAPACITY, FUEL, verified as e0_verified
        from lt_e4_de_draft import fuel_prices
        model = args.countries.split(",") if args.countries else countries()
        raw = args.raw_dir or latest_batch("Demand.zip")
        files = {n: verified(raw, n) for n in ("Line-data.zip", "BTM-behind_the_meter.zip", "Hydro-Inflow.zip",
                                               "High-Economy.zip", "Low-Economy.zip", "hicp_annual_index.json",
                                               "hicp_monthly_index.json", "Demand.zip")}
        files[KPI] = verified(latest_batch(KPI), KPI)      # its own follow-up fetch folder
        e0_raw = Path((REPO / "local_only/lt/source-audit/latest-approved-batch.txt").read_text().strip())
        central_path, central_src = e0_verified(e0_raw, FUEL)
        cap_path, cap_src = e0_verified(e0_raw, CAPACITY)
        meth_path, meth_src = e0_verified(e0_raw, METHODOLOGY)
        central = fuel_prices(central_path, "NT", PRICE_YEARS)
        variants = {"high_economy": variant_prices(files["High-Economy.zip"][0], "High-Economy", "HEV"),
                    "low_economy": variant_prices(files["Low-Economy.zip"][0], "Low-Economy", "LEV")}
        for v in variants.values():
            v["ratio_to_central"] = compare_prices(central, v["rows"])
        annual = json.loads(files["hicp_annual_index.json"][0].read_text(encoding="utf-8"))
        monthly = json.loads(files["hicp_monthly_index.json"][0].read_text(encoding="utf-8"))
        currency = {g: hicp_conversion(annual, monthly, g) for g in (HICP_GEO, "DE")}
        currency["EA20_2026_check"] = hicp_conversion(annual, monthly, HICP_GEO, 2026)   # evidence for the 2025 choice
        if not currency[HICP_GEO]["available"]:
            raise ValueError(f"HICP {HICP_GEO} {HICP_WANTED} factor not available in the fetch")
        fleet_nodes, fleet_zones = fleet(cap_path, model)
        draft = {"kind": "e4_scenario_inputs_draft", "code_version": CODE_VERSION, "ready": False,
                 "focus_zone": "DE_LU", "countries": model, "zone_of": ZONE_OF, "storage_nodes": list(STORAGE_NODES),
                 "excluded_nodes": EXCLUDED_NODES, "extracted": date.today().isoformat(),
                 "attribution": ["TYNDP 2026 Scenarios (ENTSO-E/ENTSOG), CC BY 4.0", "Eurostat HICP (CC BY 4.0)"],
                 "source_files": [s for _, s in files.values()] + [central_src, cap_src, meth_src],
                 "source_currency_basis": "real 2024 EUR (TYNDP methodology T5!B2)",
                 "fuel_and_co2_central": central, "fuel_and_co2_variants": variants, "currency": currency,
                 "fleet_nodes": fleet_nodes, "fleet_zones": fleet_zones,
                 "known_discrepancies": ["NO PV: PEMMDB e-market PV about 5 GW (NOS1/NOS2/NOM1...) but the NT+ KPI "
                                         "dashboard lists no NO PV capacity; PEMMDB value kept (input database)"],
                 "fleet_rule": "grid-connected wind/solar = TYNDP Total minus dedicated and Shared RES (both feed electrolysers; KPI dashboard)",
                 "grid": grid(files["Line-data.zip"][0], model), "btm": btm(files["BTM-behind_the_meter.zip"][0], model),
                 "hydro_inflow": hydro(files["Hydro-Inflow.zip"][0], model)}
        if not args.skip_demand:
            draft["demand_central"] = demand(files["Demand.zip"][0], "Demand", CENTRAL_YEARS, model)
            draft["demand_high_economy"] = demand(files["High-Economy.zip"][0], "High-Economy", VARIANT_YEARS, model)
            draft["demand_low_economy"] = demand(files["Low-Economy.zip"][0], "Low-Economy", VARIANT_YEARS, model)
            zones = demand_zones(draft["demand_central"])
            losses = loss_factors(meth_path, list(zones))
            draft["demand_nodes"] = zones
            draft["loss_factors_t39"] = losses
            draft["demand_fixed_total"] = {"central": demand_totals(draft["demand_central"], zones, losses)}
            for k in ("high_economy", "low_economy"):
                draft["demand_fixed_total"][k] = demand_totals(draft[f"demand_{k}"], zones, losses, draft["demand_central"])
            draft["demand_rule"] = ("fixed demand as given (NT+ KPI energy balance has no loss term; T39 totals for reference "
                                    "only); flexible EV charging, hybrid heat pumps, electrolysers left out (known limitation; "
                                    "sized in kpi_check)")
            draft["demand_unit"] = ("MW per hour, so sums are MWh: by magnitude (DE00 market 2030 = 5.8e8; in kW it "
                                    "would be 0.58 TWh for Germany). README: units may differ across datasets.")
        draft["kpi_check"] = kpi_check(files[KPI][0], model, fleet_zones, draft.get("demand_central"))
        out = args.out or REPO / "local_only/lt/scenario-drafts" / f"e4-inputs-{date.today().strftime('%Y%m%d')}.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(draft, indent=2, sort_keys=True, allow_nan=False) + "\n", encoding="utf-8")
        print(f"written to {out}")
    except (ValueError, KeyError, OSError, BadZipFile) as exc:
        print(f"e4 inputs failed: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
