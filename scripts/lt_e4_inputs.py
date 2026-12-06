"""Extract Germany's (DE00 + LUG1) E4 scenario inputs from the owner-run E4 fetch, offline.

Why: the E4 scenarios need demand, hydro, interconnector, behind-the-meter, economic-variant fuel/CO2
and currency inputs that the E0 batch did not hold (config/lt/e4-fetch-request.yaml). ADR-E05: no
invented scenario values, so every number here carries its archive member and sheet/cell (or CSV
column) and every file is checked against its fetch receipt before it is opened.

What it does NOT decide (recorded as findings for the owner, not resolved silently):
  - which demand components add up to the modelled load (each component is reported separately);
  - how TYNDP's projected climate years map onto our historical weather years;
  - a currency factor for a year the HICP file does not cover (reported as unavailable; the owner
    chose real 2025 EUR on 2026-12-06 because the fetch ends at 2025-12).

Caller: `make lt-e4-inputs` (isolated PyPSA env: openpyxl is pinned there). The pure helpers
(hicp_*, hydro_csv_stats, column_stats) are imported by pipelines/tests/unit/test_lt_e4_inputs.py.
Output: local_only/lt/scenario-drafts/e4-de-inputs-<date>.json (research draft, ready: false).
Attribution: "TYNDP 2026 Scenarios" (CC BY 4.0); Eurostat HICP (prc_hicp_aind / prc_hicp_midx).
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

from lt_e4_fetch import latest_batch, verified

REPO = Path(__file__).resolve().parents[1]
CODE_VERSION = "lt-e4-inputs-1"
NODES = ("DE00", "LUG1")                       # DE_LU = DE00 + LUG1 (owner 2026-12-05)
STORAGE_NODES = ("LUV1",)                      # Vianden pumped storage, inside DE_LU (owner 2026-12-06)
PEMMDB_YEARS = (2030, 2035, 2040, 2050)
HYDRO_NODES = ("DE00", "LUG1", "LU00")         # LU00 read only to check it against LUG1
CENTRAL_YEARS = (2030, 2035, 2040, 2050)       # target years in Demand.zip / Line-data / BTM
VARIANT_YEARS = (2035, 2040)                   # the economic variants ship demand for these only
PRICE_YEARS = (2030, 2035, 2040, 2050)
# Electricity demand components (file name prefix inside Demand/<year>/). Hydrogen, methane and
# synthetic-fuel files are other carriers and are not read here.
DEMAND_PARTS = ("ELECTRICITY_MARKET", "ELECTRICITY_PROSUMER", "EV_FIXED_LOAD_PROFILES_ELECTRICITY_MARKET",
                "EV_FIXED_LOAD_PROFILES_ELECTRICITY_PROSUMER", "ELECTRICITY_PROSUMER_BEHIND_THE_METER_FIXED_LOAD")
GRID_HEAD = ("Border", "TY2026_2025TY Direct NTC (MW)", "TY2026_2025TY Indirect NTC (MW)",
             "Summary Direction 1", "Summary Direction 2")
HICP_FROM = 2024                               # TYNDP values are real 2024 EUR (methodology T5!B2)
HICP_WANTED = 2025                             # owner 2026-12-06: real 2025 EUR (no 2026 HICP in the fetch)
HICP_GEO = "EA20"                              # owner 2026-12-05: euro-area deflator; DE for comparison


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
            if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v)                     or (v < 0 and not allow_negative):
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


# Fixed electricity demand = these four components summed over DE00 + LUG1 (README 2026-12-06: "electricity
# demand ... e-market and prosumer", "fixed passenger EV charging ... street (e-market) and prosumer",
# "fixed load ... behind-the-meter"; T38: the BTM load is the home-battery dispatch). Not included because
# TYNDP solves them inside its own model: flexible EV charging, hybrid heat pumps, electrolysers.
FIXED_PARTS = DEMAND_PARTS
METHODOLOGY = "TYNDP_2026_Scenario_Methodology_DataTables.xlsx"


def demand_totals(dem: dict, losses: dict | None = None, reference: dict | None = None) -> dict:
    """Per target year and climate column: fixed demand (sum of FIXED_PARTS over NODES), annual units.

    Climate columns must be the same set in every part and node (else error: no mixing of weather
    scenarios). An absent part/sheet contributes nothing and is listed. With `losses` (node -> year ->
    fraction of net demand, T39) a second total adds them per node. With `reference` (the central
    demand), a part absent from `dem` is taken from it for the same year and climate columns: README 6,
    "for all other data categories, the National Trends + dataset should be considered as the reference".
    """
    out = {}
    for y, parts in dem.items():
        cols, totals, absent = None, {}, []
        for part in FIXED_PARTS:
            f = parts.get(part, {"absent": True})
            if f.get("absent") and reference is not None and not reference.get(y, {}).get(part, {"absent": True}).get("absent"):
                f = reference[y][part]
                absent.append(f"{part} (taken from central)")
            elif f.get("absent"):
                absent.append(part)
                continue
            for node in NODES:
                nd = f["nodes"][node]
                if nd.get("absent"):
                    absent.append(f"{part}/{node}")
                    continue
                these = set(nd["climate_columns"])
                if cols is None:
                    cols = these
                elif these != cols:
                    raise ValueError(f"{y} {part}/{node}: climate columns {sorted(these)} differ from {sorted(cols)}")
                for c, v in nd["climate_columns"].items():
                    t = totals.setdefault(c, {"net": 0.0, "with_losses": 0.0, "by_node": {n: 0.0 for n in NODES}})
                    t["net"] += v["sum"]
                    t["by_node"][node] += v["sum"]
        for c, t in totals.items():
            if losses is not None:
                t["with_losses"] = sum(t["by_node"][n] * (1 + losses[n][y]["value"]) for n in NODES)
            else:
                del t["with_losses"]
        out[y] = {"climate_columns": totals, "absent": absent}
    return out


def loss_factors(path: Path) -> dict:
    """T39 transmission+distribution loss shares (fraction of net demand) for NODES, by label."""
    import openpyxl
    wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
    try:
        rows = list(wb["T39"].iter_rows(min_row=1, max_row=80, max_col=6, values_only=True))
    finally:
        wb.close()
    heads = [i for i, r in enumerate(rows) if r[1] == "Year"]          # labels sit in column B
    units = [r for r in rows if r[1] == "Unit"]
    if len(heads) != 1 or not units or "Net Demand" not in str(units[0][2]):
        raise ValueError("T39: Year/Unit header rows not found in column B")
    years = {str(v): j for j, v in enumerate(rows[heads[0]]) if isinstance(v, int)}
    out = {}
    for node in NODES:
        hit = [i for i, r in enumerate(rows) if r[1] == node]
        if len(hit) != 1:
            raise ValueError(f"T39: node {node} found {len(hit)} times")
        out[node] = {y: {"value": rows[hit[0]][j], "cell": f"T39!{_col(j + 1)}{hit[0] + 1}"} for y, j in years.items()}
    return out


# ---------- workbook readers (openpyxl, isolated env) ----------

def pemmdb_hydro(z: ZipFile, node: str, year: int) -> dict:
    """Hydro sheet of one PEMMDB node workbook: every labelled capacity row (column A label, B value).

    Read by label, never by position; rows stop at the first hourly block ("Date"). Empty sheets give {}.
    """
    member = f"PEMMDB_2.X/{year}/PEMMDB_{node}_NationalTrends_{year}.xlsx"
    wb = _book(z.read(member))
    try:
        ws = wb["Hydro"]
        rows = list(ws.iter_rows(min_row=1, max_row=80, max_col=2, values_only=True))
        tags = [r[1] for r in rows[:10] if r[0] == "Market Node:"]
        if tags != [node]:
            raise ValueError(f"{member} Hydro: market node label gives {tags!r}, not [{node!r}]")
        out = {}
        for i, (a, b) in enumerate(rows[1:], start=2):
            if a == "Date":
                break
            if isinstance(a, str) and a.strip() and isinstance(b, (int, float)) and not isinstance(b, bool):
                label = " ".join(a.split())
                if label in out:
                    raise ValueError(f"{member} Hydro: label {label!r} twice")
                if not math.isfinite(b) or b < 0:
                    raise ValueError(f"{member} Hydro: {label!r} = {b!r}")
                out[label] = {"value": b, "cell": f"Hydro!B{i}"}
        return {"member": member, "rows": out}
    finally:
        wb.close()


def hydro_capacity(path: Path) -> dict:
    with ZipFile(path) as z:
        return {node: {str(y): pemmdb_hydro(z, node, y) for y in PEMMDB_YEARS} for node in (*NODES, *STORAGE_NODES)}

def _book(data: bytes):
    import openpyxl
    return openpyxl.load_workbook(io.BytesIO(data), read_only=True, data_only=True)


def _col(j: int) -> str:
    from openpyxl.utils import get_column_letter
    return get_column_letter(j)


# Components that are net loads (may be negative in an hour); all others must be >= 0.
NET_PARTS = ("ELECTRICITY_PROSUMER_BEHIND_THE_METER_FIXED_LOAD",)


def demand_file(z: ZipFile, member: str, year: int, allow_negative: bool = False) -> dict:
    """DE00 / LUG1 sheets of one hourly demand workbook: per filled climate column, annual sum and peak."""
    wb = _book(z.read(member))
    try:
        out = {"member": member, "nodes": {}}
        for node in NODES:
            if node not in wb.sheetnames:
                out["nodes"][node] = {"absent": True}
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
            for j, s in stats["columns"].items():
                cols[str(head[9][j - 1])] = {"ws": head[10][j - 1], "sum": s["sum"], "peak": s["max"], "min": s["min"],
                                            "cells": f"{node}!{_col(j)}12:{_col(j)}{11 + stats['hours']}"}
            out["nodes"][node] = {"hours": stats["hours"], "climate_columns": cols,
                                  "unit": "not stated in the sheet (hourly values; sum = annual energy in value-hours)"}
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


def demand(path: Path, root: str, years) -> dict:
    out = {}
    with ZipFile(path) as z:
        names = [n for n in z.namelist() if "__MACOSX" not in n]
        for y in years:
            folder = f"{root}/Demand/{y}/" if root != "Demand" else f"Demand/{y}/"
            out[str(y)] = {}
            for part in DEMAND_PARTS:
                m = demand_member(names, folder, part)
                out[str(y)][part] = demand_file(z, m, y, part in NET_PARTS) if m else {"absent": True}
                print(f"  demand {root} {y} {part}: {'read' if m else 'absent'}", file=sys.stderr, flush=True)
    return out


def hydro(path: Path) -> dict:
    out, raw = {}, {}
    with ZipFile(path) as z:
        for n in z.namelist():
            if "__MACOSX" in n or not n.startswith("Hydro-Inflow/Hydro Inflows/") or not n.endswith(".csv"):
                continue
            stem = n.rsplit("/", 1)[1][:-4]                      # e.g. DE00_Hydro_Inflows_HRR_2030
            node, _, _, kind, year = stem.split("_")
            if node not in HYDRO_NODES:
                continue
            data = z.read(n)
            raw[(node, kind, year)] = data
            out.setdefault(year, {}).setdefault(node, {})[kind] = {"member": n, **hydro_csv_stats(data.decode("utf-8"))}
    checks = {}
    for (node, kind, year), data in raw.items():
        if node == "LU00":
            twin = raw.get(("LUG1", kind, year))
            checks[f"{year}_{kind}"] = "identical" if twin == data else ("LUG1 absent" if twin is None else "differs")
    return {"by_year": out, "lu00_vs_lug1": checks,
            "kinds_note": "file suffix as published (e.g. HRR, HRI, HOL); meaning per the TYNDP README (not fetched)"}


def grid(path: Path) -> dict:
    wb = _book(ZipFile(path).read("Line-data/ReferenceGrid_Electricity.xlsx"))
    try:
        out = {"member": "Line-data/ReferenceGrid_Electricity.xlsx"}
        for y in CENTRAL_YEARS:
            ws = wb[f"Year_{y}"]
            rows = list(ws.iter_rows(min_row=1, max_col=5, values_only=True))
            if tuple(rows[0]) != GRID_HEAD:
                raise ValueError(f"Year_{y}: unexpected header {rows[0]}")
            borders = {}
            for i, r in enumerate(rows[1:], start=2):
                b = str(r[0] or "")
                if not any(n in b.split("-") for n in HYDRO_NODES):
                    continue
                if b in borders:
                    raise ValueError(f"Year_{y}: border {b} listed twice")
                borders[b] = {"direct_2025_mw": r[1], "indirect_2025_mw": r[2], "dir1_mw": r[3], "dir2_mw": r[4],
                              "cells": f"Year_{y}!B{i}:E{i}"}
            out[str(y)] = borders
        out["columns_note"] = ("B/C: 2025 reference NTC; D/E: target-year summary per direction "
                               "(direction 1 = first node to second in the border name)")
        return out
    finally:
        wb.close()


def btm(path: Path) -> dict:
    wb = _book(ZipFile(path).read("BTM-behind_the_meter/Capacities.xlsx"))
    try:
        ws = wb["DE"]
        rows = list(ws.iter_rows(min_row=1, max_row=11, max_col=9, values_only=True))
        if rows[1][1] != "Renewables" or rows[7][1] != "Batteries":
            raise ValueError("BTM Capacities DE: section labels moved")
        ren_years, bat_years, bat_units = rows[2][1:5], rows[8][1:9], rows[9][1:9]
        if tuple(ren_years) != CENTRAL_YEARS:
            raise ValueError(f"BTM renewables years {ren_years}")
        out = {"member": "BTM-behind_the_meter/Capacities.xlsx", "sheet": "DE",
               "renewables_note": rows[1][3], "renewables_gw": {}, "batteries": {}}
        for k, y in enumerate(CENTRAL_YEARS):
            out["renewables_gw"][str(y)] = {"value": rows[4][1 + k], "cell": f"DE!{_col(2 + k)}5"}
            j = 1 + 2 * k
            if bat_years[2 * k] != y or bat_units[2 * k] != "Gen / GW" or bat_units[2 * k + 1] != "Sto / GWh":
                raise ValueError(f"BTM batteries columns for {y} moved")
            out["batteries"][str(y)] = {"gw": rows[10][j], "gwh": rows[10][j + 1], "cells": f"DE!{_col(j + 1)}11:{_col(j + 2)}11"}
        out["countries_in_file"] = wb.sheetnames
        return out
    finally:
        wb.close()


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
    """variant / central per row and year (both real 2024 EUR); identical rows are flagged."""
    out = {}
    for row, by_year in variant.items():
        out[row] = {y: (v["value"] / central[row][y]["value"]) if central[row][y]["value"] else None
                    for y, v in by_year.items()}
    return out


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--raw-dir", type=Path, help="e4-<stamp> fetch folder (default: newest)")
    p.add_argument("--out", type=Path)
    p.add_argument("--skip-demand", action="store_true", help="faster run without the large demand workbooks")
    args = p.parse_args(argv)
    try:
        from lt_e0_draft import CAPACITY, FUEL, verified as e0_verified
        from lt_e4_de_draft import fuel_prices
        raw = args.raw_dir or latest_batch("Demand.zip")
        files = {n: verified(raw, n) for n in ("Line-data.zip", "BTM-behind_the_meter.zip", "Hydro-Inflow.zip",
                                               "High-Economy.zip", "Low-Economy.zip", "hicp_annual_index.json",
                                               "hicp_monthly_index.json", "Demand.zip")}
        e0_raw = Path((REPO / "local_only/lt/source-audit/latest-approved-batch.txt").read_text().strip())
        central_path, central_src = e0_verified(e0_raw, FUEL)
        cap_path, cap_src = e0_verified(e0_raw, CAPACITY)
        meth_path, meth_src = e0_verified(e0_raw, METHODOLOGY)
        losses = loss_factors(meth_path)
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
        draft = {"kind": "e4_scenario_inputs_draft", "code_version": CODE_VERSION, "ready": False, "zone": "DE_LU",
                 "nodes": list(NODES), "extracted": date.today().isoformat(),
                 "attribution": ["TYNDP 2026 Scenarios (ENTSO-E/ENTSOG), CC BY 4.0", "Eurostat HICP (CC BY 4.0)"],
                 "source_files": [s for _, s in files.values()] + [central_src, cap_src, meth_src],
                 "loss_factors_t39": losses,
                 "storage_nodes": list(STORAGE_NODES), "hydro_capacity": hydro_capacity(cap_path),
                 "source_currency_basis": "real 2024 EUR (TYNDP methodology T5!B2)",
                 "fuel_and_co2_central": central, "fuel_and_co2_variants": variants,
                 "currency": currency, "grid": grid(files["Line-data.zip"][0]), "btm": btm(files["BTM-behind_the_meter.zip"][0]),
                 "hydro": hydro(files["Hydro-Inflow.zip"][0])}
        if not args.skip_demand:
            draft["demand_central"] = demand(files["Demand.zip"][0], "Demand", CENTRAL_YEARS)
            draft["demand_high_economy"] = demand(files["High-Economy.zip"][0], "High-Economy", VARIANT_YEARS)
            draft["demand_low_economy"] = demand(files["Low-Economy.zip"][0], "Low-Economy", VARIANT_YEARS)
            draft["demand_fixed_total"] = {"central": demand_totals(draft["demand_central"], losses)}
            for k in ("high_economy", "low_economy"):
                draft["demand_fixed_total"][k] = demand_totals(draft[f"demand_{k}"], losses, draft["demand_central"])
            draft["demand_unit"] = ("MW per hour, so sums are MWh: by magnitude (DE00 market 2030 = 5.8e8; in kW it "
                                    "would be 0.58 TWh for Germany). README: units may differ across datasets.")
            draft["demand_open"] = ["whether the demand series already include T39 grid losses (both totals kept)",
                                    "flexible EV charging, hybrid heat pumps, electrolysers: endogenous in TYNDP, not in the fixed files"]
        out = args.out or REPO / "local_only/lt/scenario-drafts" / f"e4-de-inputs-{date.today().strftime('%Y%m%d')}.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(draft, indent=2, sort_keys=True, allow_nan=False) + "\n", encoding="utf-8")
        print(f"written to {out}")
    except (ValueError, KeyError, OSError, BadZipFile) as exc:
        print(f"e4 inputs failed: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
