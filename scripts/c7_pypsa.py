"""C7 optional: PyPSA vs our LP vs the DP oracle on the same evenly spread real days per zone.

Why: measures what PyPSA adds (ADR-C06). Runs only in pipelines/.venv-pypsa (`make c7-pypsa`).
Reads current silver through Atlas's pointers (hash-checked), read-only. Writes
reports/crosscheck/c7_pypsa/{pypsa.parquet,summary.md} (internal: ENTSO-E-derived).
Usage: python scripts/c7_pypsa.py LAKE FROM TO PER_ZONE
"""

import sys
import time
from datetime import date, timedelta
from pathlib import Path

import polars as pl

from atlas_pipelines.cli import price_loader
from atlas_pipelines.core.config import markets_dir
from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.defs.sim_entsoe import representative_specs
from atlas_pipelines.sim import crosscheck, measure

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipelines" / "tests" / "sim"))
import pypsa_mapping as pypsa_check  # noqa: E402  (the shared spec->StorageUnit mapping, PHASE_C_PLAN.md §5.3)

lake, first, last, per_zone = sys.argv[1], date.fromisoformat(sys.argv[2]), date.fromisoformat(sys.argv[3]), int(sys.argv[4])
market = load_registry(markets_dir())["entsoe"]
load = price_loader(lake, market, from_atlas=True)
rows = []
for zone in market.zones:
    days = [first + timedelta(days=i) for i in range((last - first).days + 1)]
    days = [d for d in days if load(zone, d) is not None]
    for d in crosscheck.pick_days(days, per_zone):
        df = load(zone, d).sort("interval_start_utc")
        pr, mi = df["price"].to_list(), df["interval_minutes"].to_list()
        for spec in representative_specs():
            r = crosscheck.check_day(pr, mi, spec)
            t0 = time.perf_counter()
            v = pypsa_check.solve_value(pr, mi, spec)
            ms = (time.perf_counter() - t0) * 1000
            diff = v - r["lp_value"]
            ok = abs(diff) <= crosscheck.TOL_EUR or (r["used_milp"] and diff >= -crosscheck.TOL_EUR)
            rows.append({"zone": zone, "local_date": d, "spec_id": spec.spec_id, "lp": r["lp_value"], "oracle": r["oracle_value"],
                         "pypsa": v, "pypsa_minus_lp": diff, "used_milp": r["used_milp"], "agrees": ok,
                         "lp_ms": r["lp_ms"], "oracle_ms": r["oracle_ms"], "pypsa_ms": ms})
df = pl.DataFrame(rows)
out = Path("reports/crosscheck/c7_pypsa")
out.mkdir(parents=True, exist_ok=True)
df.write_parquet(out / "pypsa.parquet")
lines = ["# C7: PyPSA vs LP vs DP oracle", "", "**Internal: not for distribution (ENTSO-E-derived).**", "",
         f"Days: {per_zone} per zone evenly spread over {first}..{last} (Atlas current pointers). Machine: {measure.machine()}.", "",
         "| zone | checks | agree | MILP days | max abs(PyPSA-LP) non-MILP | PyPSA-LP on MILP days (max) | LP ms | oracle ms | PyPSA ms |",
         "|---|---|---|---|---|---|---|---|---|"]
for z in market.zones:
    g = df.filter(pl.col("zone") == z)
    nm, mm = g.filter(~pl.col("used_milp")), g.filter(pl.col("used_milp"))
    lines.append(f"| {z} | {g.height} | {g['agrees'].sum()} | {mm.height} | {nm['pypsa_minus_lp'].abs().max():.2e} | "
                 f"{(mm['pypsa_minus_lp'].max() if mm.height else 0):.4f} | {g['lp_ms'].mean():.1f} | {g['oracle_ms'].mean():.0f} | "
                 f"{g['pypsa_ms'].mean():.0f} |")
(out / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
print("\n".join(lines))
sys.exit(0 if df["agrees"].all() else 4)
