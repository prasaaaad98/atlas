"""Compare the model's reservoir inflow with the inflow implied by observations (LT-E2, ADR-E08).

Why: with reservoir levels steered to observations, a window's release = model inflow + observed
drawdown, so the model inflow's seasonal shape drives seasonal hydro output and Nordic prices. This
puts the model's monthly inflow (upstream build_hydro_profile, in the solved network) next to the
observed implied inflow (scripts/lt_hydro_reservoir_fetch.py build-inflow; a lower bound: spill is
unpublished). Both are shown as shares of the year, plus annual totals. Also writes the model's
monthly reservoir inflow and run-of-river potential per zone (model_hydro_monthly_<year>.csv) for the
within-country rebalance. The network must be a run without patch 0008 (refused otherwise).
Run in the PyPSA-Eur env from the repo root:

  local_only/lt/pypsa-eur/.pixi/envs/default/python.exe -I scripts/lt_hydro_inflow_compare.py \
      local_only/lt/pypsa-eur/results/atlas-hist-year-2023/networks/solved_2050.nc 2023 [end|start]
"""
import sys
from pathlib import Path

import pandas as pd
import pypsa
import yaml

REPO = Path(__file__).resolve().parents[1]
BUILDS = REPO / "local_only/lt/hydro-reservoirs"


def main(net_path: str, year: int, reading: str = "end") -> int:
    sys.stdout.reconfigure(encoding="utf-8")
    build = sorted(d for d in BUILDS.glob("entsoe-hydro-reservoirs-*") if (d / "inflow_monthly.csv").exists())[-1]
    obs = pd.read_csv(build / "inflow_monthly.csv")
    obs = obs[(obs.reading == reading) & (obs.year == year)]
    # The model side must be upstream's inflow: a run with patch 0008 saves its reshaped inflow. The
    # solved file does not carry the Atlas config, so find the run's config by its run name.
    run = Path(net_path).parts[Path(net_path).parts.index("results") + 1]
    cfgs = [c for c in (REPO / "config/lt/pypsa").glob("*.yaml")
            if ((yaml.safe_load(c.read_text(encoding="utf-8")) or {}).get("run") or {}).get("name") == run]
    if len(cfgs) != 1:
        raise SystemExit(f"run {run!r}: expected one config in config/lt/pypsa, found {len(cfgs)}")
    if ((yaml.safe_load(cfgs[0].read_text(encoding="utf-8")).get("atlas") or {}).get("hydro_inflow_shape")):
        raise SystemExit(f"run {run!r} was solved with atlas.hydro_inflow_shape; use a run without it")
    n = pypsa.Network(REPO / net_path)
    su = n.storage_units[n.storage_units.carrier == "hydro"]
    w = n.snapshot_weightings.generators
    inflow = n.storage_units_t.inflow[su.index].mul(w, axis=0).T.groupby(su.bus).sum().T
    inflow = inflow[inflow.index.year == year]
    model = inflow.groupby(inflow.index.month).sum()
    # Run-of-river potential (p_max_pu x p_nom) per bus and month, for the within-country rebalance.
    g = n.generators[n.generators.carrier == "ror"]
    ror = (n.generators_t.p_max_pu.reindex(columns=g.index).fillna(0) * g.p_nom).mul(w, axis=0).T.groupby(g.bus).sum().T
    ror = ror[ror.index.year == year].groupby(ror[ror.index.year == year].index.month).sum()
    mh = pd.DataFrame([{"zone": z, "year": year, "month": m, "reservoir_inflow_mwh": float(model.at[m, z]),
                        "ror_potential_mwh": float(ror.at[m, z]) if z in ror.columns else 0.0}
                       for z in model.columns for m in model.index])
    mh.to_csv(build / f"model_hydro_monthly_{year}.csv", index=False)
    rows = []
    for zone, g in obs.groupby("zone"):
        if zone not in model.columns:
            continue
        g = g.set_index("month").implied_inflow_mwh
        complete = len(g) == 12
        for m in range(1, 13):
            rows.append({"zone": zone, "month": m, "model_mwh": float(model.at[m, zone]),
                         "observed_mwh": float(g[m]) if m in g.index else None, "observed_year_complete": complete})
    df = pd.DataFrame(rows)
    df["model_share"] = df.model_mwh / df.groupby("zone").model_mwh.transform("sum")
    df["observed_share"] = df.observed_mwh / df.groupby("zone").observed_mwh.transform("sum")
    df.loc[~df.observed_year_complete, "observed_share"] = None
    out = build / f"inflow_compare_{year}_{reading}.csv"
    df.to_csv(out, index=False)
    pd.set_option("display.width", 200)
    print(f"monthly share of annual inflow, {year}, reading={reading} (model | observed lower bound)")
    piv = df.pivot(index="zone", columns="month", values=["model_share", "observed_share"]).round(3) * 100
    for zone in piv.index:
        ms = " ".join(f"{v:5.1f}" for v in piv.loc[zone, "model_share"])
        os_ = " ".join("  n/a" if pd.isna(v) else f"{v:5.1f}" for v in piv.loc[zone, "observed_share"])
        tot = df[df.zone == zone]
        print(f"{zone} model    {ms}  | {tot.model_mwh.sum() / 1e6:6.2f} TWh")
        print(f"{'':6} observed {os_}  | {tot.observed_mwh.sum() / 1e6:6.2f} TWh"
              + ("" if tot.observed_year_complete.all() else "  (year incomplete)"))
    print(f"wrote {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], int(sys.argv[2]), *(sys.argv[3:4])))
