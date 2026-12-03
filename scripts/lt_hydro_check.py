"""Check a solved rolling-horizon network against the observed reservoir targets (LT-E2, ADR-E08).

Why: Atlas patch 0007 lets the model miss a hand-off target at a price; a miss must never be silent.
This recomputes every window's hand-off target independently of the patch (from targets.csv, the
PyPSA config and the network's own capacities) and reports the solved level next to it.
Run in the PyPSA-Eur env (needs pypsa), from the repo root:

  local_only/lt/pypsa-eur/.pixi/envs/default/python.exe -I scripts/lt_hydro_check.py \
      config/lt/pypsa/atlas-hist-year-2023-hydro.yaml

Writes handoffs.csv and monthly_fill.csv next to the solved network; prints the largest misses.
"""
import sys
from pathlib import Path

import pandas as pd
import pypsa
import yaml

REPO = Path(__file__).resolve().parents[1]
PYPSA_DIR = REPO / "local_only/lt/pypsa-eur"


def main(config_path: str) -> int:
    cfg = yaml.safe_load((REPO / config_path).read_text(encoding="utf-8"))
    run, opts = cfg["run"]["name"], cfg["solving"]["options"]
    tcfg = cfg["atlas"]["hydro_reservoir_targets"]
    targets = pd.read_csv((PYPSA_DIR / tcfg["file"]).resolve(), parse_dates=["week_start_utc", "week_end_utc"])
    net_path = PYPSA_DIR / f"results/{run}/networks/solved_2050.nc"
    n = pypsa.Network(net_path)
    su = n.storage_units[(n.storage_units.carrier == "hydro") & n.storage_units.bus.isin(set(targets.zone))]
    cap = (su.p_nom * su.max_hours).groupby(su.bus).sum()
    soc = n.storage_units_t.state_of_charge[su.index].T.groupby(su.bus).sum().T

    step, N = opts["horizon"] - opts["overlap"], len(n.snapshots)
    handoffs = [min(i + step, N) - 1 for i in range(0, N, step)]
    rows = []
    for k, h in enumerate(sorted(set(handoffs))):
        ts = n.snapshots[h]
        for z in cap.index:
            r = targets[(targets.zone == z) & (targets.week_start_utc <= ts) & (ts < targets.week_end_utc)]
            if len(r) != 1:
                raise SystemExit(f"{z}: {len(r)} published weeks at {ts}")
            target = float(r.fraction_of_max.iloc[0]) * cap[z]
            rows.append({"window": k + 1, "handoff_utc": ts, "zone": z, "target_mwh": target,
                         "solved_mwh": float(soc.at[ts, z]), "deviation_mwh": float(soc.at[ts, z]) - target,
                         "deviation_pct_of_capacity": 100 * (float(soc.at[ts, z]) - target) / cap[z]})
    df = pd.DataFrame(rows)
    out = net_path.parent
    df.to_csv(out / "handoffs.csv", index=False)
    fill = (soc / cap).groupby(soc.index.month).mean().round(3)
    fill.to_csv(out / "monthly_fill.csv")
    worst = df.reindex(df.deviation_pct_of_capacity.abs().sort_values(ascending=False).index).head(10)
    print(f"{len(df)} hand-off checks over {df.window.nunique()} windows; "
          f"misses > 0.1% of capacity: {(df.deviation_pct_of_capacity.abs() > 0.1).sum()}")
    print(worst.to_string(index=False))
    print("mean monthly fill (fraction of model capacity):")
    print(fill.to_string())
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
