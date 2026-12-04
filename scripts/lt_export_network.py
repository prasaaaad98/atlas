"""Export a solved PyPSA network's bus prices and solve facts to plain files (LT-E1 wrapper).

Why: Atlas's main venv has no PyPSA (isolated runtime, ADR-E01). This script runs ONLY in the
pinned PyPSA-Eur environment and writes CSV + JSON that the main venv reads.
Called by: atlas_pipelines.defs.lt_benchmark (subprocess) or by hand.
Usage: <pypsa-env python> -I scripts/lt_export_network.py <solved.nc> <out_dir>
Invariant: values are copied, never filled; a missing or non-finite price is reported, not fixed.
Outputs: prices.csv (snapshot_utc, bus, price), summary.json (hash, sizes, objective, shedding),
state.csv (lt-export-2, for E3 calibration): per snapshot and AC bus, load, variable-renewable
available and dispatched power, conventional available and dispatched power, storage dispatch and
state of charge, line losses, DC-link imports and AC imports (derived; see system_state), all MW
(MWh for energy). The summary records the carrier classification and the state checks, so a wrong
sign or a missing component is visible (the Atlas export task blocks on them).
"""
import csv
import hashlib
import json
import math
import sys
from pathlib import Path

import pypsa

EXPORT_VERSION = "lt-export-2"
# Variable renewables: output limited by weather (p_max_pu time series); their curtailment is the
# model's renewable surplus. Everything else except load shedding counts as conventional.
VRE = ("offwind-ac", "offwind-dc", "offwind-float", "onwind", "ror", "solar", "solar-hsat", "solar rooftop")
STATE_COLUMNS = ("load_mw", "vre_available_mw", "vre_dispatch_mw", "conv_available_mw", "conv_dispatch_mw",
                 "storage_dispatch_mw", "storage_soc_mwh", "storage_energy_mwh", "link_net_import_mw",
                 "ac_net_import_implied_mw")


def bus_sum(frame, buses_of, ac):
    """Columns (components) summed per bus; a bus without such components gets 0 (a true zero:
    the component does not exist there), so every AC bus has every column."""
    if frame.shape[1] == 0:
        return frame.reindex(columns=ac).fillna(0.0) * 0
    return frame.T.groupby(buses_of.reindex(frame.columns)).sum().T.reindex(columns=ac, fill_value=0.0)


def branch_import(static, t, ac):
    """Net power delivered to each bus by branches. PyPSA's p0/p1 are the power WITHDRAWN at
    bus0/bus1, so what a branch delivers to a bus is -p."""
    if not len(static):
        return None
    return -bus_sum(t.p0.reindex(columns=static.index), static.bus0, ac) - bus_sum(t.p1.reindex(columns=static.index), static.bus1, ac)


def system_state(n, ac):
    """Per snapshot and AC bus state for E3 calibration, plus checks.

    Observed 2026-12-04 (PyPSA 1.4.0, PyPSA-Eur v2026.11.1, rolling horizon, transmission losses on):
    lines_t.p0/p1 are zero except in the last window (48 h), while line losses, link flows,
    generators, storage and loads are stored. Where flows are stored, p0 + p1 = loss: the flows
    already carry the losses. AC imports are therefore DERIVED per bus as what closes that bus's
    balance (load - supply - link imports; what arrives, net of losses), named `_implied`, and
    checked: over the system they equal minus the line losses each hour, they stay within connected
    line ratings, and they equal the stored flows wherever flows are stored."""
    gens = n.generators[n.generators.carrier != "load"]
    pmax = n.get_switchable_as_dense("Generator", "p_max_pu")[gens.index]
    avail = pmax * gens.p_nom_opt
    disp = n.generators_t.p.reindex(columns=gens.index)
    vre = gens.index[gens.carrier.isin(VRE)]
    conv = gens.index[~gens.carrier.isin(VRE)]
    su = n.storage_units
    out = {
        "load_mw": bus_sum(n.loads_t.p, n.loads.bus, ac),
        "vre_available_mw": bus_sum(avail[vre], gens.bus, ac),
        "vre_dispatch_mw": bus_sum(disp[vre], gens.bus, ac),
        "conv_available_mw": bus_sum(avail[conv], gens.bus, ac),
        "conv_dispatch_mw": bus_sum(disp[conv], gens.bus, ac),
        "storage_dispatch_mw": bus_sum(n.storage_units_t.p.reindex(columns=su.index), su.bus, ac),
        "storage_soc_mwh": bus_sum(n.storage_units_t.state_of_charge.reindex(columns=su.index), su.bus, ac),
    }
    zero = out["load_mw"] * 0
    cap = (su.p_nom_opt * su.max_hours).groupby(su.bus).sum().reindex(ac, fill_value=0.0)
    out["storage_energy_mwh"] = zero + cap
    loss = n.lines_t.get("loss")
    system_loss = loss.reindex(columns=n.lines.index).fillna(0.0).sum(axis=1) if loss is not None and loss.shape[1] else zero.iloc[:, 0] * 0
    links = branch_import(n.links, n.links_t, ac)
    out["link_net_import_mw"] = zero if links is None else links
    shed = n.generators.index[n.generators.carrier == "load"]
    shed_mw = bus_sum(n.generators_t.p.reindex(columns=shed).fillna(0.0), n.generators.bus, ac) if len(shed) else zero
    implied = (out["load_mw"] - out["vre_dispatch_mw"] - out["conv_dispatch_mw"]
               - out["storage_dispatch_mw"] - out["link_net_import_mw"] - shed_mw)
    out["ac_net_import_implied_mw"] = implied
    # Check 1: over the system, what lines deliver = minus what they lose (tests load, supply,
    # storage, links and losses together).
    system_gap = float((implied.sum(axis=1) + system_loss).abs().max())
    # Check 2: a bus cannot import or export more than its connected AC lines can carry.
    rating = n.lines.s_nom_opt * n.lines.s_max_pu
    limit = (rating.groupby(n.lines.bus0).sum().reindex(ac, fill_value=0.0)
             + rating.groupby(n.lines.bus1).sum().reindex(ac, fill_value=0.0))
    over_rating = float((implied.abs() - limit).clip(lower=0).to_numpy().max())
    # Check 3: where line flows are stored, the derived imports equal them.
    stored = branch_import(n.lines, n.lines_t, ac)
    hours = stored.abs().sum(axis=1) > 1e-6 if stored is not None else None
    stored_gap = (float((implied[hours] - stored[hours]).abs().to_numpy().max())
                  if hours is not None and hours.any() else None)
    checks = {"system_ac_import_gap_mw": system_gap, "ac_import_over_line_rating_mw": over_rating,
              "stored_line_flow_hours": int(hours.sum()) if hours is not None else 0,
              "implied_vs_stored_line_flow_gap_mw": stored_gap}
    return out, checks, {"vre": sorted(set(gens.carrier[vre])), "conventional": sorted(set(gens.carrier[conv])),
                         "storage_units": sorted(set(su.carrier))}


def main(network_path: str, out_dir: str) -> int:
    path, out = Path(network_path), Path(out_dir)
    out.mkdir(parents=True, exist_ok=False)          # never overwrite an earlier export
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    n = pypsa.Network(str(path))
    ac = n.buses.index[n.buses.carrier == "AC"]
    prices = n.buses_t.marginal_price.reindex(columns=ac)
    with open(out / "prices.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["snapshot_utc", "bus", "price"])
        for t, row in prices.iterrows():
            for bus, value in row.items():
                w.writerow([t.isoformat(), bus, "" if value != value else repr(float(value))])
    # Upstream models load shedding as generators with carrier "load"; any dispatch means
    # demand was not met and prices at those hours are the shedding cost, not a market price.
    shed = n.generators.index[n.generators.carrier == "load"]
    shed_mwh = float(n.generators_t.p.reindex(columns=shed).fillna(0).sum().sum()) if len(shed) else 0.0
    state, state_checks, carriers = system_state(n, ac)
    with open(out / "state.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["snapshot_utc", "bus", *STATE_COLUMNS])
        for t in n.snapshots:
            for bus in ac:
                w.writerow([t.isoformat(), bus, *(repr(float(state[c].at[t, bus])) for c in STATE_COLUMNS)])
    values = prices.to_numpy().ravel()
    summary = {
        "network": str(path), "sha256": digest, "pypsa_version": pypsa.__version__,
        "snapshots": len(n.snapshots), "first_snapshot": str(n.snapshots[0]), "last_snapshot": str(n.snapshots[-1]),
        "ac_buses": [{"bus": b, "country": n.buses.at[b, "country"]} for b in ac],
        "objective": float(n.objective) if getattr(n, "objective", None) is not None else None,
        "price_cells": int(values.size),
        "non_finite_prices": int(sum(1 for v in values if not math.isfinite(v))),
        "load_shedding_generators": len(shed), "load_shed_mwh": shed_mwh,
        "export_version": EXPORT_VERSION, "state_columns": list(STATE_COLUMNS), "carriers": carriers,
        "state_checks": state_checks,
    }
    (out / "summary.json").write_text(json.dumps(summary, indent=1), encoding="utf-8")
    print(json.dumps({k: v for k, v in summary.items() if k != "ac_buses"}))
    return 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:3]))
