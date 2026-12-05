"""E3 renewable input check: model vs observed variable-renewable output (pure functions, offline).

Why it exists: the 2023/2024 hindcasts get wind energy wrong by zone and technology (2023 scratch
check: DE onshore +17% with 100% peak capacity factor, DE offshore +58%, ES onshore -28%, SE3 -36%),
so the price calibration was partly correcting a wrong input. This module measures the error per
zone and technology and derives correction factors from fit-year energy only (no prices).
Who calls it: scripts/lt_vre_observed_fetch.py (request list, receipts), scripts/lt_vre_check.py
(comparison, factors) and unit tests. No network, lake or PyPSA imports.

Invariants:
- Observed hours are used only when every sub-interval of the hour is present (never filled); a
  partial hour is counted and reported, not averaged from what is there.
- A factor is learned only from fit years and only from energy (observed / model available); the
  check years only report how well it holds.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

import numpy as np

CODE_VERSION = "lt-vre-check-1"
FMT = "%Y%m%d%H%M"


def fetch_windows(year: int, per_year: int) -> list[tuple[datetime, datetime]]:
    """UTC windows covering `year` with one day of margin each side, split into `per_year` parts of
    whole days (ENTSO-E serves at most one year per request; local days straddle UTC midnight)."""
    if per_year < 1:
        raise ValueError("fetch_windows_per_year must be >= 1")
    start = datetime(year, 1, 1, tzinfo=timezone.utc) - timedelta(days=1)
    end = datetime(year + 1, 1, 1, tzinfo=timezone.utc) + timedelta(days=1)
    days = (end - start).days
    cuts = [start + timedelta(days=round(i * days / per_year)) for i in range(per_year + 1)]
    return list(zip(cuts[:-1], cuts[1:]))


def request_params(eic: str, psr: str, start: datetime, end: datetime) -> dict:
    """ENTSO-E 16.1.B&C Actual Generation per Production Type (A75/A16) for one bidding zone and one
    production type (one type per request keeps a half-year document far below the 50 MB response
    cap; an all-types DE day is ~200 KB). The token is added by the fetcher."""
    return {"documentType": "A75", "processType": "A16", "in_Domain": eic, "psrType": psr,
            "periodStart": start.strftime(FMT), "periodEnd": end.strftime(FMT)}


def hourly_generation(doc, eic: str, psr_types: dict[str, str]) -> tuple[dict, dict]:
    """Parsed A75 document -> ({tech: {naive UTC hour: MW}}, {tech: partial-hour count}).

    Only generation series of the zone itself (inBiddingZone = eic, no outBiddingZone; the guide
    marks consumption such as pumping with outBiddingZone). Several series of one type in one
    interval are summed (ENTSO-E may split a type over series); an hour's value is the mean of its
    sub-intervals (time-weighted) and is kept only when they cover the whole hour."""
    from atlas_pipelines.sources.entsoe import day_ahead as da

    tech_of = {psr: tech for tech, psr in psr_types.items()}
    sums: dict[str, dict] = defaultdict(lambda: defaultdict(float))   # tech -> interval start -> MW
    mins: dict[str, dict] = defaultdict(dict)                         # tech -> interval start -> minutes
    for s in doc.series:
        tech = tech_of.get(s.psr_type)
        if tech is None or s.in_eic != eic or s.zone_eic is not None:
            continue
        for p in s.periods:
            # da.expand applies the curve type (A03 lists only changes; the value holds until the
            # next listed position), so an omitted position is a repeat, not a missing value.
            for _, a, _b, value in da.expand(p, s.curve_type):
                if mins[tech].setdefault(a, p.minutes) != p.minutes:
                    raise ValueError(f"{tech}: interval {a} published at two resolutions")
                sums[tech][a] += value
    out, partial = {}, {}
    for tech, series in sums.items():
        # Resolution is per period: zones moved from 60 to 15 minutes during 2024 (CZ, FR, PL
        # documents mix both). An hour is complete when its intervals cover exactly 60 minutes;
        # its value is the time-weighted mean.
        hours: dict = defaultdict(list)
        for t, x in series.items():
            hours[t.replace(minute=0, second=0, microsecond=0, tzinfo=None)].append((x, mins[tech][t]))
        out[tech] = {h: sum(x * m for x, m in v) / 60 for h, v in hours.items() if sum(m for _, m in v) == 60}
        partial[tech] = sum(1 for v in hours.values() if sum(m for _, m in v) != 60)
    return out, partial


def compare(observed: np.ndarray, available: np.ndarray, capacity_mw: float) -> dict:
    """Error statistics of model available output vs observed output over the same hours."""
    if observed.shape != available.shape or observed.size == 0:
        raise ValueError("observed and model series must be non-empty and aligned")
    if not (np.isfinite(observed).all() and np.isfinite(available).all()):
        raise ValueError("non-finite values (never filled)")
    om, am = float(observed.mean()), float(available.mean())
    corr = float(np.corrcoef(observed, available)[0, 1]) if observed.std() > 0 and available.std() > 0 else None
    return {"hours": int(observed.size), "observed_mean_mw": om, "model_mean_mw": am,
            "energy_ratio": am / om if om > 0 else None,
            "observed_p99_mw": float(np.quantile(observed, 0.99)), "model_p99_mw": float(np.quantile(available, 0.99)),
            "model_capacity_mw": capacity_mw,
            "observed_peak_cf": float(observed.max()) / capacity_mw if capacity_mw > 0 else None,
            "model_peak_cf": float(available.max()) / capacity_mw if capacity_mw > 0 else None,
            "correlation": corr}


def energy_factor(observed: np.ndarray, available: np.ndarray) -> float:
    """Correction factor from fit-year energy: observed / model available. Refused when either side
    has no energy (a factor would be meaningless, not 1)."""
    om, am = float(observed.sum()), float(available.sum())
    if om <= 0 or am <= 0:
        raise ValueError("no energy on one side; no factor")
    return om / am


def fetch_requests(cfg: dict, neighbour_zones: dict) -> list[dict]:
    """Every (zone, year, window, technology) request for zones marked `observed: fetch`, years =
    fit_years + check_years. EICs come only from the market registry's neighbour_zones; a fetch zone
    without one is refused (never typed into this tool's config)."""
    years = sorted(set(cfg["fit_years"]) | set(cfg["check_years"]))
    out = []
    for zone, z in cfg["zones"].items():
        if z["observed"] != "fetch":
            continue
        eic = (neighbour_zones.get(zone) or {}).get("eic")
        if not eic:
            raise ValueError(f"{zone}: no EIC in config/markets/entsoe.yaml neighbour_zones")
        for year in years:
            for i, (a, b) in enumerate(fetch_windows(year, cfg["fetch_windows_per_year"])):
                for tech, t in cfg["techs"].items():
                    out.append({"zone": zone, "eic": eic, "year": year, "window": i, "tech": tech,
                                "psr": t["psr"], "start": a, "end": b,
                                "stem": f"{zone}_{year}_w{i}_{t['psr']}_A75_A16"})
    return out


def irena_totals(text: str, names: dict[str, str], technology: dict[str, str], year: int) -> dict:
    """{(country, tech): MW} from the IRENASTAT CSV text (comment lines start with '#'). A configured
    country/technology absent from the file for `year` is absent from the result (never zero)."""
    import csv
    import io

    country_of = {v: k for k, v in names.items()}
    tech_of = {v: k for k, v in technology.items()}
    out: dict = {}
    lines = [ln for ln in text.splitlines() if not ln.startswith("#")]
    for r in csv.DictReader(io.StringIO("\n".join(lines))):
        c, t = country_of.get(r["Country/area"]), tech_of.get(r["Technology"])
        if c is None or t is None or r["Year"] != str(year):
            continue
        value = (r.get("Electricity capacity statistics") or "").strip()
        if value:   # an empty cell is not reported, not zero
            out[(c, t)] = out.get((c, t), 0.0) + float(value)
    return out


def capacity_scales(model_mw: dict, target_mw: dict) -> tuple[dict, list]:
    """Per (country, tech) scale = target / model capacity. Returns (scales, refusals): a target
    with no model capacity to scale (needs a spatial distribution, not a factor) and a model
    capacity without a target are refused and listed, never guessed."""
    scales, refused = {}, []
    for key in sorted(set(model_mw) | set(target_mw)):
        m, t = model_mw.get(key, 0.0), target_mw.get(key)
        if t is None:
            refused.append({"key": list(key), "reason": "no IRENA total", "model_mw": m})
        elif m <= 0:
            if t > 0:
                refused.append({"key": list(key), "reason": "IRENA total but no model capacity", "irena_mw": t})
        else:
            scales[key] = t / m
    return scales, refused


def select_factors(fits: dict, min_observed_peak_cf: float) -> tuple[dict, dict]:
    """fits: {zone: {tech: {"k": float|None, "observed_peak_cf": float|None}}} from the fit year.
    Returns ({zone: {tech: k}}, {zone: {tech: decision}}). A fit is accepted when its observed peak
    reaches min_observed_peak_cf of the (national) model capacity; otherwise the zone gets the median
    k of the accepted zones of that technology. A technology with no accepted zone gets no factor
    (the zone keeps its availability unchanged, recorded), never an invented one."""
    accepted: dict[str, list] = {}
    for zone, techs in fits.items():
        for tech, f in techs.items():
            if f.get("k") is not None and (f.get("observed_peak_cf") or 0) >= min_observed_peak_cf:
                accepted.setdefault(tech, []).append(f["k"])
    k, decision = {}, {}
    for zone, techs in fits.items():
        for tech, f in techs.items():
            if f.get("k") is not None and (f.get("observed_peak_cf") or 0) >= min_observed_peak_cf:
                k.setdefault(zone, {})[tech] = f["k"]
                decision.setdefault(zone, {})[tech] = "fitted"
            elif accepted.get(tech):
                k.setdefault(zone, {})[tech] = float(np.median(accepted[tech]))
                decision.setdefault(zone, {})[tech] = (f"median of {len(accepted[tech])} accepted "
                                                       f"(observed peak cf {f.get('observed_peak_cf')})")
            else:
                decision.setdefault(zone, {})[tech] = "no factor (no accepted zone for this technology)"
    return k, decision


def factor_rows(k: dict, zone_buses: dict, buses_by_country: dict, techs, accepted: dict | None = None) -> tuple[list, dict]:
    """Expand zone factors to every renewable bus: rows (bus, tech, k) and {bus: {tech: source}}.
    A bus of a compared zone takes that zone's k; any other bus takes the median of the compared
    zones' k for the technology (the same fallback as an incomplete observed series), taken over
    `accepted` (the fitted, not fallback, factors) when given. A bus may belong to one zone only."""
    zone_of = {}
    for zone, buses in zone_buses.items():
        for b in buses:
            if b in zone_of:
                raise ValueError(f"bus {b} in zones {zone_of[b]} and {zone}")
            zone_of[b] = zone
    rows, source = [], {}
    for tech in techs:
        ks = [z[tech] for z in (accepted if accepted is not None else k).values() if tech in z]
        fallback = float(np.median(ks)) if ks else None
        for b in sorted(b for bs in buses_by_country.values() for b in bs):
            zone = zone_of.get(b)
            if zone is not None and tech in k.get(zone, {}):
                rows.append((b, tech, k[zone][tech]))
                source.setdefault(b, {})[tech] = zone
            elif fallback is not None:
                rows.append((b, tech, fallback))
                source.setdefault(b, {})[tech] = f"median of {len(ks)} zones"
    return rows, source
