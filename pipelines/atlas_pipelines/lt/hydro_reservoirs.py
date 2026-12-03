"""Observed hydro reservoir filling (ENTSO-E 16.1.D) for LT rolling-horizon solves (LT-E2).

Why: with 14-day windows PyPSA-Eur starts every reservoir empty and has no end-of-window value
for water, so reservoirs stay near empty all year (2023 run: 0-4% full; SE3 winter prices far too
high). Observed weekly filling gives each window a start level and an end target.
Who calls it: scripts/lt_hydro_reservoir_fetch.py (fetch/build). Pure functions; no network here.

Invariants:
- request = one area, one calendar year, A72/A16 (the platform's maximum span is one year);
- observed values are kept unchanged; nothing is interpolated or filled in this module.
"""

from __future__ import annotations

CODE_VERSION = "lt_hydro_reservoirs-1"


def request_params(eic: str, year: int) -> dict:
    """ENTSO-E 16.1.D Aggregated Filling Rate of Water Reservoirs and Hydro Storage Plants for one
    area and one calendar year (UTC). Weeks overlapping the year boundary may appear in two years'
    documents; the build keeps one copy and requires both to agree."""
    return {"documentType": "A72", "processType": "A16", "in_Domain": eic,
            "periodStart": f"{year}01010000", "periodEnd": f"{year + 1}01010000"}


def generation_params(eic: str, year: int, psr_type: str) -> dict:
    """ENTSO-E 16.1.B&C actual generation of one production type (B12 = Hydro Water Reservoir) for
    one bidding zone and one calendar year (UTC)."""
    return {"documentType": "A75", "processType": "A16", "in_Domain": eic, "psrType": psr_type,
            "periodStart": f"{year}01010000", "periodEnd": f"{year + 1}01010000"}


# --- parsing ------------------------------------------------------------------------

from dataclasses import dataclass  # noqa: E402
from datetime import datetime, timedelta, timezone  # noqa: E402
from zoneinfo import ZoneInfo  # noqa: E402
import xml.etree.ElementTree as ET  # noqa: E402

from atlas_pipelines.sources.entsoe import day_ahead as da  # noqa: E402


@dataclass(frozen=True)
class Weekly:
    """Observed stored energy per week start (naive UTC) for one area, or why not."""
    values: dict[datetime, float]
    problem: str | None = None
    no_data: bool = False


def local_weeks(start: datetime, end: datetime, tz: str) -> list[datetime]:
    """Week starts (naive UTC) of a P7D Period. Weeks are local calendar weeks (Monday 00:00 in the
    publishing area's time), so a week containing a DST change is 167 or 169 UTC hours. Raises if
    the Period does not start and end on local Monday midnights."""
    z = ZoneInfo(tz)
    a, b = start.astimezone(z), end.astimezone(z)
    for t, what in ((a, "start"), (b, "end")):
        if (t.weekday(), t.hour, t.minute) != (0, 0, 0):
            raise ValueError(f"Period {what} {t.isoformat()} is not a local Monday 00:00 in {tz}")
    days = (b.date() - a.date()).days
    if days <= 0 or days % 7:
        raise ValueError(f"Period {a.date()}..{b.date()} is not a whole number of local weeks")
    out = []
    for k in range(days // 7):
        local = datetime.combine(a.date() + timedelta(days=7 * k), datetime.min.time(), z)
        out.append(local.astimezone(timezone.utc).replace(tzinfo=None))
    return out


def parse_weekly(raw: bytes, eic: str, tz: str) -> Weekly:
    """16.1.D document -> {week start naive UTC: MWh}. Refuses anything that is not exactly a weekly
    MWH series for `eic`; an acknowledgement 'no matching data' is no_data (the area does not publish).
    curveType A03: a listed position's value holds until the next listed position (ENTSO-E encoding
    of repeated values, not a fill); A01 must list every week."""
    if b"<!DOCTYPE" in raw[:4096] or b"<!ENTITY" in raw:
        return Weekly({}, "document contains a DTD/entity declaration")
    try:
        root = ET.fromstring(raw)
    except ET.ParseError as e:
        return Weekly({}, f"not well-formed XML: {e}")
    kind = da._local(root.tag)
    if kind == "Acknowledgement_MarketDocument":
        reason = da._child(root, "Reason")
        ack = da.Acknowledgement(da._text(reason, "code"), da._text(reason, "text"))
        return Weekly({}, None if ack.no_data else f"acknowledgement {ack.code}: {ack.text}", no_data=ack.no_data)
    if kind != "GL_MarketDocument" or da._text(root, "type") != "A72" or da._text(root, "process.processType") != "A16":
        return Weekly({}, f"unexpected document {kind} {da._text(root, 'type')}/{da._text(root, 'process.processType')}")
    values: dict[datetime, float] = {}
    for ts in root:
        if da._local(ts.tag) != "TimeSeries":
            continue
        if da._text(ts, "inBiddingZone_Domain.mRID") != eic:
            return Weekly({}, f"series for other domain {da._text(ts, 'inBiddingZone_Domain.mRID')}")
        if da._text(ts, "quantity_Measure_Unit.name") != "MWH":
            return Weekly({}, f"unit {da._text(ts, 'quantity_Measure_Unit.name')!r}, expected MWH")
        curve = da._text(ts, "curveType")
        if curve not in ("A01", "A03"):
            return Weekly({}, f"curveType {curve!r} not supported")
        for p in ts:
            if da._local(p.tag) != "Period":
                continue
            if da._text(p, "resolution") != "P7D":
                return Weekly({}, f"resolution {da._text(p, 'resolution')!r}, expected P7D")
            try:
                points = [(int(da._text(pt, "position")), float(da._text(pt, "quantity")))
                          for pt in p if da._local(pt.tag) == "Point"]
                weeks = local_weeks(da._ts(da._text(p, "timeInterval", "start"), "Period start"),
                                    da._ts(da._text(p, "timeInterval", "end"), "Period end"), tz)
            except (TypeError, ValueError, da.ParseError) as e:
                return Weekly({}, f"bad period: {e}")
            positions = [k for k, _ in points]
            if not positions or positions[0] != 1 or positions != sorted(set(positions)) or positions[-1] > len(weeks):
                return Weekly({}, f"bad positions {positions[:5]}... for {len(weeks)} weeks")
            if curve == "A01" and positions != list(range(1, len(weeks) + 1)):
                return Weekly({}, "curveType A01 must list every week")
            listed, value = dict(points), None
            for k, start in enumerate(weeks, 1):
                value = listed.get(k, value)
                if start in values and values[start] != value:
                    return Weekly({}, f"week {start} listed twice with different values")
                values[start] = value
    if not values:
        return Weekly({}, "document has no weekly values")
    return Weekly(values)


# --- build ------------------------------------------------------------------------

def merge(docs: list[dict[datetime, float]]) -> tuple[dict[datetime, float], list[str]]:
    """One value per week across a zone's yearly documents. A week published in two documents
    (year boundary) must carry the same value in both; a disagreement is reported and the week dropped."""
    out: dict[datetime, float] = {}
    conflicts: dict[datetime, list[float]] = {}
    for d in docs:
        for w, v in d.items():
            if w in out and out[w] != v:
                conflicts.setdefault(w, [out[w]]).append(v)
            out.setdefault(w, v)
    for w in conflicts:
        out.pop(w)
    return out, [f"{w.isoformat()}: {sorted(set(v))}" for w, v in sorted(conflicts.items())]


def missing_weeks(values: dict[datetime, float], tz: str) -> list[datetime]:
    """Local weeks between the first and last published week that have no value."""
    if not values:
        return []
    first, last = min(values), max(values)
    expected = local_weeks(first.replace(tzinfo=timezone.utc), _next_week(last, tz), tz)
    return [w for w in expected if w not in values]


def _next_week(week_start: datetime, tz: str) -> datetime:
    z = ZoneInfo(tz)
    local = week_start.replace(tzinfo=timezone.utc).astimezone(z)
    return datetime.combine(local.date() + timedelta(days=7), datetime.min.time(), z).astimezone(timezone.utc)


def week_of(values: dict[datetime, float], t: datetime, tz: str) -> datetime | None:
    """The published week (start, naive UTC) containing hour t (naive UTC), or None if unpublished."""
    for w in values:
        if w <= t < _next_week(w, tz).replace(tzinfo=None):
            return w
    return None


def cross_check(zones: dict[str, dict[datetime, float]], total: dict[datetime, float], members: list[str]) -> dict:
    """Do the zone series add up to the country series? Compared on weeks where all are published."""
    weeks = sorted(w for w in total if all(w in zones.get(z, {}) for z in members))
    rel = [abs(sum(zones[z][w] for z in members) - total[w]) / total[w] for w in weeks if total[w]]
    return {"weeks_compared": len(rel), "max_rel_diff": max(rel) if rel else None,
            "weeks_over_1pct": sum(r > 0.01 for r in rel)}


def fractions(values: dict[datetime, float]) -> tuple[dict[datetime, float], float, datetime]:
    """Stored energy as a fraction of the maximum observed in the fetched history (2015-2025).
    Why a fraction: ENTSO-E covers the reservoirs each TSO aggregates while the model capacity comes
    from upstream's JRC-based totals; a fraction carries the seasonal state, not a foreign MWh level."""
    peak_week = max(values, key=values.get)
    peak = values[peak_week]
    if peak <= 0:
        raise ValueError("maximum observed stored energy is not positive")
    return {w: v / peak for w, v in values.items()}, peak, peak_week


# --- observed reservoir generation (16.1.B&C, A75/A16, psrType B12) -------------------------
# Why: the model's reservoir inflow has the wrong seasonal shape for the Nordics (ADR-E08, known
# limitation). Observed level change plus observed reservoir generation gives the inflow implied by
# observations. Invariant: hours are counted only when all 60 minutes are published; a week's energy
# exists only when every hour of the local week does; nothing is filled.

from atlas_pipelines.sources.entsoe import load as entsoe_load  # noqa: E402


@dataclass(frozen=True)
class Hourly:
    """Observed energy (MWh) per complete UTC hour (naive) for one zone and production type.
    pumping: the zone's consumption series for the same type (pumping into reservoirs), if published.
    incomplete: hours the document touches without covering all 60 minutes (not in the dicts)."""
    generation: dict[datetime, float]
    pumping: dict[datetime, float]
    incomplete: tuple[datetime, ...] = ()
    problem: str | None = None
    no_data: bool = False


def parse_generation(raw: bytes, eic: str, psr_type: str) -> Hourly:
    """A75/A16 document for one psrType -> hourly MWh. Series direction per the ENTSO-E guide:
    inBiddingZone_Domain = generation, outBiddingZone_Domain = consumption (pumping). Unit MAW is
    average MW over each interval, so energy = MW x interval length. Mixed resolutions (PT15M and
    PT60M in one year) are summed per hour; an hour covered more than once is refused."""
    try:
        doc = entsoe_load.parse_document(raw)
    except da.ParseError as e:
        return Hourly({}, {}, problem=str(e))
    if isinstance(doc, da.Acknowledgement):
        return Hourly({}, {}, problem=None if doc.no_data else f"acknowledgement {doc.code}: {doc.text}",
                      no_data=doc.no_data)
    if (doc.doc_type, doc.process_type) != ("A75", "A16"):
        return Hourly({}, {}, problem=f"unexpected document {doc.doc_type}/{doc.process_type}")
    energy: dict[str, dict[datetime, float]] = {"generation": {}, "pumping": {}}
    minutes: dict[str, dict[datetime, int]] = {"generation": {}, "pumping": {}}
    for s in doc.series:
        if s.psr_type != psr_type:
            return Hourly({}, {}, problem=f"series for psrType {s.psr_type!r}, expected {psr_type}")
        if s.in_eic == eic and s.zone_eic is None:
            kind = "generation"
        elif s.zone_eic == eic and s.in_eic is None:
            kind = "pumping"
        else:
            return Hourly({}, {}, problem=f"series for other domain in={s.in_eic} out={s.zone_eic}")
        if s.unit != "MAW":
            return Hourly({}, {}, problem=f"unit {s.unit!r}, expected MAW")
        for p in s.periods:
            if p.minutes > 60 or 60 % p.minutes:
                return Hourly({}, {}, problem=f"resolution PT{p.minutes}M does not divide an hour")
            try:
                intervals = da.expand(p, s.curve_type)
            except da.ParseError as e:
                return Hourly({}, {}, problem=f"bad period: {e}")
            for _, start, _, mw in intervals:
                if mw != mw:  # NaN
                    return Hourly({}, {}, problem=f"non-numeric quantity at {start}")
                hour = start.astimezone(timezone.utc).replace(tzinfo=None, minute=0)
                energy[kind][hour] = energy[kind].get(hour, 0.0) + mw * p.minutes / 60
                minutes[kind][hour] = minutes[kind].get(hour, 0) + p.minutes
    for kind, m in minutes.items():
        over = [t for t, v in m.items() if v > 60]
        if over:
            return Hourly({}, {}, problem=f"{kind}: hour {min(over)} covered more than once ({len(over)} hours)")
    complete = {k: {t: e for t, e in energy[k].items() if minutes[k][t] == 60} for k in energy}
    incomplete = tuple(sorted(t for t, v in minutes["generation"].items() if v != 60))
    if not complete["generation"] and not incomplete:
        return Hourly({}, {}, problem="document has no generation series")
    return Hourly(complete["generation"], complete["pumping"], incomplete)


def merge_hours(docs: list[dict[datetime, float]]) -> tuple[dict[datetime, float], list[datetime]]:
    """One value per hour across yearly documents; an hour in two documents with different values is
    dropped and reported (yearly UTC documents should not overlap at all)."""
    out: dict[datetime, float] = {}
    bad: set[datetime] = set()
    for d in docs:
        for t, v in d.items():
            if t in out and out[t] != v:
                bad.add(t)
            out.setdefault(t, v)
    for t in bad:
        out.pop(t)
    return out, sorted(bad)


def weekly_energy(hourly: dict[datetime, float], weeks: list[datetime], tz: str) -> dict[datetime, dict]:
    """Per local week (start naive UTC): MWh only if every hour of the week is published (167, 168
    or 169 hours across DST), else None, with the hour count so a gap is visible."""
    out = {}
    for w in weeks:
        end = _next_week(w, tz).replace(tzinfo=None)
        n = int((end - w).total_seconds() // 3600)
        vals = [hourly.get(w + timedelta(hours=k)) for k in range(n)]
        present = [v for v in vals if v is not None]
        out[w] = {"mwh": sum(present) if len(present) == n else None, "hours": len(present), "expected": n}
    return out


def implied_inflow(storage: dict[datetime, float], gen: dict[datetime, dict], pump: dict[datetime, dict] | None,
                   tz: str, reading: str) -> dict[datetime, float]:
    """Weekly inflow implied by observations: change in stored energy + reservoir generation
    - pumping (where the zone publishes pumping). Spill is not published and pumping is electrical
    energy (more than the energy stored), so this is a lower bound on natural inflow.
    `reading` says which instant a weekly 16.1.D value describes, which ENTSO-E's item definition
    leaves open: "end" = level at the end of its week (inflow of week w+1 = S[w+1] - S[w] + G[w+1]),
    "start" = level at its start (inflow of week w = S[w+1] - S[w] + G[w]). Both are computed and
    the number of negative weeks is reported; a week without complete inputs is omitted."""
    if reading not in ("end", "start"):
        raise ValueError(f"reading {reading!r}")
    out = {}
    for w in sorted(storage):
        nxt = _next_week(w, tz).replace(tzinfo=None)
        if nxt not in storage:
            continue
        week = nxt if reading == "end" else w
        g = gen.get(week, {}).get("mwh")
        p = (pump or {}).get(week, {}).get("mwh", 0.0) if pump else 0.0
        if g is None or p is None:
            continue
        out[week] = storage[nxt] - storage[w] + g - p
    return out


def shape_factors(model: dict[int, float], observed: dict[int, float], max_annual_rel_diff: float,
                  new_total: float | None = None, compare_extra: float = 0.0
                  ) -> tuple[dict[int, float] | None, str | None]:
    """Monthly factors that give the model's inflow the observed seasonal shape with annual total
    new_total (default: the model's own): factor[m] = new_total x (observed[m] / observed total) /
    model[m], so sum(model[m] * factor[m]) = new_total. Returns (None, reason) when the observation is
    not fit to use: a month missing, a month not positive (lower-bound inflow came out <= 0: storage
    and generation likely cover different plants), a model month without inflow, or the observed
    annual total further than max_annual_rel_diff from new_total + compare_extra (compare_extra: model
    energy the observation also covers, e.g. run-of-river where a country reports all hydro as B12)."""
    months = range(1, 13)
    if set(observed) != set(months):
        return None, f"observed months missing: {sorted(set(months) - set(observed))}"
    if any(observed[m] <= 0 for m in months):
        return None, f"observed inflow not positive in months {[m for m in months if observed[m] <= 0]}"
    if set(model) != set(months) or any(model[m] <= 0 for m in months):
        return None, "model inflow missing or zero in a month"
    so, sm = sum(observed.values()), sum(model.values())
    total = sm if new_total is None else new_total
    ratio = so / (total + compare_extra)
    if abs(ratio - 1) > max_annual_rel_diff:
        return None, f"observed/model annual inflow {ratio:.2f} outside 1 +- {max_annual_rel_diff}"
    return {m: total * (observed[m] / so) / model[m] for m in months}, None


# --- within-country zonal rebalance (2026-12-03, owner approved; ADR-E08 follow-up) ----------------
# Why: per-country hydro totals in the model match observed B11+B12 generation within 1% (SE, NO), but
# upstream's split between a country's zones does not (SE03 -38%, SE04 -70%, NO5 +23%). Invariant: the
# country total of model hydro (reservoir inflow + run-of-river potential) is unchanged; only its split
# between zones moves, to the observed split. Run-of-river is left as the model has it.

def rebalance(available: dict[str, float], ror: dict[str, float], observed: dict[str, float]) -> dict[str, float]:
    """New annual reservoir inflow per zone of one country: zone target = observed share of the country's
    observed hydro x model country available hydro (reservoir inflow + ror potential); reservoir inflow
    = target - the zone's ror. Raises if a zone is missing or would need a non-positive inflow."""
    if set(available) != set(observed) or set(ror) != set(available):
        raise ValueError(f"zones differ: model {sorted(available)} observed {sorted(observed)}")
    total_obs, total_model = sum(observed.values()), sum(available.values())
    if total_obs <= 0 or total_model <= 0:
        raise ValueError("country hydro total not positive")
    out = {}
    for z in available:
        new = observed[z] / total_obs * total_model - ror[z]
        if new <= 0:
            raise ValueError(f"{z}: rebalanced reservoir inflow {new:.0f} MWh is not positive")
        out[z] = new
    return out
