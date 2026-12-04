"""Find and supplement missing hours in PyPSA-Eur's demand archive from ENTSO-E (no filling).

Why it exists: PyPSA-Eur v2026.11.1 asserts demand completeness over the modelled snapshots; the
2023 archive lacks 15 hours (docs/architecture/lt-e2-full-year-inputs.md). ADR-E07 forbids
interpolation, so missing hours come from the same operator source or stay missing.
Who calls it: scripts/lt_demand_gap_fetch.py (fetch: owner-run; build: offline); unit tests.

Invariants:
- Gaps are found with upstream's own combination: entsoe, then opsd, then neso; zero = missing.
- A fetched hour exists only if every sub-interval of that UTC hour is in the document (no
  partial-hour means, unlike upstream's resample().mean()).
- A country-day's fetched values are used only if its overlap check passes: at least
  `min_overlap_hours` hours present in both the archive and the fetch (gap hours excluded), each
  within `tolerance_rel`. Otherwise every gap hour of that day stays missing, with the reason.
- The supplement never overwrites an archive value; it holds only hours the archive lacks.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

import polars as pl

from atlas_pipelines.sources.entsoe import day_ahead as da
from atlas_pipelines.sources.entsoe import load as entsoe_load

UTC = timezone.utc
CODE_VERSION = "lt_demand_gaps-1"


def read_archive(path: str, countries: list[str], year: int) -> pl.DataFrame:
    """One archive CSV as (utc naive datetime, country columns), rows of `year` only."""
    df = pl.read_csv(path, infer_schema_length=0)
    ts = df.columns[0]
    keep = [c for c in countries if c in df.columns]
    out = df.select(
        pl.col(ts).str.replace("Z$", "").str.replace(r"\+00:00$", "").str.replace("T", " ")
        .str.strptime(pl.Datetime("us"), "%Y-%m-%d %H:%M:%S").alias("utc"),
        *[pl.col(c).cast(pl.Float64, strict=False) for c in keep])
    return out.filter(pl.col("utc").dt.year() == year)


def combined_load(archives: list[pl.DataFrame], countries: list[str], year: int) -> pl.DataFrame:
    """Upstream's entsoe.combine_first(opsd).combine_first(neso), zero treated as missing,
    reindexed to every hour of `year`. Missing stays null."""
    hours = pl.datetime_range(datetime(year, 1, 1), datetime(year, 12, 31, 23), "1h", eager=True,
                              time_unit="us").alias("utc")
    wide = pl.DataFrame({"utc": hours})
    for i, a in enumerate(archives):
        cols = [c for c in countries if c in a.columns]
        if a["utc"].is_duplicated().any():
            raise ValueError(f"archive {i} has duplicate timestamps")
        wide = wide.join(a.select("utc", *[pl.col(c).alias(f"{c}__{i}") for c in cols]), on="utc", how="left")
    exprs = []
    for c in countries:
        # Priority order = archive order; zero counts as missing (upstream replace(0, nan)).
        parts = [pl.when(pl.col(f"{c}__{i}") != 0).then(pl.col(f"{c}__{i}"))
                 for i in range(len(archives)) if f"{c}__{i}" in wide.columns]
        exprs.append((pl.coalesce(parts) if parts else pl.lit(None, dtype=pl.Float64)).alias(c))
    return wide.select("utc", *exprs)


def find_gaps(load: pl.DataFrame, countries: list[str]) -> list[tuple[str, datetime]]:
    """(country, utc hour) for every null; a country absent from all archives is all gaps."""
    gaps = []
    for c in countries:
        for t in load.filter(pl.col(c).is_null())["utc"].to_list():
            gaps.append((c, t))
    return sorted(gaps, key=lambda g: (g[1], g[0]))


def requests_for(gaps: list[tuple[str, datetime]]) -> list[tuple[str, date]]:
    """One request per (country, UTC day) containing gaps."""
    return sorted({(c, t.date()) for c, t in gaps})


def request_params(eic: str, day: date) -> dict:
    """ENTSO-E 6.1.A Actual Total Load for one UTC day (A65/A16, outBiddingZone_Domain), as
    upstream's entsoe-py query_load does; the token is added by the fetcher."""
    start = datetime(day.year, day.month, day.day)
    end = start + timedelta(days=1)
    fmt = "%Y%m%d%H%M"
    return {"documentType": "A65", "processType": "A16", "outBiddingZone_Domain": eic,
            "periodStart": start.strftime(fmt), "periodEnd": end.strftime(fmt)}


@dataclass(frozen=True)
class Hourly:
    values: dict              # naive utc hour -> MW (complete hours only)
    incomplete: list          # hours with some but not all sub-intervals
    problem: str | None       # document-level reason nothing is usable


def hourly_from_document(raw: bytes, eic: str) -> Hourly:
    """Complete-hour means of the document's series for `eic`; anything inconsistent is a problem."""
    doc = entsoe_load.parse_document(raw)
    if isinstance(doc, da.Acknowledgement):
        return Hourly({}, [], f"acknowledgement {doc.code}: {doc.text}")
    if doc.doc_type != "A65" or doc.process_type != "A16":
        return Hourly({}, [], f"unexpected document {doc.doc_type}/{doc.process_type}")
    others = sorted({s.zone_eic for s in doc.series} - {eic})
    ours = [s for s in doc.series if s.zone_eic == eic]
    if others or not ours:
        return Hourly({}, [], f"series for other domains {others} or none for {eic}")
    if any(s.unit != entsoe_load.UNIT for s in ours):
        return Hourly({}, [], f"unit not MW: {sorted({str(s.unit) for s in ours})}")
    slots: dict = {}
    minutes_seen = set()
    for s in ours:
        for period in s.periods:
            if 60 % period.minutes:
                return Hourly({}, [], f"resolution {period.minutes} min does not divide an hour")
            minutes_seen.add(period.minutes)
            for _, a, _, value in da.expand(period, s.curve_type):
                if a in slots:
                    return Hourly({}, [], f"duplicate interval {a.isoformat()}")
                slots[a] = (period.minutes, value)
    by_hour = defaultdict(list)
    for a, (minutes, value) in slots.items():
        hour = a.astimezone(UTC).replace(minute=0, second=0, microsecond=0, tzinfo=None)
        by_hour[hour].append((minutes, value))
    values, incomplete = {}, []
    for hour, items in sorted(by_hour.items()):
        mins = {m for m, _ in items}
        if len(mins) == 1 and len(items) == 60 // mins.pop():
            values[hour] = sum(v for _, v in items) / len(items)
        else:
            incomplete.append(hour)
    return Hourly(values, incomplete, None)


def overlap_check(fetched: dict, archive_day: dict, gap_hours: set, tol: float, min_hours: int) -> dict:
    """Compare fetched complete hours with archive hours of the same country-day (gaps excluded)."""
    both = sorted(h for h in fetched if h in archive_day and archive_day[h] is not None and h not in gap_hours)
    rel = [abs(fetched[h] - archive_day[h]) / abs(archive_day[h]) for h in both]
    worst = max(rel) if rel else None
    passed = len(both) >= min_hours and all(r <= tol for r in rel)
    return {"passed": passed, "hours_compared": len(both), "max_rel_diff": worst,
            "over_tolerance": [h.isoformat() for h, r in zip(both, rel) if r > tol][:10]}


def max_run_hours(est_cfg: dict, year: int) -> int:
    """Longest run (hours) the owner's flagged-estimate exception covers in `year`: the default
    max_run_hours unless max_run_hours_by_year names the year (owner 2026-12-04: 2025 -> 5 h)."""
    if est_cfg.get("method") != "linear" or not isinstance(est_cfg.get("max_run_hours"), int):
        raise ValueError("estimate: needs method linear and an integer max_run_hours")
    value = (est_cfg.get("max_run_hours_by_year") or {}).get(year, est_cfg["max_run_hours"])
    if not isinstance(value, int) or value < 1:
        raise ValueError(f"estimate: max run for {year} must be a positive integer, got {value!r}")
    return value


def interpolate_short_runs(series: dict, missing: list, max_run: int) -> tuple[dict, list[dict]]:
    """OWNER EXCEPTION (config `estimate`): linear interpolation for runs of <= max_run missing hours.

    series: naive utc hour -> MW or None for one country (observed archive + observed supplement).
    Returns ({hour: estimate}, [unresolved {utc, reason}]). Each estimate lies on the straight line
    between the nearest observed hour before and after the run; an observed value is never changed.
    """
    estimates, unresolved = {}, []
    todo = sorted(set(missing))
    i = 0
    while i < len(todo):
        run = [todo[i]]
        while i + len(run) < len(todo) and todo[i + len(run)] == run[-1] + timedelta(hours=1):
            run.append(todo[i + len(run)])
        i += len(run)
        if any(series.get(h) is not None for h in run):
            raise ValueError(f"refusing to estimate an observed hour in {run[0].isoformat()}..")
        before, after = run[0] - timedelta(hours=1), run[-1] + timedelta(hours=1)
        a, b = series.get(before), series.get(after)
        if len(run) > max_run:
            why = f"run of {len(run)} h exceeds max_run_hours {max_run}"
        elif a is None or b is None:
            why = "no observed neighbour on both sides"
        else:
            why = None
            n = len(run) + 1
            for k, h in enumerate(run, start=1):
                estimates[h] = a + (b - a) * k / n
        if why:
            unresolved += [{"utc": h.isoformat(), "reason": why} for h in run]
    return estimates, unresolved


def build_supplement(gaps, docs: dict, archive: pl.DataFrame, cfg: dict) -> tuple[list[dict], list[dict], list[dict]]:
    """docs: (country, day) -> {"raw": bytes, "sha256": str, "file": str} or missing.
    Returns (supplement rows, unresolved gap hours with reasons, per-request check records)."""
    rows, unresolved, checks = [], [], []
    by_req = defaultdict(set)
    for c, t in gaps:
        by_req[(c, t.date())].add(t)
    for (c, day), hours in sorted(by_req.items()):
        record = {"country": c, "utc_day": day.isoformat(), "gap_hours": [h.isoformat() for h in sorted(hours)]}
        doc = docs.get((c, day))
        if doc is None:
            reason = "no fetched document"
            record["result"] = reason
        else:
            record["document"] = {"file": doc["file"], "sha256": doc["sha256"]}
            try:
                hourly = hourly_from_document(doc["raw"], cfg["eic"][c])
            except da.ParseError as e:
                hourly = Hourly({}, [], f"parse error: {e}")
            if hourly.problem:
                reason = hourly.problem
                record["result"] = reason
            else:
                start = datetime(day.year, day.month, day.day)
                day_rows = archive.filter((pl.col("utc") >= start) & (pl.col("utc") < start + timedelta(days=1)))
                archive_day = dict(zip(day_rows["utc"].to_list(), day_rows[c].to_list()))
                check = overlap_check(hourly.values, archive_day, hours, cfg["tolerance_rel"], cfg["min_overlap_hours"])
                record["overlap"] = check
                record["incomplete_hours"] = [h.isoformat() for h in hourly.incomplete]
                reason = None if check["passed"] else "overlap check failed"
                record["result"] = "ok" if check["passed"] else reason
        checks.append(record)
        for h in sorted(hours):
            if reason is None and h in hourly.values:
                rows.append({"utc": h, "country": c, "load_mw": hourly.values[h], "source_file": doc["file"],
                             "source_sha256": doc["sha256"], "method": "ENTSO-E 6.1.A A65/A16, complete-hour mean"})
            else:
                why = reason or ("hour incomplete in document" if h in hourly.incomplete else "hour absent from document")
                unresolved.append({"utc": h.isoformat(), "country": c, "reason": why})
    return rows, unresolved, checks


# --- per-year working directories ----------------------------------------------------------------
# Why: each hindcast year (ADR-E09: 2023 training, 2024 selection, 2025 test) has its own gaps,
# fetches and supplement. Steps find their input as "the latest directory", so without the year in
# the name a 2024 fetch would be picked up by a 2023 build. Directories created before this existed
# (`<kind>-<stamp>`) belong to the legacy year only.

def dir_name(kind: str, year: int, stamp: str) -> str:
    """New working directory name, e.g. entsoe-demand-gaps-y2024-20261204T120000Z."""
    return f"{kind}-y{year}-{stamp}"


def latest_dir(root, kind: str, year: int, legacy_year: int):
    """Newest `kind` directory of `year` under `root` (a pathlib.Path), or None.
    Invariant: never returns another year's directory; legacy unprefixed names count as legacy_year."""
    found = [p for p in root.glob(f"{kind}-y{year}-*") if p.is_dir()]
    if year == legacy_year:
        # legacy names start with the UTC stamp's century digit; year-tagged ones start with "y"
        found += [p for p in root.glob(f"{kind}-2*") if p.is_dir()]
    return max(found, key=lambda p: p.name.rsplit("-", 1)[-1], default=None)
