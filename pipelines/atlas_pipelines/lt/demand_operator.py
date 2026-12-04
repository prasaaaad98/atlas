"""Grid-operator demand for hours ENTSO-E does not publish (RTE eco2mix, Energinet), checked, never filled.

Why it exists: 6 of the 15 hours missing from PyPSA-Eur's 2023 demand are also missing at ENTSO-E
(series breaks). Owner decision 2026-12-03 (option a): try the operators' own open data under the
same overlap (definition) check as the ENTSO-E supplement (lt.demand_gaps.overlap_check).
Who calls it: scripts/lt_demand_gap_fetch.py operator-fetch (owner-run) / operator-build (offline).

Invariants:
- Candidate order and hourly method come from config/lt/demand_gaps.yaml, fixed before data is seen;
  the first candidate that passes the check for a country-day supplies its gap hours.
- An hour has a value only if every input it needs is present (RTE: both half-hours; Energinet:
  both DK1 and DK2); otherwise it is absent, not estimated.
- Request windows are wider than the UTC day (sources differ on local vs UTC filtering); hours are
  selected by their UTC timestamps after parsing.
"""
from __future__ import annotations

import json
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

from atlas_pipelines.lt.demand_gaps import Hourly, overlap_check

CODE_VERSION = "lt_demand_operator-1"
RTE_URL = "https://odre.opendatasoft.com/api/explore/v2.1/catalog/datasets/eco2mix-national-cons-def/exports/json"
ENERGINET_URL = "https://api.energidataservice.dk/dataset/{dataset}"
ENERGINET = {"energinet_electricitybalancenonv": ("ElectricityBalanceNonv", "TotalLoad"),
             "energinet_productionconsumptionsettlement": ("ProductionConsumptionSettlement", "GrossConsumptionMWh")}
SOURCES = {"rte_eco2mix_cons_def", *ENERGINET}


def request(source: str, day: date) -> tuple[str, dict]:
    """(url, params) for one UTC day, padded by a day on each side."""
    lo, hi = day - timedelta(days=1), day + timedelta(days=2)
    if source == "rte_eco2mix_cons_def":
        return RTE_URL, {"select": "date_heure,consommation,nature,perimetre",
                         "where": f"date_heure >= date'{lo.isoformat()}' AND date_heure < date'{hi.isoformat()}'",
                         "order_by": "date_heure"}
    if source in ENERGINET:
        dataset, column = ENERGINET[source]
        return ENERGINET_URL.format(dataset=dataset), {"start": lo.isoformat(), "end": hi.isoformat(),
                                                       "columns": f"HourUTC,PriceArea,{column}",
                                                       "sort": "HourUTC", "limit": "0"}
    raise ValueError(f"unknown operator source {source!r}")


def get_with_backoff(get, wait, max_tries: int, default_wait_s: float):
    """Call get() until it is not rate limited, at most max_tries times, waiting the server's
    Retry-After (else default_wait_s) between tries. Only 429 is retried: other failures are
    recorded as they are. get/wait are injected so this stays network-free in tests."""
    for attempt in range(max_tries):
        res = get()
        if res.error_class != "rate_limited" or attempt == max_tries - 1:
            return res
        wait(res.retry_after_s if res.retry_after_s is not None else default_wait_s)
    return res


def _utc_naive(text: str) -> datetime:
    t = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if t.tzinfo is None:
        raise ValueError(f"timestamp without offset: {text!r}")
    return t.astimezone(timezone.utc).replace(tzinfo=None)


def parse_rte(raw: bytes) -> Hourly:
    rows = json.loads(raw)
    if not isinstance(rows, list):
        return Hourly({}, [], f"RTE answer is not a JSON array: {str(rows)[:200]}")
    halves = defaultdict(dict)
    for r in rows:
        if r.get("perimetre") not in (None, "France"):
            return Hourly({}, [], f"unexpected perimetre {r.get('perimetre')!r}")
        t = _utc_naive(r["date_heure"])
        v = r.get("consommation")
        if t.minute in (0, 30) and isinstance(v, (int, float)) and not isinstance(v, bool):
            hour = t.replace(minute=0)
            if t.minute in halves[hour]:
                return Hourly({}, [], f"duplicate half-hour {t.isoformat()}")
            halves[hour][t.minute] = float(v)
    values = {h: (m[0] + m[30]) / 2 for h, m in halves.items() if set(m) == {0, 30}}
    incomplete = sorted(h for h, m in halves.items() if set(m) != {0, 30})
    return Hourly(values, incomplete, None)


def parse_energinet(raw: bytes, column: str) -> Hourly:
    body = json.loads(raw)
    records = body.get("records") if isinstance(body, dict) else None
    if not isinstance(records, list):
        return Hourly({}, [], f"Energinet answer has no records list: {str(body)[:200]}")
    areas = defaultdict(dict)
    for r in records:
        area = r.get("PriceArea")
        if area not in ("DK1", "DK2"):
            return Hourly({}, [], f"unexpected PriceArea {area!r}")
        # HourUTC is written without an offset; the column is defined as UTC by the dataset metadata.
        stamp = r["HourUTC"]
        t = _utc_naive(stamp if stamp.endswith("Z") or "+" in stamp[10:] else stamp + "+00:00")
        v = r.get(column)
        if area in areas[t]:
            return Hourly({}, [], f"duplicate {area} {t.isoformat()}")
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            areas[t][area] = float(v)
    values = {t: a["DK1"] + a["DK2"] for t, a in areas.items() if set(a) == {"DK1", "DK2"}}
    incomplete = sorted(t for t, a in areas.items() if set(a) != {"DK1", "DK2"})
    return Hourly(values, incomplete, None)


def parse(source: str, raw: bytes) -> Hourly:
    if source == "rte_eco2mix_cons_def":
        return parse_rte(raw)
    return parse_energinet(raw, ENERGINET[source][1])


def resolve(unresolved: list[dict], docs: dict, archive_days: dict, cfg: dict) -> tuple[list[dict], list[dict], list[dict]]:
    """unresolved: [{"country", "utc"}]; docs: (source, country, day) -> {"raw", "sha256", "file"};
    archive_days: (country, day) -> {naive utc hour: MW or None}.
    Returns (supplement rows, still unresolved, per-candidate check records)."""
    by_req = defaultdict(set)
    for u in unresolved:
        t = datetime.fromisoformat(u["utc"])
        by_req[(u["country"], t.date())].add(t)
    rows, still, checks = [], [], []
    for (country, day), hours in sorted(by_req.items()):
        chosen, reasons = None, []
        for cand in cfg.get("operator_sources", {}).get(country, []):
            src = cand["id"]
            rec = {"country": country, "utc_day": day.isoformat(), "source": src,
                   "gap_hours": [h.isoformat() for h in sorted(hours)]}
            doc = docs.get((src, country, day))
            if doc is None:
                rec["result"] = "no fetched document"
            else:
                rec["document"] = {"file": doc["file"], "sha256": doc["sha256"]}
                try:
                    hourly = parse(src, doc["raw"])
                except (ValueError, KeyError, TypeError) as e:
                    hourly = Hourly({}, [], f"parse error: {e}")
                if hourly.problem:
                    rec["result"] = hourly.problem
                else:
                    check = overlap_check(hourly.values, archive_days[(country, day)], hours,
                                          cfg["tolerance_rel"], cfg["min_overlap_hours"])
                    rec["overlap"] = check
                    missing = [h.isoformat() for h in sorted(hours) if h not in hourly.values]
                    rec["gap_hours_absent_in_source"] = missing
                    if not check["passed"]:
                        rec["result"] = "overlap check failed"
                    elif missing:
                        rec["result"] = "gap hours absent in source"
                    else:
                        rec["result"] = "ok"
                        chosen = (src, doc, hourly, cand)
            checks.append(rec)
            reasons.append(f"{src}: {rec['result']}")
            if chosen:
                break
        for h in sorted(hours):
            if chosen:
                src, doc, hourly, cand = chosen
                rows.append({"utc": h, "country": country, "load_mw": hourly.values[h], "source_file": doc["file"],
                             "source_sha256": doc["sha256"], "method": f"{src}: {cand['hourly']}"})
            else:
                still.append({"utc": h.isoformat(), "country": country, "reason": "; ".join(reasons) or "no candidate"})
    return rows, still, checks
