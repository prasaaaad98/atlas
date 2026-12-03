"""Hourly CO2 price file for PyPSA-Eur from Atlas's monthly EUA auction proxy.

Why: PyPSA-Eur's dynamic emission prices read one CSV (`date,price`) from a dataset folder
that upstream fills from Instrat's live, unversioned API (rejected in ADR-E07). Atlas instead
supplies its own verified EEX primary-auction monthly proxy (sources.eex.auctions.monthly_proxy).
Called by scripts/lt_co2_price_file.py (run with the PyPSA env, stdlib only).

Invariants:
- Every hour of the requested UTC range gets exactly its month's proxy value; a month without
  a proxy value fails. Nothing is interpolated, smoothed or carried across months.
- The file is hourly, so upstream must run with `costs.emission_prices.rolling_window: 1`
  (its rolling mean is row-wise); `check_rolling_window` enforces that from the config.
- Upstream reindexes the series to the model snapshots without checking for gaps (a gap would
  silently become NaN cost), so the range written must cover every modelled snapshot.
"""
from __future__ import annotations

import csv
import hashlib
import json
from datetime import datetime, timedelta
from pathlib import Path

DATASET = "instrat_co2_prices"   # upstream's dataset slot name; the content is Atlas's proxy
SOURCE = "build"                  # upstream schema allows archive|primary|build; no instrat rule exists for build
FILENAME = "prices_eu_ets_all.csv"


def hourly_rows(proxy: dict, first: datetime, last: datetime) -> list[tuple[str, float]]:
    """One (timestamp, price) per hour from first to last inclusive, naive UTC."""
    if first > last or first.minute or first.second or last.minute or last.second:
        raise ValueError("range must be whole hours with first <= last")
    prices = {m["month"]: float(m["price_eur_per_tonne"]) for m in proxy["months"]}
    rows, t = [], first
    while t <= last:
        month = t.strftime("%Y-%m")
        if month not in prices:
            raise ValueError(f"no proxy value for {month}")
        rows.append((t.strftime("%Y-%m-%d %H:%M:%S"), prices[month]))
        t += timedelta(hours=1)
    return rows


def check_rolling_window(pypsa_config: dict) -> None:
    window = pypsa_config.get("costs", {}).get("emission_prices", {}).get("rolling_window")
    if window != 1:
        raise ValueError(f"hourly CO2 file needs costs.emission_prices.rolling_window: 1, got {window!r}")


def write(out_dir: Path, version: str, rows: list[tuple[str, float]], provenance: dict) -> dict:
    """Write the CSV and its provenance sidecar; return the sidecar content."""
    folder = out_dir / "data" / DATASET / SOURCE / version
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / FILENAME
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["date", "price"])
        w.writerows((t, repr(p)) for t, p in rows)
    tmp.replace(path)
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    record = {**provenance, "file": path.as_posix(), "sha256": digest, "rows": len(rows),
              "first": rows[0][0], "last": rows[-1][0], "version": version}
    (folder / (FILENAME + ".provenance.json")).write_text(json.dumps(record, indent=2, sort_keys=True))
    return record


def versions_row(version: str, added: str, note: str, url: str) -> str:
    """One data/versions.csv-format line registering the Atlas source with upstream.

    url: where the underlying observations came from (upstream requires http(s)); no rule
    downloads it for source `build`.
    """
    if not url.startswith(("https://", "http://")) or "," in url:
        raise ValueError(f"versions url must be http(s) without commas: {url!r}")
    note = note.replace(",", ";")
    return f"{DATASET},{version},{SOURCE},latest supported,{added},{note},{url}\n"


def merge_versions(existing: str, row: str) -> str:
    """The registry text with `row` added. Why: one registry serves every hindcast year; writing a
    new year's version must not unregister the versions earlier runs pin (re-runs must still resolve).
    A row with the same dataset and version is replaced; rows are written in upstream's sort order. """
    header = "dataset,version,source,tags,added,note,url\n"
    lines = [ln + "\n" for ln in existing.splitlines() if ln.strip()]
    if lines and lines[0] != header:
        raise ValueError(f"unexpected registry header: {lines[0]!r}")
    key = tuple(row.split(",", 2)[:2])
    kept = [ln for ln in lines[1:] if tuple(ln.split(",", 2)[:2]) != key] + [row]
    # Upstream validates the registry as sorted: dataset ascending, version descending in natural
    # order (pypsa-eur scripts/lib/validation/config/data.py sort_versions); a merged file must pass.
    import re

    def natural(v: str) -> list:
        return [(0, int(t), "") if t.isdigit() else (1, 0, t) for t in re.split(r"(\d+)", v) if t]
    kept.sort(key=lambda ln: natural(ln.split(",", 2)[1]), reverse=True)
    kept.sort(key=lambda ln: ln.split(",", 1)[0])
    # Upstream also requires exactly one `latest` tag per dataset/source: the newest version keeps
    # it, older ones become `supported` (configs pin their version, so resolution is unchanged).
    out, seen = [], set()
    for ln in kept:
        f = ln.rstrip("\n").split(",")
        if len(f) != 7:
            raise ValueError(f"registry row must have 7 fields: {ln!r}")
        f[3] = "latest supported" if (f[0], f[2]) not in seen else "supported"
        seen.add((f[0], f[2]))
        out.append(",".join(f) + "\n")
    return header + "".join(out)
