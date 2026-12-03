"""Write PyPSA-Eur's dynamic CO2 price input from Atlas's verified monthly EUA proxy.

Why: ADR-E07 decision 3: full-year runs need a monthly CO2 series; Atlas supplies its EEX
primary-auction proxy (T3PA, volume-weighted, ex post, internal research only) instead of
upstream's live Instrat API. Run by the owner or Claude with the isolated PyPSA env (LT_PY);
offline: reads the owner-fetched EEX archive after checking its SHA256 receipt.

Writes (all under local_only/lt, gitignored):
- pypsa-eur/data/instrat_co2_prices/build/<version>/prices_eu_ets_all.csv (+ .provenance.json)
- atlas-data-versions.csv: the row that registers source `build` (Atlas-produced) with upstream's data registry.
Invariant: hourly step series, every hour of the requested years covered by its own month.
"""
import argparse
import json
import sys
from datetime import date, datetime
from pathlib import Path
from zipfile import BadZipFile

import yaml

from lt_e0_draft import verified

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "pipelines"))
from atlas_pipelines.lt.co2_file import check_rolling_window, hourly_rows, merge_versions, versions_row, write  # noqa: E402
from atlas_pipelines.sources.eex.auctions import monthly_proxy, read_archive  # noqa: E402

WORK = REPO / "local_only/lt"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--years", type=int, nargs="+", default=[2023])
    parser.add_argument("--raw-dir", type=Path)
    parser.add_argument("--pypsa-config", type=Path, nargs="*",
                        default=[REPO / "config/lt/pypsa/atlas-hist-week-2023.yaml"],
                        help="configs that will read this file; each must set rolling_window: 1")
    args = parser.parse_args()
    years = sorted(set(args.years))
    span = str(years[0]) if len(years) == 1 else f"{years[0]}-{years[-1]}"
    version = f"eex-t3pa-monthly-{span}-v1"
    try:
        for cfg in args.pypsa_config:
            check_rolling_window(yaml.safe_load(cfg.read_text()))
        raw = args.raw_dir or Path((WORK / "source-audit/latest-eex-batch.txt").read_text().strip())
        path, source = verified(raw, "eua-auction-history-2012-2025.zip")
        policy = yaml.safe_load((REPO / "config/lt/carbon.yaml").read_text())
        proxy = monthly_proxy(read_archive(path, years), years, policy)
        rows = hourly_rows(proxy, datetime(years[0], 1, 1), datetime(years[-1], 12, 31, 23))
        record = write(WORK / "pypsa-eur", version, rows, {
            "kind": proxy["kind"], "point_in_time": False, "usage": proxy["usage"],
            "unit": proxy["unit"], "contract": proxy["contract"], "source": source,
            "method": "hourly step: each UTC hour = its month's volume-weighted T3PA auction price",
            "months": proxy["months"]})
        note = f"Atlas EEX T3PA monthly proxy (ex post; internal research only) sha256 {record['sha256'][:12]}"
        # Merge, never overwrite: earlier hindcast years pin their own versions (re-runs must resolve).
        registry = WORK / "atlas-data-versions.csv"
        registry.write_text(merge_versions(registry.read_text() if registry.exists() else "",
                                           versions_row(version, date.today().isoformat(), note, source["url"])))
        print(json.dumps({k: record[k] for k in ("version", "file", "sha256", "rows", "first", "last")}, indent=2))
        for m in proxy["months"]:
            print(f"  {m['month']}  {m['price_eur_per_tonne']:.3f} EUR/t  ({m['auction_count']} auctions)")
    except (ValueError, KeyError, OSError, BadZipFile) as exc:
        print(f"co2 price file failed: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
