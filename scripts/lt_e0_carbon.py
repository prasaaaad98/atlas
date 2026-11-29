"""Offline internal E0 carbon proxy demo, using the owner-fetched EEX archive.

Run with isolated LT_PY: verifies provenance, reads originals, prints monthly JSON.
No network or writes. The ex-post auction statistic is not a point-in-time forecast.
"""
import argparse
import json
from pathlib import Path
import sys
from zipfile import BadZipFile

import yaml

from lt_e0_draft import verified

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "pipelines"))
from atlas_pipelines.sources.eex.auctions import monthly_proxy, read_archive


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-dir", type=Path)
    args = parser.parse_args()
    try:
        raw = args.raw_dir or Path((REPO / "local_only/lt/source-audit/latest-eex-batch.txt")
                                  .read_text().strip())
        path, source = verified(raw, "eua-auction-history-2012-2025.zip")
        config = yaml.safe_load((REPO / "config/lt/preparation.yaml").read_text())
        policy = yaml.safe_load((REPO / "config/lt/carbon.yaml").read_text())
        years = sorted({y for years in config["hindcast_split"].values() for y in years})
        result = monthly_proxy(read_archive(path, years), years, policy)
        result["source"] = source
        result["coverage_check"] = "all requested months have observations; auction calendar not reconciled"
        print(json.dumps(result, sort_keys=True, indent=2, allow_nan=False))
    except (ValueError, KeyError, OSError, BadZipFile) as exc:
        print(f"carbon input failed: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
