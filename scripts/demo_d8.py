"""make demo-d8: a DRY RUN of tomorrow's shadow forecast on the real lake (writes nothing).

Read-only (Atlas pointers when reachable, hash-checked). Uses the shadow models (naive, LEAR,
LightGBM seed 0) exactly as the Atlas task does, prints the run time against gate closure, the inputs
read in live mode, and a few intervals. Refuses, like the task, if it is already past gate closure.
Usage: python scripts/demo_d8.py LAKE ZONE [DAY]   (default DAY: tomorrow, Brussels)
"""

import sys
import time
from datetime import date, datetime, timedelta, timezone

from atlas_pipelines.core.config import markets_dir
from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.defs.shadow_entsoe import shadow_models
from atlas_pipelines.forecast import shadow
from atlas_pipelines.forecast.lakeio import LakeReader, atlas_index

lake, zone = sys.argv[1], sys.argv[2]
market = load_registry(markets_dir())["entsoe"]
now = datetime.now(timezone.utc)
local = now.astimezone(market.tz)
# The next delivery day whose gate closure (12:00 local on the day before) is still ahead.
next_open = local.date() + timedelta(days=1 if local.hour < 12 else 2)
day = date.fromisoformat(sys.argv[3]) if len(sys.argv) > 3 else next_open
reader = LakeReader(lake, market, zone, atlas_index())
t0 = time.perf_counter()
try:
    df, info = shadow.forecast_day(market, zone, day, reader, shadow_models(), now)
except shadow.TooLate as e:
    print(f"refused: {e}")
    sys.exit(1)
secs = time.perf_counter() - t0
print(f"DRY RUN (nothing written): {zone} delivery day {day}; gate closure {info['as_of']}; train cutoff {info['train_cutoff']} "
      f"({info['train_rows']} training rows); took {secs:.0f} s")
print(f"models: {info['models']}")
print(f"missing inputs at as_of (live mode): {info['missing_inputs'] or 'none'}")
for r in info["reads"]:
    if r["input"] != "da_prices_own_zone":
        print(f"  read {r['input']} for {r['source_day']}: known {r['known_at'][:19]} ({r['status']}), first seen {r['fetched_at']}")
show = df.filter(df["interval_start_utc"].dt.hour().is_in([6, 12, 18])).select("model_id", "interval_start_utc", "q05", "q50", "q95")
for row in show.iter_rows():
    print("  ", row[0], row[1].isoformat()[:16], [round(x, 1) for x in row[2:]])
