"""Headless smoke test of the dashboard (D10): every page renders without an exception.

Needs the serving API running (ATLAS_SERVING_URL, default 127.0.0.1:8090). Uses Streamlit's AppTest.
Run: dashboard/.venv/Scripts/python.exe dashboard/smoke_test.py   (or `make dashboard-smoke`)
"""

import sys
from pathlib import Path

from streamlit.testing.v1 import AppTest

PAGES = ["Prices & spreads", "Virtual-battery index", "Day drill-down", "Monthly report", "Model scorecard", "Live shadow", "Pipeline health"]
app = str(Path(__file__).resolve().parent / "app.py")
failed = 0
for zone, page in [(z, p) for z in ('DE_LU', 'HB_NORTH', 'WESTERN_HUB') for p in PAGES]:
    at = AppTest.from_file(app, default_timeout=60)
    at.run()
    at.sidebar.selectbox[0].set_value(zone)
    at.sidebar.radio[0].set_value(page).run()
    errs = [e.value for e in at.exception] + [e.value for e in at.error]
    if zone != 'DE_LU':
        if not any('USD' in c.value for c in at.caption):
            errs.append('US currency label missing')
        if page in ('Prices & spreads', 'Virtual-battery index') and not (at.dataframe or at.get('arrow_vega_lite_chart') or at.get('vega_lite_chart')):
            errs.append('Expected US analytics chart or table missing')
        if page == 'Monthly report' and not at.download_button:
            errs.append('Expected monthly report missing')
        if page == 'Model scorecard' and not at.dataframe:
            errs.append('Expected completed US research scorecard missing')
    shown = [w.value[:70] for w in at.warning] + [i.value[:70] for i in at.info] + [e.value[:90] for e in at.error]
    status = "OK" if not errs else "EXCEPTION"
    failed += bool(errs)
    print(f"{status:9s} {zone} {page}: {len(at.dataframe)} table(s), {len(at.get("vega_lite_chart")) + len(at.get("arrow_vega_lite_chart"))} chart(s); {shown[1:3]}")
    for e in errs:
        print("   ", e[:300])
sys.exit(1 if failed else 0)
