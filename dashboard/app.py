"""Atlas internal dashboard (D10; PHASE_D_PLAN.md §9.2). Streamlit, localhost only, INTERNAL.

Why it exists: one place to see prices, spreads, the virtual-battery index, a day's dispatch, forecasts and
the shadow track record, plus pipeline health. It reads ONLY the serving API (ADR-D08): no lake, no Postgres.
Every row shown carries the API's `publishable` flag, and every page says "Internal: not for distribution".
Run: `make dashboard` (serving API on 127.0.0.1:8090 must be running: `make serve`).
Lives in dashboard/.venv (pins in dashboard/constraints.txt) so UI packages stay out of the pipelines.
"""

from __future__ import annotations

import json
import os
import urllib.parse
import urllib.request
from datetime import date, timedelta

import pandas as pd
import streamlit as st

API = os.environ.get("ATLAS_SERVING_URL", "http://127.0.0.1:8090")


def get(path: str, **params) -> dict:
    q = urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
    with urllib.request.urlopen(f"{API}{path}{'?' + q if q else ''}", timeout=30) as r:   # noqa: S310 (localhost)
        return json.loads(r.read())


def rows(view: str, **params) -> pd.DataFrame:
    try:
        return pd.DataFrame(get(f"/v1/views/{view}", **params)["rows"])
    except OSError as e:
        st.error(f"serving API not reachable at {API}: {e}")
        return pd.DataFrame()


def banner():
    st.warning("Internal: not for distribution. Research outputs; every row is flagged by the publishing gate.")


st.set_page_config(page_title="Atlas (internal)", layout="wide")
try:
    markets = {m['zone']: m for m in get('/v1/markets')['markets']}
except OSError as error:
    st.error(f'Serving market metadata unavailable: {error}')
    st.stop()
page = st.sidebar.radio("Page", ["Prices & spreads", "Virtual-battery index", "Day drill-down", "Monthly report", "Model scorecard",
                                 "Live shadow", "Pipeline health"])
zone = st.sidebar.selectbox("Zone", list(markets))
market = markets[zone]
currency = market['currency']
banner()
st.caption(f"{market['market']} · {zone} · {currency} · {market['timezone']}")

if page == "Prices & spreads":
    st.header(f"Day-ahead prices and spreads: {zone}")
    c1, c2 = st.columns(2)
    start = c1.date_input("From", date.today() - timedelta(days=120))
    end = c2.date_input("To", date.today())
    p = rows("prices_daily", zone=zone, **{"from": str(start), "to": str(end)})
    if not p.empty:
        p["local_date"] = pd.to_datetime(p["local_date"])
        st.line_chart(p.set_index("local_date")[["mean_price", "min_price", "max_price"]])
        intervals = '; '.join(f"{r['minutes']} minutes from {r['effective_from']}" for r in market['intervals'])
        st.caption(f"Prices: {currency}/MWh. Delivery intervals: {intervals}. Negative-price days: "
                   f"{int((p['min_price'] < 0).sum())} of {len(p)}. Publishable rows: {int(p['publishable'].sum())}.")
        st.bar_chart(p.set_index("local_date")["negative_share"])
    s = rows("spreads", zone=zone, **{"from": str(start), "to": str(end)})
    if not s.empty:
        s["local_date"] = pd.to_datetime(s["local_date"])
        st.subheader(f"Top-bottom spreads ({currency}/MWh)")
        st.line_chart(s.pivot_table(index="local_date", columns="product", values="spread_per_mwh"))

elif page == "Virtual-battery index":
    st.header(f"Virtual-battery index: {zone}")
    ix = rows("battery_index_monthly" if market['native_index'] else "index_monthly", zone=zone)
    if ix.empty:
        st.info("No index yet: it appears once the index backfill has run.")
    else:
        spec = st.selectbox("Battery", sorted(ix["spec_id"].unique()))
        v = ix[ix["spec_id"] == spec].copy()
        v["month"] = pd.to_datetime(v["month"])
        value = 'revenue_per_mw' if market['native_index'] else 'revenue_per_mw_eur'
        st.subheader(f"Monthly trading margin ({currency}/MW)")
        st.line_chart(v.pivot_table(index="month", columns="band", values=value))
        if market['native_index']:
            st.info('Perfect-foresight upper benchmark; no forecast-based lower band yet. Partial months are not annualised. Fees and degradation excluded.')
        amounts = ['revenue_per_mw', 'annualised_per_mw', 'currency'] if market['native_index'] else ['revenue_per_mw_eur', 'revenue_per_mw_usd', 'capture_ratio']
        st.dataframe(v[["month", "band", "foresight", *amounts,
                        "days_included", "days_in_month", "complete", "methodology_version", "publishable"]],
                     width="stretch")

elif page == "Day drill-down":
    st.header(f"One day: {zone}")
    st.caption(f'Prices: {currency}/MWh. Dispatch power: MW. Stored energy: MWh.')
    day = st.date_input("Delivery day", date.today() - timedelta(days=3))
    pr = rows("prices_intervals", zone=zone, **{"from": str(day), "to": str(day)})
    if pr.empty:
        st.info("No prices for that day.")
    else:
        pr["t"] = pd.to_datetime(pr["interval_start_utc"])
        chart = pr.set_index("t")[["price"]]
        fc = rows("forecast_vs_actual", zone=zone, **{"from": str(day), "to": str(day)})
        if not fc.empty:
            fc["t"] = pd.to_datetime(fc["interval_start_utc"])
            chart = chart.join(fc.pivot_table(index="t", columns="model_id", values="q50"))
        st.line_chart(chart)
        d = rows("dispatch_day", zone=zone, **{"from": str(day), "to": str(day)})
        if not d.empty:
            spec = st.selectbox("Battery", sorted(d["spec_id"].unique()))
            d = d[d["spec_id"] == spec].copy()
            d["t"] = pd.to_datetime(d["interval_start_utc"])
            st.subheader("State of charge by forecaster (MWh)")
            st.line_chart(d.pivot_table(index="t", columns="foresight", values="soc_mwh"))

elif page == "Monthly report":
    st.header(f'Monthly battery report: {zone}')
    if not market['native_index']:
        st.info('This report is available for the US hub pilot. European results are in the index page.')
    else:
        month = st.date_input('Report month', date.today().replace(day=1)-timedelta(days=1)).replace(day=1)
        try:
            report = get('/v1/battery-report', zone=zone, month=str(month))
            summary, _, lineage = report['markdown'].partition('## Input lineage')
            st.markdown(summary)
            with st.expander('Input lineage'):
                st.markdown(lineage)
            st.download_button('Download internal report', report['markdown'], file_name=f'{zone}-{month}.md')
        except OSError as error:
            st.info(f'Report unavailable for this month: {error}')

elif page == "Model scorecard":
    if market['native_index']:
        st.header(f'US forecast backtests: {zone} (USD)')
        try:
            runs=get('/v1/us-backtests',zone=zone)['runs']
        except OSError as error:
            st.error(f'Backtests unavailable: {error}')
            st.stop()
        if not runs:
            st.info('No completed US research evaluation yet.')
        else:
            chosen=st.selectbox('Research run',[r['run'] for r in runs])
            study=next(r for r in runs if r['run']==chosen)
            st.caption(f"{study['metadata']['first']} to {study['metadata']['last']}; historical research, not a live track record.")
            st.dataframe(pd.DataFrame(study['rows']),width='stretch')
            for limitation in study['metadata']['limitations']:
                st.caption(limitation)
        st.stop()
    if not market['forecasts']:
        st.info('US forecasting and backtests are planned for step 5; no US forecast performance is available yet.')
        st.stop()
    st.header("Backtest scorecards (research)")
    try:
        sc = pd.DataFrame(get("/v1/scorecards")["rows"])
    except OSError as e:
        sc = pd.DataFrame()
        st.error(str(e))
    if sc.empty:
        st.info("No backtests yet (make demo-d5).")
    else:
        bt = st.selectbox("Backtest", sorted(sc["backtest"].unique()))
        cols = [c for c in ["model_id", "fold", "days", "capture_1h", "capture_2h", "capture_4h", "uplift_eur_mw_yr_2h", "mae",
                            "rmse", "crps", "coverage50", "coverage90", "rank_corr", "dm_mae_p_better", "dm_money_p_better"]
                if c in sc.columns]
        st.dataframe(sc[sc["backtest"] == bt][cols], width="stretch")
        st.caption("Simulated, day-ahead only, price-taker. Capture = realistic / perfect-foresight revenue. "
                   "DM p-values: one-sided, model better than the reference.")

elif page == "Live shadow":
    if not market['forecasts']:
        st.info('Live US forecasts are not implemented yet (step 5).')
        st.stop()
    st.header(f"Live shadow track record: {zone}")
    st.caption(f'Prices: {currency}/MWh; trading margin: {currency}. Paper forecasts only; no orders are sent.')
    pending = rows('forecast_vs_actual', zone=zone)
    if not pending.empty:
        latest = pending[pending['delivery_date'] == pending['delivery_date'].max()]
        st.subheader('Latest prospective forecasts')
        st.dataframe(latest, width='stretch')
        if market['native_index']:
            st.caption('Raw LEAR and experimentally calibrated LEAR are compared. Historical training uses revised prices; calibration may drift.')
    t = rows("shadow_track_record", zone=zone)
    if t.empty:
        st.info("No shadow forecasts scored yet (starts after the shadow schedule is applied).")
    elif not t['spec_id'].dropna().empty:
        spec = st.selectbox("Battery", sorted(t["spec_id"].dropna().unique()))
        ok = t[(t["status"] == "scored") & (t["spec_id"] == spec)].copy()
        ok["delivery_date"] = pd.to_datetime(ok["delivery_date"])
        st.line_chart(ok.pivot_table(index="delivery_date", columns="model_id", values="capture"))
        misses = t[t["status"] == "miss"]
        st.metric("Missed days (any model)", int(misses["delivery_date"].nunique()))
        st.dataframe(t, width="stretch")
    else:
        st.info('Only missed forecasts have been recorded so far; no scored battery results yet.')
        st.dataframe(t, width='stretch')

else:
    st.header("Pipeline health")
    try:
        h = get("/v1/pipeline_health")["assets"]
        st.dataframe(pd.json_normalize(h), width="stretch")
    except OSError as e:
        st.error(f"control plane or serving API not reachable: {e}")
