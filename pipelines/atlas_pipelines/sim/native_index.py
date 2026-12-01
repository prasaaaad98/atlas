"""Native-currency historical upper benchmark; called by hub analytics tasks.

Do not apply FX or manufacture a forecast-based lower band. Incomplete months
remain visible and are never annualised. Inputs must be actual-price simulations.
"""
import calendar
import math
from datetime import date
import polars as pl

VERSION = 'native-da-upper-1'
SCHEMA = dict(market=pl.String, zone=pl.String, month=pl.Date, spec_id=pl.String,
              band=pl.String, foresight=pl.String, currency=pl.String,
              revenue_per_mw=pl.Float64, annualised_per_mw=pl.Float64,
              days_included=pl.Int32, days_in_month=pl.Int32, complete=pl.Boolean,
              methodology_version=pl.String)


def build(daily, market, zone, currency, month, power_mw):
    if month.day != 1: raise ValueError('month must start on day 1')
    n = calendar.monthrange(month.year, month.month)[1]
    if not power_mw or any(not math.isfinite(p) or p <= 0 for p in power_mw.values()):
        raise ValueError('positive finite battery power required')
    for column, value in (('market',market),('zone',zone),('currency',currency),
                          ('foresight','perfect'),('price_source','actual'),('solver_status','optimal')):
        if daily.height and set(daily[column]) != {value}: raise ValueError(f'wrong {column}')
    if daily.select('local_date','spec_id').is_duplicated().any():
        raise ValueError('duplicate simulation day/spec')
    if any(d is None or d.year != month.year or d.month != month.month for d in daily['local_date']):
        raise ValueError('simulation outside month')
    if not set(daily['spec_id']).issubset(power_mw): raise ValueError('unknown battery spec')
    if any(v is None or not math.isfinite(v) for v in daily['revenue']): raise ValueError('nonfinite revenue')
    result=[]
    for spec, power in sorted(power_mw.items()):
        frame=daily.filter(pl.col('spec_id')==spec)
        count=frame.height; complete=count==n
        revenue=float(frame['revenue'].sum())/power if count else None
        result.append(dict(market=market,zone=zone,month=month,spec_id=spec,band='upper',
                           foresight='perfect',currency=currency,revenue_per_mw=revenue,
                           annualised_per_mw=revenue/n*365 if complete else None,
                           days_included=count,days_in_month=n,complete=complete,methodology_version=VERSION))
    return pl.DataFrame(result,schema=SCHEMA)
