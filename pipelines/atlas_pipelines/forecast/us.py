"""US hub feature adapter for research backtests and strict live reads.

Reuses canonical features/models; maps EIA UTC partitions to hub local days.
Late/revised fundamentals are excluded by recorded observation time. Historical
price availability is an explicit assumption, never a live-vintage claim.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
from atlas_pipelines.core.manifest import read_pointer
import polars as pl
from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.forecast.availability import Gate, load_rules
from atlas_pipelines.forecast.features import build_frame
from atlas_pipelines.forecast.lakeio import LakeReader
from atlas_pipelines.sim.forecasters.base import map_to_day
from atlas_pipelines.sources.calendar.build import build as calendar_build
from atlas_pipelines.sources.gridstatus.prices import price_values_hash

EXTRA_FEATURES=('demand_actual_d7_mw','generation_actual_d7_mw')


def eligible_actuals(frame, as_of, ba):
    as_of=as_of.astimezone(timezone.utc)
    if set(frame['zone'])!={ba} or set(frame['market'])!={'us_ba'}:
        raise ValueError('wrong EIA region identity')
    keys=['interval_start_utc']+(['source_type'] if 'source_type' in frame.columns else ['fuel_type'] if 'fuel_type' in frame.columns else [])
    return (frame.filter((pl.col('kind')=='actual') & (pl.col('fetched_at_utc')<=as_of))
            .sort('fetched_at_utc').unique(keys,keep='last').sort('interval_start_utc'))


def us_rules(zone, rules=None):
    # Single source of rules: config/features/availability.yaml (us_hubs section).
    section=(rules or load_rules()).get('us_hubs') or {}
    if zone not in section.get('zones',[]):
        raise ValueError(f'no US availability rules for {zone}')
    return {'inputs':section['inputs']}


class USReader(LakeReader):
    def __init__(self,lake,market,zone,eia_market,*,index=None,mode='history',resolve=None,observation_cutoff=None):
        super().__init__(lake,market,zone,index=index,mode=mode,resolve=resolve)
        self.observation_cutoff=observation_cutoff
        self._observation_cache={}
        self.eia=eia_market
        self.policy=market.raw['gridstatus']['forecasting']
        self.ba=self.policy['fundamentals_ba']
        self.rules=us_rules(zone)
        self.calendars={}
        self.feature_audit={}

    def _read(self,asset,key):
        out=super()._read(asset,key)
        if self.tampered: raise ValueError(f'input hash failed: {self.tampered[-1]}')
        return out

    def prices(self,day):
        got=super().prices(day)
        if got is None: return None
        df,digest=got
        for column,value in [('market',self.market.product('DAM').canonical_market),('zone',self.zone),
                             ('currency',self.market.currency),('local_date',day)]:
            if set(df[column])!={value}: raise ValueError(f'wrong price {column}')
        expected=[i.start_utc for i in self.market.intervals('DAM',day)]
        if df.sort('interval_start_utc')['interval_start_utc'].to_list()!=expected:
            raise ValueError('incomplete or duplicate price intervals')
        if self.observation_cutoff and self.price_observed_at(day,df)>self.observation_cutoff:
            raise ValueError('price vintage not observed before run start')
        return df,digest

    def _pointer(self,asset,key):
        return self.resolve(asset,key) if self.resolve else (self.index or {}).get((asset,key)) or read_pointer(self.lake,asset,key)

    def _bronze_time(self,uri,content_hash):
        # Verify the exact raw response, not filesystem mtimes. Paths retain
        # seconds only: round upward to avoid asserting an input was available
        # earlier than its actual sub-second receipt time.
        bits=Path(uri).parts
        if len(bits)!=6 or bits[:2]!=('bronze','gridstatus') or not bits[4].startswith('fetched_at='):
            raise ValueError('price source has no observed timestamp')
        if sha256_file(Path(self.lake)/uri)!=content_hash:
            raise ValueError('observed bronze hash mismatch')
        return datetime.strptime(bits[4][11:],'%Y%m%dT%H%M%SZ').replace(tzinfo=timezone.utc)+timedelta(seconds=1)

    def price_observed_at(self,day,frame):
        """Earliest verified receipt of exactly these price values.

        Starts from the raw response silver links to; a re-fetch with unchanged
        values must not make the day look newer (a catch-up re-fetch during a
        shadow run would otherwise turn known prices into a missed forecast).
        Earlier receipts count only from the append-only live observations, only
        with identical price values and a hash-verified raw response."""
        if frame['source_uri'].n_unique()!=1: raise ValueError('ambiguous price source')
        uri=frame['source_uri'][0]
        if uri in self._observation_cache: return self._observation_cache[uri]
        bits=Path(uri).parts
        if len(bits)!=6: raise ValueError('price source has no observed timestamp')
        asset='bronze.gridstatus_'+bits[2]; key=bits[3].split('=',1)[1]
        pointer=self._pointer(asset,key)
        if not pointer or pointer['uri']!=uri:
            raise ValueError('price vintage has no matching observed bronze pointer')
        observed=self._bronze_time(uri,pointer['content_hash'])
        # Live raw responses are one per day, so the per-uri cache stays exact;
        # monthly history responses have no observations table to consult.
        live=bits[2].startswith('live_day_ahead__')
        obs_ptr=live and self._pointer(f'gold.price_observations__{self.market.id}_{self.zone.lower()}',str(day))
        if obs_ptr:
            path=Path(self.lake)/obs_ptr['uri']
            if sha256_file(path)!=obs_ptr['content_hash']: raise ValueError('price observations hash mismatch')
            rows=pl.read_parquet(path)
            if {'prices_hash','source_uri'}<=set(rows.columns):
                same=rows.filter(pl.col('prices_hash')==price_values_hash(frame)).sort('observed_at')
                for row in same.iter_rows(named=True):
                    earlier=self._bronze_time(row['source_uri'],row['source_hash'])
                    observed=min(observed,earlier)
                    break
        self._observation_cache[uri]=observed
        return observed

    def calendar(self,day):
        if day.year not in self.calendars:
            digest=sha256_file(self.eia.source_file)
            df=calendar_build(self.eia,day.year,[],digest).filter(pl.col('zone')==self.ba)
            self.calendars[day.year]=(df.with_columns(pl.lit(self.zone).alias('zone')),digest)
        return self.calendars[day.year]

    def fundamentals(self,day,gate,kind,value):
        a,b=self.market.day_bounds_utc(day)
        frames=[]
        part=a.date()
        while part<= (b-timedelta(microseconds=1)).date():
            got=self._read(f'silver.generation_vintages__us_ba_{self.ba.lower()}',part.isoformat()) if kind=='generation' else None
            if got is None: got=self._read(f'silver.{kind}__us_ba_{self.ba.lower()}',part.isoformat())
            if got:
                df=eligible_actuals(got[0],gate.as_of,self.ba)
                df=df.filter((pl.col('interval_start_utc')>=a)&(pl.col('interval_start_utc')<b))
                if df.height:
                    gate.check('lagged_fundamentals',day,got[1],fetched_at=max(df['fetched_at_utc']))
                    frames.append(df)
            part+=timedelta(days=1)
        if not frames: return None
        df=pl.concat(frames,how='diagonal_relaxed')
        if kind=='generation':
            # Only complete reported fuel series qualify; no missing-fuel fill.
            if 'series_complete' in df.columns and (df['series_complete'].null_count() or not df['series_complete'].all()): return None
            df=df.group_by('interval_start_utc','interval_minutes').agg(pl.col(value).sum())
        starts=[i.start_utc for i in self.market.intervals('DAM',day)]
        if df.sort('interval_start_utc')['interval_start_utc'].to_list()!=starts: return None
        return df.rename({value:'price'})

    def features(self,day,mode=None):
        mode=mode or self.mode
        gate=Gate(self.rules,self.market,self.zone,day,mode)
        if mode=='live' and self.observation_cutoff:
            gate.as_of=min(gate.as_of,self.observation_cutoff)
        def prices(source_day):
            got=self.prices(source_day)
            if got and mode=='live':
                observed=self.price_observed_at(source_day,got[0])
                if observed>gate.as_of:
                    raise ValueError('price vintage not observed before as_of')
                gate.check('observed_prices',source_day,got[1],fetched_at=observed)
            return got
        ff=build_frame(self.market,self.zone,day,gate,prices,lambda _:None,self.calendar)
        source_day=day-timedelta(days=self.policy['fundamentals_lag_days'])
        for kind,value,column in [('demand','demand_mw',EXTRA_FEATURES[0]),('generation','generation_mw',EXTRA_FEATURES[1])]:
            source=self.fundamentals(source_day,gate,kind,value)
            values=map_to_day(source,ff.frame['interval_start_utc'].to_list(),60,self.market.tz) if source is not None else [None]*ff.frame.height
            ff.frame=ff.frame.with_columns(pl.Series(column,values,dtype=pl.Float64))
            if source is None: ff.missing.append(column)
        ff.frame=ff.frame.with_columns(pl.lit('us-fs-1').alias('feature_set'),
                    pl.lit(','.join(sorted({r.snapshot_id for r in gate.reads if r.snapshot_id}))).alias('snapshot_ids'))
        self.feature_audit[str(day)]={'missing':ff.missing,'inputs':ff.provenance(),'mode':mode}
        return ff

    def day_data(self,day):
        if day not in self._days:
            actual=self.prices(day)
            if actual is None: self._days[day]=None
            else:
                ff=self.features(day)
                ids={f'{i}:{r.input}:{r.source_day}':r.snapshot_id for i,r in enumerate(ff.gate.reads)}
                ids['actual']=actual[1]
                self._days[day]=(ff.frame,actual[0],ids)
        return self._days[day]
