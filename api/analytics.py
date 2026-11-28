"""Historical parquet analytics. No fabricated rows or implicit fallback."""
import os
from pathlib import Path
import pandas as pd

DATA_PATH = Path(os.getenv('TRIPS_PARQUET', Path(__file__).resolve().parents[1] / 'data/yellow_2024-01_sample.parquet'))
ZONES_PATH = Path(os.getenv('ZONES_CSV', Path(__file__).resolve().parents[1] / 'data/taxi_zone_lookup.csv'))
_frame = None

def load_trips():
    global _frame
    if _frame is None:
        if not DATA_PATH.exists():
            raise FileNotFoundError(f'Trip parquet not found: {DATA_PATH}')
        df = pd.read_parquet(DATA_PATH)
        required = {'tpep_pickup_datetime','tpep_dropoff_datetime','trip_distance','fare_amount','total_amount','PULocationID','DOLocationID','payment_type','tip_amount'}
        missing = required - set(df.columns)
        if missing: raise ValueError('Missing columns: ' + ', '.join(sorted(missing)))
        df['pickup'] = pd.to_datetime(df.tpep_pickup_datetime, errors='coerce')
        df['dropoff'] = pd.to_datetime(df.tpep_dropoff_datetime, errors='coerce')
        df['duration'] = (df.dropoff - df.pickup).dt.total_seconds() / 60
        _frame = df
    return _frame

def clean(df):
    # Clearly defined eligibility for comparable KPIs; retain only plausible trips.
    return df[(df.pickup.notna()) & (df.duration.between(1,180)) & (df.trip_distance.between(.1,100)) & (df.fare_amount.between(0,500)) & (df.total_amount.between(0,600))].copy()

def zones_lookup():
    if not ZONES_PATH.exists(): return {}
    z = pd.read_csv(ZONES_PATH).fillna('')
    return {int(r.LocationID): {'name':r.Zone, 'borough':r.Borough} for r in z.itertuples()}

def summary(start=None, end=None, zone=None, payment=None):
    df = clean(load_trips())
    if start: df = df[df.pickup >= pd.Timestamp(start)]
    if end: df = df[df.pickup < pd.Timestamp(end) + pd.Timedelta(days=1)]
    if zone is not None: df = df[df.PULocationID == zone]
    if payment is not None: df = df[df.payment_type == payment]
    lookup = zones_lookup()
    def num(x): return round(float(x), 2) if pd.notna(x) else None
    group = df.groupby('PULocationID', dropna=True).agg(trips=('PULocationID','size'), revenue=('total_amount','sum')).sort_values('trips', ascending=False)
    zones = [{'id':int(i), 'name':lookup.get(int(i),{}).get('name',f'Zone {int(i)}'), 'borough':lookup.get(int(i),{}).get('borough','Unknown'), 'trips':int(r.trips), 'revenue':num(r.revenue)} for i,r in group.iterrows()]
    daily = df.groupby(df.pickup.dt.strftime('%Y-%m-%d')).agg(trips=('pickup','size'),revenue=('total_amount','sum'))
    hourly = df.groupby(df.pickup.dt.hour).size()
    payments = df.groupby('payment_type').size()
    return {'source': {'kind':'historical_parquet','label':os.getenv('DATA_LABEL', 'NYC TLC January 2024 · 3.5% sample' if DATA_PATH.name == 'yellow_2024-01_sample.parquet' else DATA_PATH.name), 'path':DATA_PATH.name, 'rows_loaded':len(load_trips()), 'clean_rows':len(clean(load_trips())), 'updated_at':pd.Timestamp.now(tz='UTC').isoformat()},
      'kpis':{'trips':len(df),'revenue':num(df.total_amount.sum()),'avg_fare':num(df.fare_amount.mean()),'avg_distance':num(df.trip_distance.mean()),'avg_duration':num(df.duration.mean()),'avg_tip':num(df.tip_amount.mean())},
      'daily':[{'date':i,'trips':int(r.trips),'revenue':num(r.revenue)} for i,r in daily.iterrows()],
      'hourly':[{'hour':i,'trips':int(hourly.get(i,0))} for i in range(24)],
      'zones':zones, 'payments':[{'type':int(i),'trips':int(v)} for i,v in payments.items()],
      'date_range':{'min':str(df.pickup.min().date()) if len(df) else None,'max':str(df.pickup.max().date()) if len(df) else None}}
