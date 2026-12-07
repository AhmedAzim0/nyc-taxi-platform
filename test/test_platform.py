import sys
from pathlib import Path
import pandas as pd
import pytest
from fastapi.testclient import TestClient
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'api'))
import analytics, main, live

@pytest.fixture
def client(monkeypatch):
    df=pd.DataFrame([
      dict(pickup=pd.Timestamp('2024-01-01 09:00'),duration=10.,trip_distance=2.,fare_amount=12.,total_amount=15.,tip_amount=2.,PULocationID=161,DOLocationID=237,payment_type=1),
      dict(pickup=pd.Timestamp('2024-01-02 10:00'),duration=20.,trip_distance=4.,fare_amount=20.,total_amount=25.,tip_amount=3.,PULocationID=237,DOLocationID=161,payment_type=2),
      dict(pickup=pd.Timestamp('2024-01-02 10:00'),duration=-10.,trip_distance=4.,fare_amount=20.,total_amount=25.,tip_amount=3.,PULocationID=237,DOLocationID=161,payment_type=2)])
    monkeypatch.setattr(analytics,'load_trips',lambda:df)
    with TestClient(main.app) as c: yield c

def test_summary_filters_and_cleaning(client):
    d=client.get('/api/analytics?start=2024-01-01&end=2024-01-02').json()
    assert d['kpis']['trips']==2 and d['kpis']['revenue']==40
    assert d['kpis']['avg_duration']==15
    assert sum(x['trips'] for x in d['hourly'])==2
    filtered=client.get('/api/analytics?zone=237&payment=2&start=2024-01-02&end=2024-01-02').json()
    assert filtered['kpis']['trips']==1 and filtered['daily'][0]['date']=='2024-01-02'

def test_empty_and_validation(client):
    d=client.get('/api/analytics?start=2024-02-01').json()
    assert d['kpis']['trips']==0 and d['kpis']['avg_fare'] is None
    assert client.get('/api/analytics?start=2024-01-03&end=2024-01-01').status_code==422
    assert client.get('/api/analytics?zone=999').status_code==422
    assert client.get('/api/top-zones?limit=10000').status_code==422

def test_no_fake_fallback(client,monkeypatch):
    def fail(): raise FileNotFoundError('secret local path')
    monkeypatch.setattr(analytics,'load_trips',fail)
    r=client.get('/api/analytics'); assert r.status_code==503 and 'secret local path' not in r.text
    assert client.get('/api/status').json()['historical']['available'] is False

def test_model_inference_and_validation(client):
    body={'pickup_zone':161,'dropoff_zone':237,'hour':14,'day_of_week':0,'distance_miles':2.5}
    r=client.post('/api/ml/predict',json=body); assert r.status_code==200
    assert r.json()['fare_estimate']>0 and r.json()['duration_minutes']>0
    body['distance_miles']=-1; assert client.post('/api/ml/predict',json=body).status_code==422

def test_live_snapshot_is_explicit(client):
    d=client.get('/api/live').json()
    assert d['enabled'] is False and 'historical replays' in d['semantics']

def test_hive_failure_does_not_leak(client,monkeypatch):
    def fail(_): raise RuntimeError('private error')
    monkeypatch.setattr(main,'query_hive',fail)
    r=client.get('/api/kpis'); assert r.status_code==503 and 'private error' not in r.text

def test_sample_source_and_geojson():
    root=Path(__file__).resolve().parents[1]
    import json
    assert len(pd.read_parquet(root/'data/yellow_2024-01_sample.parquet'))==103682
    geo=json.loads((root/'data/taxi_zones.geojson').read_text())
    assert len(geo['features'])==263 and len({f['properties']['LocationID'] for f in geo['features']})==263
