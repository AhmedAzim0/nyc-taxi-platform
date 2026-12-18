import logging, os
from contextlib import asynccontextmanager
from datetime import date
from pathlib import Path
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
import analytics, live

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)
ROOT = Path(__file__).resolve().parents[1]
@asynccontextmanager
async def lifespan(app):
    live.start()
    yield
app = FastAPI(title='NYC Taxi Analytics API', version='0.2.0', lifespan=lifespan)
app.mount('/static',StaticFiles(directory=Path(__file__).parent/'static'),name='static')
@app.get('/')
def index(): return FileResponse(Path(__file__).parent/'static/index.html')
@app.get('/health')
def health(): return {'status':'ok','meaning':'API process is running; see /api/status for data dependencies'}
@app.get('/api/status')
def status():
    try:
        data=analytics.load_trips(); historical={'available':True,'rows':len(data),'file':analytics.DATA_PATH.name}
    except Exception:
        log.exception('Historical source unavailable'); historical={'available':False,'message':'Historical data unavailable; check server logs and TRIPS_PARQUET.'}
    from model_service import model_status
    return {'historical':historical,'stream':live.snapshot(),'models':model_status()}
@app.get('/api/analytics')
def analytics_endpoint(start:date|None=None,end:date|None=None,zone:int|None=Query(None,ge=1,le=265),payment:int|None=Query(None,ge=0,le=6)):
    if start and end and start>end: raise HTTPException(422,'Start date must not be after end date')
    try: return analytics.summary(start,end,zone,payment)
    except Exception:
        log.exception('Historical query failed'); raise HTTPException(503,'Historical data unavailable or invalid')
@app.get('/api/live')
def live_endpoint(): return live.snapshot()
@app.get('/api/zones')
def zones(): return FileResponse(ROOT/'data/taxi_zones.geojson',media_type='application/geo+json')
class Prediction(BaseModel):
    pickup_zone:int=Field(ge=1,le=265)
    dropoff_zone:int=Field(ge=1,le=265)
    hour:int=Field(ge=0,le=23)
    day_of_week:int=Field(ge=0,le=6,description='Monday = 0')
    distance_miles:float=Field(gt=0,le=100)
@app.post('/api/ml/predict')
def predict(request:Prediction):
    from model_service import predict_trip
    try: return predict_trip(request.model_dump())
    except FileNotFoundError: raise HTTPException(503,'Models not trained. See ML setup in README.')
    except Exception:
        log.exception('Prediction failed'); raise HTTPException(503,'Prediction unavailable')
# Keep original Hive-backed endpoints compatible with existing Dash and Spark.
def query_hive(sql):
    from pyhive import hive
    conn=hive.Connection(host=os.getenv('HIVE_HOST','hiveserver2'),port=int(os.getenv('HIVE_PORT','10000')),database='nyc_taxi_db')
    try:
        c=conn.cursor(); c.execute(sql); cols=[d[0].split('.')[-1] for d in c.description]; return [dict(zip(cols,row)) for row in c.fetchall()]
    finally: conn.close()
def hive_query(sql):
    try: return query_hive(sql)
    except Exception:
        log.exception('Hive query failed'); raise HTTPException(503,'Hive unavailable or query failed')
@app.get('/api/kpis')
def kpis():
    rows=hive_query('SELECT COUNT(*) AS total_trips, ROUND(AVG(trip_distance),2) AS avg_distance, ROUND(AVG(fare_amount),2) AS avg_fare, ROUND(SUM(total_amount),2) AS total_revenue FROM yellow_trips_raw')
    return rows[0] if rows else {}
@app.get('/api/top-zones')
def top_zones(limit:int=Query(10,ge=1,le=100)):
    return hive_query(f'SELECT PULocationID AS pickup_zone, COUNT(*) AS total_trips, ROUND(SUM(total_amount),2) AS total_revenue, ROUND(AVG(tip_amount),2) AS avg_tip FROM yellow_trips_raw WHERE PULocationID IS NOT NULL GROUP BY PULocationID ORDER BY total_trips DESC LIMIT {limit}')
@app.get('/api/summary')
def spark_summary(limit:int=Query(25,ge=1,le=100)):
    return hive_query(f'SELECT * FROM yellow_trips_summary ORDER BY total_trips DESC LIMIT {limit}')
@app.get('/api/january-trends')
def january_trends():
    by_hour=hive_query('SELECT pickup_hour AS hour, COUNT(*) AS trips FROM yellow_trips_january_enriched GROUP BY pickup_hour ORDER BY pickup_hour')
    by_weekday=hive_query('SELECT weekday, COUNT(*) AS trips FROM yellow_trips_january_enriched GROUP BY weekday ORDER BY weekday')
    by_date=hive_query('SELECT pickup_date, COUNT(*) AS trips, ROUND(AVG(duration_min),2) AS avg_duration_min FROM yellow_trips_january_enriched GROUP BY pickup_date ORDER BY pickup_date')
    return {'by_hour':by_hour,'by_weekday':by_weekday,'by_date':by_date}
