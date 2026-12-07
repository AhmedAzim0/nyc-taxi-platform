"""Inference for independently trained trip models; no implicit fallback."""
import os, json
from pathlib import Path
from functools import lru_cache
import pandas as pd
import joblib
MODEL_DIR=Path(os.getenv('MODEL_DIR',Path(__file__).resolve().parents[1]/'ml/models'))
@lru_cache(maxsize=1)
def load():
    return joblib.load(MODEL_DIR/'trip_models.joblib'),json.loads((MODEL_DIR/'metadata.json').read_text())
def model_status():
    try:
        _,meta=load();return {'available':True,**meta}
    except (FileNotFoundError, OSError, ValueError): return {'available':False,'message':'Train models before prediction.'}
def predict_trip(payload):
    models,meta=load()
    X=pd.DataFrame([payload],columns=['pickup_zone','dropoff_zone','hour','day_of_week','distance_miles'])
    return {'fare_estimate':round(float(models['fare'].predict(X)[0]),2),'duration_minutes':round(float(models['duration'].predict(X)[0]),1),'model':meta,'warning':'Research baseline trained on historical sample; not a quote. Distance must be known or estimated in advance.'}
