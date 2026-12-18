"""Train temporal-holdout baselines from TLC parquet. Only load trusted model artifacts."""
import json, os, sys
from datetime import datetime,timezone
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'api'))
import analytics
import joblib
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import mean_absolute_error

def main():
    df=analytics.clean(analytics.load_trips()).sort_values('pickup')
    
    df=df[df.PULocationID.between(1,265)&df.DOLocationID.between(1,265)].copy()
    
    if len(df)<1000: raise ValueError('At least 1,000 eligible trips are required')
    
    X=df[['PULocationID','DOLocationID','trip_distance']].copy()
    X['hour']=df.pickup.dt.hour; X['day_of_week']=df.pickup.dt.dayofweek
    X=X.rename(columns={'PULocationID':'pickup_zone','DOLocationID':'dropoff_zone','trip_distance':'distance_miles'})[['pickup_zone','dropoff_zone','hour','day_of_week','distance_miles']]
    
    n=int(len(df)*.8); models={};metrics={}
    
    for name,target in [('fare',df.fare_amount),('duration',df.duration)]:
        m=HistGradientBoostingRegressor(max_iter=80,max_leaf_nodes=20,random_state=42)
        m.fit(X.iloc[:n],target.iloc[:n]); metrics[name+'_mae']=round(float(mean_absolute_error(target.iloc[n:],m.predict(X.iloc[n:]))),2); models[name]=m
    
    out=Path(os.getenv('MODEL_DIR',Path(__file__).resolve().parent/'models'));out.mkdir(parents=True,exist_ok=True)
    joblib.dump(models,out/'trip_models.joblib')
    meta={'version':'baseline-1','trained_at':datetime.now(timezone.utc).isoformat(),'dataset':analytics.DATA_PATH.name,'train_rows':n,'test_rows':len(df)-n,'split':'chronological 80/20','metrics':metrics,'features':list(X.columns),'caveat':'Historical research baseline, not a production fare quote.'}
    (out/'metadata.json').write_text(json.dumps(meta,indent=2));print(json.dumps(meta,indent=2))

if __name__=='__main__':main()
