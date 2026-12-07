"""Replay TLC Parquet rows into Kafka (not a live taxi feed)."""
import json, logging, os, time
from datetime import datetime
from pathlib import Path
import pandas as pd
import pyarrow.parquet as pq
from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()
log=logging.getLogger('producer')
def normalize_value(val):
    if pd.isna(val): return None
    if isinstance(val, (pd.Timestamp, datetime)): return val.isoformat()  # TLC timestamps are NYC local, not UTC.
    return val.item() if hasattr(val,'item') else val

def main():
    logging.basicConfig(level=logging.INFO)
    path=Path(os.getenv('PARQUET_PATH','data/yellow_2024-01_sample.parquet'))
    if not path.exists(): raise FileNotFoundError(f'Parquet file not found: {path}')
    interval=float(os.getenv('PRODUCE_INTERVAL','0.5'))
    if interval<0: raise ValueError('PRODUCE_INTERVAL must be nonnegative')
    topic=os.getenv('KAFKA_TOPIC','nyc_taxi_trips')
    producer=KafkaProducer(bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVERS','localhost:19092,localhost:29092,localhost:39092').split(','), key_serializer=lambda v:str(v).encode(),value_serializer=lambda v:json.dumps(v,allow_nan=False).encode(),acks='all',retries=3)
    pending=[]; sent=0
    log.info('Replaying historical trips from %s to %s; not live operations',path,topic)
    try:
        for batch in pq.ParquetFile(path).iter_batches(batch_size=1024):
            for row in batch.to_pandas().to_dict('records'):
                payload={col:normalize_value(value) for col,value in row.items()}
                payload['produced_at_ms']=int(time.time()*1000)
                pending.append(producer.send(topic,key=payload.get('PULocationID') or sent,value=payload));sent+=1
                if len(pending)>=50:
                    for future in pending: future.get(timeout=30)
                    pending.clear();log.info('Acknowledged %d messages',sent)
                if interval: time.sleep(interval)
    finally:
        for future in pending: future.get(timeout=30)
        producer.close()
    log.info('Replay complete: %d messages acknowledged',sent)
if __name__=='__main__': main()
