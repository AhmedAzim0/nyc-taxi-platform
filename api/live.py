"""Optional Kafka observation window. Counts are process-local, not durable totals."""
import os, threading, time, json, logging
from collections import deque
from datetime import datetime, timezone

log = logging.getLogger(__name__)
lock = threading.Lock()
events = deque(maxlen=int(os.getenv('LIVE_WINDOW_SIZE','1000')))
state = {'enabled':False, 'connected':False, 'last_received':None, 'error':None}

def consume():
    while True:
        try:
            from kafka import KafkaConsumer
            consumer = KafkaConsumer(os.getenv('KAFKA_TOPIC','nyc_taxi_trips'), bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVERS','localhost:19092').split(','), group_id=None, auto_offset_reset='latest', consumer_timeout_ms=1000, value_deserializer=lambda b:json.loads(b.decode('utf8')))
            with lock: state.update(connected=True,error=None)
            while True:
                for message in consumer:
                    if not isinstance(message.value, dict): continue
                    with lock:
                        events.append(message.value)
                        state['last_received']=datetime.now(timezone.utc).isoformat()
        except Exception:
            log.exception('Kafka consumer disconnected; retrying')
            with lock: state.update(connected=False,error='Kafka unavailable; retrying')
            time.sleep(10)

def start():
    if os.getenv('LIVE_ENABLED','false').lower() == 'true':
        state['enabled']=True
        threading.Thread(target=consume,daemon=True).start()

def snapshot():
    with lock:
        items=list(events); info=dict(state)
    return {**info,'window_events':len(items),'window_limit':events.maxlen,'recent':[{'pickup_zone':e.get('PULocationID'),'dropoff_zone':e.get('DOLocationID'),'pickup_time':e.get('tpep_pickup_datetime'),'total_amount':e.get('total_amount')} for e in items[-6:][::-1]], 'semantics':'Observed Kafka messages since API startup; historical replays are not live taxi operations.'}
