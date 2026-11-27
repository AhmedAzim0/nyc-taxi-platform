import os
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pyhive import hive

HIVE_HOST = os.getenv("HIVE_HOST", "hiveserver2")
HIVE_PORT = int(os.getenv("HIVE_PORT", "10000"))

app = FastAPI(title="NYC Taxi Platform API")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


def query_hive(sql: str) -> list[dict]:
    conn = hive.Connection(host=HIVE_HOST, port=HIVE_PORT, database="nyc_taxi_db")
    try:
        cursor = conn.cursor()
        cursor.execute(sql)
        cols = [desc[0].split(".")[-1] for desc in cursor.description]
        return [dict(zip(cols, row)) for row in cursor.fetchall()]
    finally:
        conn.close()


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/api/kpis")
def get_kpis():
    try:
        rows = query_hive(
            """
            SELECT
                COUNT(*) AS total_trips,
                ROUND(AVG(trip_distance), 2) AS avg_distance,
                ROUND(AVG(fare_amount), 2) AS avg_fare,
                ROUND(SUM(total_amount), 2) AS total_revenue
            FROM yellow_trips_raw
            """
        )
        return rows[0] if rows else {}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.get("/api/top-zones")
def get_top_zones(limit: int = 10):
    try:
        return query_hive(
            f"""
            SELECT
                PULocationID AS pickup_zone,
                COUNT(*) AS total_trips,
                ROUND(SUM(total_amount), 2) AS total_revenue,
                ROUND(AVG(tip_amount), 2) AS avg_tip
            FROM yellow_trips_raw
            WHERE PULocationID IS NOT NULL
            GROUP BY PULocationID
            ORDER BY total_trips DESC
            LIMIT {int(limit)}
            """
        )
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.get("/api/summary")
def get_spark_summary(limit: int = 25):
    try:
        return query_hive(
            f"""
            SELECT *
            FROM yellow_trips_summary
            ORDER BY total_trips DESC
            LIMIT {int(limit)}
            """
        )
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc