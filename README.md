# NYC Taxi Platform

A local data-engineering demo that replays a sample of historical NYC TLC taxi
trips through Kafka, Kafka Connect, HDFS, and Hive. Optional Spark batch
analytics and a FastAPI/Dash application sit on top.

> **This is not a live taxi feed.** The included Parquet file is a historical
> sample. The replay producer republishes those rows to Kafka; connecting a
> genuine live source is outside the current project.

## Requirements

- Docker Desktop with Docker Compose v2, running and allocated enough memory
  for Kafka, Hadoop, Hive, and Spark.
- PowerShell on Windows (commands below assume the repository root).
- Python 3.11 for local development and tests. The API container uses Python
  3.11.

## Configure local settings

The Compose stack needs a local PostgreSQL password shared with the Hive
metastore. Create `.env` from the safe example if you do not already have a
local `.env`, then change `POSTGRES_PASSWORD` to a password used only for this
local demo:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
notepad .env
```

`.env` is ignored by Git. Do not put production credentials in it. The example
value is for local development only.

## Start the full stack

From the repository root:

```powershell
docker compose up -d --build
docker compose ps
```

This starts the core infrastructure and initialization jobs: the Kafka
cluster/topic, HDFS, Hive metastore and tables, and Kafka Connect HDFS sink.
Wait for the init services to finish before proceeding:

```powershell
docker compose ps -a
docker compose logs hive-init kafka-connect-init
```

The replay, analytics, and apps are opt-in profiles. Start the replay after
the core services are ready:

```powershell
$env:PRODUCE_INTERVAL = "0"
docker compose --profile replay run --build --rm producer
Remove-Item Env:PRODUCE_INTERVAL
```

The replay defaults to no artificial delay. To pace a replay at half a second
per row, use `$env:PRODUCE_INTERVAL = "0.5"` instead; a full sample at that
speed can take about 14 hours. With a fast replay, wait for the sink to flush
to HDFS before querying Hive.

Check the Hive table:

```powershell
docker exec hiveserver2 beeline -u jdbc:hive2://localhost:10000 -e "SELECT COUNT(*) FROM nyc_taxi_db.yellow_trips_raw;"
```

Start the API and dashboard:

```powershell
docker compose --profile apps up -d --build api dashboard
```

Open [http://localhost:3000](http://localhost:3000) for Dash or
[http://localhost:8000](http://localhost:8000) for the API. The API's Hive
endpoints require Hive to be initialized and the API's historical analytics
uses the bundled sample Parquet file. The optional Kafka monitor observes
messages arriving after the API starts; it is process-local and does not turn
the historical replay into a live taxi feed. To see the monitor receive replay
messages, start the apps before starting the producer.

To run the Spark batch aggregation after Kafka Connect has written trip JSON
files to HDFS:

```powershell
docker compose --profile analytics up -d spark spark-worker
docker compose --profile analytics run --rm spark-job
```

The job reads the Kafka sink's JSON files directly from HDFS and writes Parquet
data to Hive table locations. This avoids Spark 3.5's bundled Hive 2.3 client,
which is incompatible with the platform's Hive 4 metastore. It writes the
January 2024 enriched trips, including pickup date, hour, weekday, and trip
duration, to `nyc_taxi_db.yellow_trips_january_enriched`, and updates
`nyc_taxi_db.yellow_trips_summary`. The Dash dashboard at
[http://localhost:3000](http://localhost:3000) reads the enriched table to show
pickup-hour and weekday counts, plus daily average trip duration. Run the Spark
job after the sink has delivered the trips. The Spark UI is at
[http://localhost:8080](http://localhost:8080).

Run diagnostics after starting the relevant services (including `apps` and
`analytics` if you want those checks):

```powershell
python check_pipeline.py
```

Stop the containers but keep persistent data:

```powershell
docker compose --profile replay --profile analytics --profile apps down
```

To also delete the Kafka, HDFS, and metastore volumes and all their data, use
`docker compose --profile replay --profile analytics --profile apps down -v`.

## Lightweight historical API

For the API without Kafka, Hadoop, Hive, or Spark, use the exploration Compose
file:

```powershell
docker compose -f compose.explore.yml up --build
```

Open [http://localhost:8000](http://localhost:8000). Stop it with
`Ctrl+C`, then run:

```powershell
docker compose -f compose.explore.yml down
```

## Local Python development and tests

Create a Python 3.11 virtual environment and install the development
requirements:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements-dev.txt
python -m pytest test
```

The requirements install the API dependencies, pytest, and the HTTP client
needed by FastAPI's test client. To train the baseline models locally:

```powershell
python ml\train.py
```

## Service reference

| Layer | Services | Host ports |
|---|---|---|
| Streaming | Kafka brokers | `19092`, `29092`, `39092` |
| Kafka Connect | REST API | `8083` |
| Storage | HDFS NameNode | `9870`, `9000` |
| Query and metadata | Hive metastore, HiveServer2 | `9083`, `10000`, `10002` |
| Analytics (`analytics` profile) | Spark master | `7077`, `8080` |
| Applications (`apps` profile) | FastAPI, Dash | `8000`, `3000` |

These are development settings, not a production deployment: the stack uses
plaintext services, local credentials, and unauthenticated endpoints.

### Git commands

```powershell
git add .
git commit -m "Describe your changes"
git push origin main
```
