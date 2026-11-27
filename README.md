# NYC Taxi Platform — Project Overview

## Architecture Summary
The **NYC Taxi Platform** is a containerized streaming and batch data engineering pipeline built around the `yellow_tripdata_2024-01.parquet` dataset on a shared Docker bridge network (`platform`).

### Data Flow
1. **Ingestion & Streaming (`producer` + `kafka-1..3`):** A Python producer reads rows from the Parquet dataset and publishes JSON events to the `nyc_taxi_trips` topic on a 3-node Apache Kafka KRaft cluster.
2. **Sink & Distributed Storage (`kafka-connect` + `namenode` + `datanode-1..2`):** Kafka Connect consumes `nyc_taxi_trips` and writes files to Hadoop HDFS (`hdfs://namenode:9000`).
3. **Metadata & SQL Query Layer (`metastore-db` + `hive-metastore` + `hiveserver2`):** PostgreSQL backs the Hive Metastore, while HiveServer2 exposes SQL tables mapped over the HDFS data.
4. **Batch Processing (`spark` + `spark-worker` — `analytics` profile):** Apache Spark reads from Hive to compute trip aggregations and summary tables.
5. **Serving & Visualization (`api` + `dashboard` — `apps` profile):** FastAPI queries Hive and exposes REST endpoints consumed by the visualization dashboard.

## Service Reference

| Layer | Services | Key Ports |
| :--- | :--- | :--- |
| **Streaming** | `kafka-1`, `kafka-2`, `kafka-3`, `kafka-init` | `19092`, `29092`, `39092` |
| **Ingestion** | `kafka-connect`, `kafka-connect-init` | `8083` |
| **Storage** | `namenode`, `datanode-1`, `datanode-2` | `9870`, `9000` |
| **Query & Metadata** | `metastore-db`, `hive-metastore`, `hiveserver2`, `hive-init` | `9083`, `10000`, `10002` |
| **Analytics** | `spark`, `spark-worker`, `spark-job` | `8080`, `7077` |
| **Applications** | `api`, `dashboard` | `8000`, `3000` |


## How to Bring Up the Entire Project

#### **Start core ingestion & storage (auto-registers connector & Hive tables):**

docker compose up -d --build

#### **Start your producer in a separate terminal:**

"path de python.exe" "path de producer.py"

#### **Run the Spark batch aggregation (analytics profile):**

docker compose --profile analytics up -d spark spark-worker
docker compose --profile analytics run --rm spark-job

#### **Launch FastAPI & Dash (apps profile) and open http://localhost:3000:**

docker compose --profile apps up -d --build api dashboard
