# Repository assessment and delivery roadmap

Assessment of repository revision `2f5264d`; the original source files are retained and extended, not replaced by a new infrastructure.

## Original architecture and capabilities

```
TLC Parquet -> Python replay producer -> 3 Kafka KRaft brokers
              -> Kafka Connect HDFS sink -> HDFS (NameNode + 2 DataNodes)
              -> Hive external raw table + PostgreSQL metastore -> HiveServer2
              -> optional Spark batch aggregation -> Hive summary table
              -> FastAPI Hive queries -> original Dash dashboard
```

The original Compose file uses a bridge network, persistent broker/HDFS/metastore volumes and init containers for the topic, connector and Hive schema. Spark (`analytics` profile) computes zone/payment aggregations as an on-demand batch job. FastAPI and Dash (`apps` profile) expose three Hive endpoints and two charts. `check_pipeline.py` attempts diagnostics. HDFS sink flushes after 50 records or a rotation interval; a newly sent message will not necessarily be queryable in Hive immediately. Kafka-backed ingestion is streaming, but the original UI queries Hive files and is not a real-time stream processor.

## Original gaps and risks

- No true live source, structured-streaming state, durable low-latency serving store, streaming KPIs, freshness/lag telemetry or replay deduplication. The source Parquet was absent and the producer originally attached UTC to naive TLC local timestamps; the producer has been corrected to preserve local timestamps.
- Original dashboard masked failures as zeros; little filtering, no actual maps, no model service, sparse tests and limited operational documentation.
- Connector init used to suppress all registration errors; now it checks that a connector exists when POST fails, but it still does not update an existing connector or verify its health. Sink path/config and recursive Hive reads were adjusted to align, but end-to-end serialization, filesystem layout, permissions and Hive/Spark compatibility require a real Docker run. HDFS rotation creates latency.
- `check_pipeline.py` assumes HTML Spark UI is JSON and its `spark-submit -e` probe is not a valid Spark SQL check; treat its Spark result as diagnostic only.
- HDFS permissions are disabled; exposed ports, hard-coded dev credentials, plaintext Kafka and lack of auth are unsuitable for production. Service startup order is not the same as readiness. No resilience or security guarantees are established.

## Implemented in this revision

```
Sample/selected TLC Parquet -> cached pandas analytics -> FastAPI -> new responsive web UI
                                               -> offline training -> versioned model files -> inference API
Kafka topic -> optional independent API consumer -> bounded in-memory observation window -> monitor
Original Hive API, Spark batch, Connect/HDFS and Dash remain available separately.
```

Historical analytics includes date, pickup zone and payment filters; trip/revenue/fare/distance/duration KPIs; daily and hourly charts; zone ranking and a TLC-boundary choropleth. It uses real data and identifies its source. There is no fake fallback. Prediction uses separately trained baseline models and exposes holdout metrics. The Kafka monitor is process-local; it does not power the historical KPIs and observes future messages only. Existing Hive API paths are retained with limits and sanitized errors. Core source/filter, missing-data, ML, validation and geometry tests are included.

## Proposed next architecture

1. Ingest trustworthy event feeds with source metadata, event IDs and event-time/ingestion-time fields. Keep the replay producer as explicitly labeled test infrastructure.
2. Add Spark Structured Streaming (or an equivalent durable consumer) with event-time windows, watermarks, checkpoints, idempotency and dead-letter handling. Persist raw events to HDFS; aggregate into a query-optimized serving store (e.g., partitioned OLAP tables) keyed by time, pickup/drop-off zone and payment. Publish freshness, lag, rejected records and replay status.
3. Retain Hive/Spark for historical batch and reconcile batch vs. streaming counts. Expose distinct freshness/source metadata; avoid double-counting when combining live and historical views. Move large historical queries away from in-process pandas and add bounded pagination and caching.
4. Introduce separately deployed ML training/inference services and a model registry with versioning, schemas, time-based validation, drift monitoring and rollback. Demand/zone forecasts require leakage-safe historical zone-hour series; anomaly detection needs explicit baselines, precision review and alert workflows. Fare/duration models need realistic pre-trip inputs and evaluation against operational benchmarks.
5. Add identity, authorization, TLS, secret management, private networks, observability, resource limits, backups and recovery testing. Run integration and load tests with actual Compose dependencies and enforce CI gates.

## Phased roadmap

- **Phase 1 — foundation (started here):** document original system, retain endpoints, add tested real-data exploration, source labeling, replay fixes, baseline ML and a lightweight launch mode.
- **Phase 2 — integration validation:** run complete Compose stack, repair connector/schema and readiness issues discovered, validate HDFS -> Hive -> Spark with repeatable fixtures, add container integration tests and correct diagnostics.
- **Phase 3 — real-time serving:** implement durable event-time aggregation, deduplication, lag/freshness metrics and low-latency serving; obtain and document a legitimate live feed.
- **Phase 4 — ML platform:** add demand, zone demand forecasting and anomaly modules; improve feature engineering, temporal backtesting, registry, versioning and monitoring.
- **Phase 5 — production:** authentication/authorization, security hardening, observability, SLAs, capacity tests, deployment automation and disaster recovery.
