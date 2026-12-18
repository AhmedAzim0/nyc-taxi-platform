CREATE DATABASE IF NOT EXISTS nyc_taxi_db;
USE nyc_taxi_db;

CREATE EXTERNAL TABLE IF NOT EXISTS yellow_trips_raw (
  VendorID INT,
  tpep_pickup_datetime STRING,
  tpep_dropoff_datetime STRING,
  passenger_count DOUBLE,
  trip_distance DOUBLE,
  RatecodeID DOUBLE,
  store_and_fwd_flag STRING,
  PULocationID INT,
  DOLocationID INT,
  payment_type BIGINT,
  fare_amount DOUBLE,
  extra DOUBLE,
  mta_tax DOUBLE,
  tip_amount DOUBLE,
  tolls_amount DOUBLE,
  improvement_surcharge DOUBLE,
  total_amount DOUBLE,
  congestion_surcharge DOUBLE,
  Airport_fee DOUBLE
)
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
STORED AS TEXTFILE
LOCATION 'hdfs://namenode:9000/data/nyc_taxi/topics/nyc_taxi_trips';

CREATE TABLE IF NOT EXISTS yellow_trips_summary (
  pickup_zone INT,
  payment_type BIGINT,
  total_trips BIGINT,
  avg_distance DOUBLE,
  avg_fare DOUBLE,
  avg_tip DOUBLE,
  total_revenue DOUBLE
)
STORED AS PARQUET;

ALTER TABLE yellow_trips_summary
SET LOCATION 'hdfs://namenode:9000/tmp/nyc_taxi_db/yellow_trips_summary';

CREATE EXTERNAL TABLE IF NOT EXISTS yellow_trips_january_enriched (
  VendorID INT,
  tpep_pickup_datetime STRING,
  tpep_dropoff_datetime STRING,
  passenger_count DOUBLE,
  trip_distance DOUBLE,
  RatecodeID DOUBLE,
  store_and_fwd_flag STRING,
  PULocationID INT,
  DOLocationID INT,
  payment_type BIGINT,
  fare_amount DOUBLE,
  extra DOUBLE,
  mta_tax DOUBLE,
  tip_amount DOUBLE,
  tolls_amount DOUBLE,
  improvement_surcharge DOUBLE,
  total_amount DOUBLE,
  congestion_surcharge DOUBLE,
  Airport_fee DOUBLE,
  pickup_date DATE,
  pickup_hour INT,
  weekday INT,
  duration_min DOUBLE
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/tmp/nyc_taxi_db/yellow_trips_january_enriched';

ALTER TABLE yellow_trips_january_enriched
SET LOCATION 'hdfs://namenode:9000/tmp/nyc_taxi_db/yellow_trips_january_enriched';