from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

RAW_DATA_PATH = "hdfs://namenode:9000/data/nyc_taxi/topics/nyc_taxi_trips"
OUTPUT_BASE_PATH = "hdfs://namenode:9000/tmp/nyc_taxi_db"
JANUARY_OUTPUT_PATH = f"{OUTPUT_BASE_PATH}/yellow_trips_january_enriched"
SUMMARY_OUTPUT_PATH = f"{OUTPUT_BASE_PATH}/yellow_trips_summary"

RAW_SCHEMA = StructType(
    [
        StructField("VendorID", IntegerType()),
        StructField("tpep_pickup_datetime", StringType()),
        StructField("tpep_dropoff_datetime", StringType()),
        StructField("passenger_count", DoubleType()),
        StructField("trip_distance", DoubleType()),
        StructField("RatecodeID", DoubleType()),
        StructField("store_and_fwd_flag", StringType()),
        StructField("PULocationID", IntegerType()),
        StructField("DOLocationID", IntegerType()),
        StructField("payment_type", LongType()),
        StructField("fare_amount", DoubleType()),
        StructField("extra", DoubleType()),
        StructField("mta_tax", DoubleType()),
        StructField("tip_amount", DoubleType()),
        StructField("tolls_amount", DoubleType()),
        StructField("improvement_surcharge", DoubleType()),
        StructField("total_amount", DoubleType()),
        StructField("congestion_surcharge", DoubleType()),
        StructField("Airport_fee", DoubleType()),
    ]
)


def main() -> None:
    spark = (
        SparkSession.builder.appName("NYCTaxiBatchAggregation")
        .getOrCreate()
    )

    raw_df = spark.read.schema(RAW_SCHEMA).json(RAW_DATA_PATH)

    pickup_timestamp = F.to_timestamp("tpep_pickup_datetime")
    dropoff_timestamp = F.to_timestamp("tpep_dropoff_datetime")
    trips = (
        raw_df.withColumn("pickup_date", F.to_date(pickup_timestamp))
        .withColumn("pickup_hour", F.hour(pickup_timestamp))
        .withColumn("weekday", F.dayofweek(pickup_timestamp))
        .withColumn(
            "duration_min",
            (F.unix_timestamp(dropoff_timestamp) - F.unix_timestamp(pickup_timestamp))
            / 60,
        )
        .filter(F.col("pickup_date").between("2024-01-01", "2024-01-31"))
        .cache()
    )
    trip_count = trips.count()
    trips.write.mode("overwrite").parquet(JANUARY_OUTPUT_PATH)
    print(
        f"Saved {trip_count} January 2024 trips to "
        "nyc_taxi_db.yellow_trips_january_enriched"
    )
    trips.unpersist()

    cleaned_df = raw_df.filter(
        (F.col("PULocationID").isNotNull())
        & (F.col("total_amount").isNotNull())
        & (F.col("trip_distance") >= 0)
    )

    summary_df = (
        cleaned_df.groupBy(
            F.col("PULocationID").alias("pickup_zone"),
            F.coalesce(F.col("payment_type"), F.lit(0)).alias("payment_type"),
        )
        .agg(
            F.count("*").alias("total_trips"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("tip_amount"), 2).alias("avg_tip"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        )
        .orderBy(F.desc("total_trips"))
    )

    summary_df.write.mode("overwrite").parquet(SUMMARY_OUTPUT_PATH)

    print("Successfully updated nyc_taxi_db.yellow_trips_summary")
    spark.stop()


if __name__ == "__main__":
    main()