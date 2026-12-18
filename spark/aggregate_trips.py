from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> None:
    spark = (
        SparkSession.builder.appName("NYCTaxiBatchAggregation")
        .config("spark.sql.warehouse.dir", "hdfs://namenode:9000/user/hive/warehouse")
        .enableHiveSupport()
        .getOrCreate()
    )

    raw_df = spark.table("nyc_taxi_db.yellow_trips_raw")

    trips = (
        raw_df.withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
        .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
        .withColumn("weekday", F.dayofweek("tpep_pickup_datetime"))
        .withColumn(
            "duration_min",
            (
                F.unix_timestamp("tpep_dropoff_datetime")
                - F.unix_timestamp("tpep_pickup_datetime")
            )
            / 60,
        )
        .filter(F.col("pickup_date").between("2024-01-01", "2024-01-31"))
        .cache()
    )
    trip_count = trips.count()
    trips.write.mode("overwrite").format("parquet").saveAsTable(
        "nyc_taxi_db.yellow_trips_january_enriched"
    )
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

    summary_df.write.mode("overwrite").format("parquet").saveAsTable(
        "nyc_taxi_db.yellow_trips_summary"
    )

    print("Successfully updated nyc_taxi_db.yellow_trips_summary")
    spark.stop()


if __name__ == "__main__":
    main()