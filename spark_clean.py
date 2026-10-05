from pathlib import Path
from time import perf_counter

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType


INPUT_TRIPS = "data/csv/*.csv"
ZONE_LOOKUP = "data/taxi_zone_lookup.csv"
OUTPUT_PATH = "output/spark_cleaned"


@F.udf(DoubleType())
def average_speed_mph(trip_distance, duration_seconds):
    if trip_distance is None or duration_seconds is None or duration_seconds <= 0:
        return None
    return float(trip_distance) / (float(duration_seconds) / 3600)


def main():
    start_time = perf_counter()

    spark = (
        SparkSession.builder
        .appName("NYC Taxi Cleaning - Spark")
        .master("spark://127.0.0.1:7077")
        .config("spark.executor.cores", "4")
        .config("spark.executor.memory", "4g")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    trips = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(INPUT_TRIPS)
    )

    zones = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(ZONE_LOOKUP)
    )

    cleaned = (
        trips
        .dropna(subset=[
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "trip_distance",
            "PULocationID",
            "DOLocationID",
        ])
        .dropDuplicates()
        .withColumn(
            "pickup_timestamp",
            F.to_timestamp("tpep_pickup_datetime", "yyyy-MM-dd HH:mm:ss.SSSSSS"),
        )
        .withColumn(
            "dropoff_timestamp",
            F.to_timestamp("tpep_dropoff_datetime", "yyyy-MM-dd HH:mm:ss.SSSSSS"),
        )
        .withColumn(
            "trip_duration_seconds",
            F.col("dropoff_timestamp").cast("long")
            - F.col("pickup_timestamp").cast("long"),
        )
        .filter(F.col("trip_distance") > 0)
        .filter(F.col("trip_duration_seconds") > 0)
        .withColumn(
            "pickup_hour",
            F.date_format("pickup_timestamp", "yyyy-MM-dd HH:00:00"),
        )
        .persist(StorageLevel.DISK_ONLY)
    )

    cleaned.count()

    udf_start = perf_counter()
    with_speed = (
        cleaned
        .withColumn(
            "average_speed_mph",
            average_speed_mph(
                F.col("trip_distance"),
                F.col("trip_duration_seconds"),
            ),
        )
        .persist(StorageLevel.DISK_ONLY)
    )
    with_speed.count()
    udf_seconds = perf_counter() - udf_start

    pickup_zones = zones.select(
        F.col("LocationID").alias("PULocationID"),
        F.col("Borough").alias("pickup_borough"),
        F.col("Zone").alias("pickup_zone"),
    )

    dropoff_zones = zones.select(
        F.col("LocationID").alias("DOLocationID"),
        F.col("Borough").alias("dropoff_borough"),
        F.col("Zone").alias("dropoff_zone"),
    )

    result = (
        with_speed
        .join(pickup_zones, on="PULocationID", how="inner")
        .join(dropoff_zones, on="DOLocationID", how="inner")
        .select(
            "VendorID",
            "pickup_timestamp",
            "dropoff_timestamp",
            "pickup_hour",
            "passenger_count",
            "trip_distance",
            "PULocationID",
            "DOLocationID",
            "payment_type",
            "fare_amount",
            "total_amount",
            "pickup_borough",
            "pickup_zone",
            "dropoff_borough",
            "dropoff_zone",
            "average_speed_mph",
        )
    )

    result.write.mode("errorifexists").parquet(OUTPUT_PATH)

    total_seconds = perf_counter() - start_time
    print(f"Python UDF stage: {udf_seconds:.2f} seconds")
    print(f"Total pipeline: {total_seconds:.2f} seconds")

    with_speed.unpersist()
    cleaned.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()