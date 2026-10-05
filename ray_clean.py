from time import perf_counter
from pathlib import Path
import pandas as pd
import ray
import ray.data
from pyarrow import csv as pa_csv
from ray.data._internal.execution.interfaces.execution_options import ExecutionResources
from ray.data._internal.savemode import SaveMode


BASE_DIR = Path(__file__).resolve().parent
INPUT_TRIPS = str(BASE_DIR / "data" / "csv")
ZONE_LOOKUP = str(BASE_DIR / "data" / "taxi_zone_lookup.csv")
OUTPUT_PATH = str(BASE_DIR / "output" / "ray_cleaned")
CSV_READ_OPTIONS = pa_csv.ReadOptions(
    use_threads=False,
    block_size=10_000_000,
)
OBJECT_STORE_BUDGET = 2 * 1024**3
MAX_SHUFFLE_AGGREGATORS = 4

TRIP_COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "store_and_fwd_flag",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "Airport_fee",
]


def remove_nulls(batch: pd.DataFrame) -> pd.DataFrame:
    return batch.dropna(
        subset=[
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "trip_distance",
            "PULocationID",
            "DOLocationID",
        ]
    )


def remove_duplicates(batch: pd.DataFrame) -> pd.DataFrame:
    return batch.drop_duplicates(subset=TRIP_COLUMNS)


def format_timestamps_and_filter(batch: pd.DataFrame) -> pd.DataFrame:
    batch = batch.copy()

    batch["pickup_timestamp"] = pd.to_datetime(
        batch["tpep_pickup_datetime"],
        format="%Y-%m-%d %H:%M:%S.%f",
        errors="coerce",
    )
    batch["dropoff_timestamp"] = pd.to_datetime(
        batch["tpep_dropoff_datetime"],
        format="%Y-%m-%d %H:%M:%S.%f",
        errors="coerce",
    )

    batch["trip_duration_seconds"] = (
        batch["dropoff_timestamp"] - batch["pickup_timestamp"]
    ).dt.total_seconds()

    batch = batch[
        (batch["trip_distance"] > 0)
        & (batch["trip_duration_seconds"] > 0)
    ].copy()

    batch["pickup_hour"] = batch["pickup_timestamp"].dt.strftime(
        "%Y-%m-%d %H:00:00"
    )

    return batch


def average_speed_mph(trip_distance, duration_seconds):
    if (
        pd.isna(trip_distance)
        or pd.isna(duration_seconds)
        or duration_seconds <= 0
    ):
        return None

    return float(trip_distance) / (float(duration_seconds) / 3600)


def add_average_speed(batch: pd.DataFrame) -> pd.DataFrame:
    batch = batch.copy()
    batch["average_speed_mph"] = [
        average_speed_mph(distance, duration)
        for distance, duration in zip(
            batch["trip_distance"],
            batch["trip_duration_seconds"],
        )
    ]
    return batch


def create_pickup_lookup(batch: pd.DataFrame) -> pd.DataFrame:
    return batch.rename(
        columns={
            "LocationID": "PULocationID",
            "Borough": "pickup_borough",
            "Zone": "pickup_zone",
        }
    )[["PULocationID", "pickup_borough", "pickup_zone"]]


def create_dropoff_lookup(batch: pd.DataFrame) -> pd.DataFrame:
    return batch.rename(
        columns={
            "LocationID": "DOLocationID",
            "Borough": "dropoff_borough",
            "Zone": "dropoff_zone",
        }
    )[["DOLocationID", "dropoff_borough", "dropoff_zone"]]


def add_zone_names(
    batch: pd.DataFrame,
    pickup_lookup: dict,
    dropoff_lookup: dict,
) -> pd.DataFrame:
    batch = batch.copy()
    batch["pickup_borough"] = batch["PULocationID"].map(
        lambda location: pickup_lookup.get(location, (None, None))[0]
    )
    batch["pickup_zone"] = batch["PULocationID"].map(
        lambda location: pickup_lookup.get(location, (None, None))[1]
    )
    batch["dropoff_borough"] = batch["DOLocationID"].map(
        lambda location: dropoff_lookup.get(location, (None, None))[0]
    )
    batch["dropoff_zone"] = batch["DOLocationID"].map(
        lambda location: dropoff_lookup.get(location, (None, None))[1]
    )
    return batch.dropna(
        subset=["pickup_borough", "pickup_zone", "dropoff_borough", "dropoff_zone"]
    )


def main():
    ray.init(address="auto", logging_level="ERROR")
    data_context = ray.data.DataContext.get_current()
    data_context.override_object_store_memory_limit_fraction = 1.0
    data_context.execution_options.resource_limits = (
        ExecutionResources(object_store_memory=OBJECT_STORE_BUDGET)
    )
    data_context.max_hash_shuffle_aggregators = MAX_SHUFFLE_AGGREGATORS
    start_time = perf_counter()

    trips = ray.data.read_csv(
        INPUT_TRIPS,
        override_num_blocks=64,
        read_options=CSV_READ_OPTIONS,
    )

    non_null_trips = trips.map_batches(
        remove_nulls,
        batch_format="pandas",
        batch_size=50_000,
        num_cpus=1,
    )

    deduplicated = (
        non_null_trips
        .repartition(128, keys=TRIP_COLUMNS)
        .map_batches(
            remove_duplicates,
            batch_format="pandas",
            batch_size=None,
        )
    )

    prepared = (
        deduplicated
        .map_batches(
            format_timestamps_and_filter,
            batch_format="pandas",
            batch_size=50_000,
            num_cpus=1,
        )
        .materialize()
    )

    udf_start = perf_counter()
    with_speed = (
        prepared
        .map_batches(
            add_average_speed,
            batch_format="pandas",
            batch_size=50_000,
            num_cpus=1,
        )
        .materialize()
    )
    udf_seconds = perf_counter() - udf_start

    zones = pd.read_csv(ZONE_LOOKUP, keep_default_na=False)
    pickup_lookup = {
        row.LocationID: (row.Borough, row.Zone)
        for row in zones.itertuples(index=False)
    }
    dropoff_lookup = pickup_lookup

    result = (
        with_speed
        .map_batches(
            add_zone_names,
            batch_format="pandas",
            fn_kwargs={
                "pickup_lookup": pickup_lookup,
                "dropoff_lookup": dropoff_lookup,
            },
            batch_size=50_000,
            num_cpus=1,
        )
        .select_columns([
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
        ])
    )

    result.write_parquet(OUTPUT_PATH, mode=SaveMode.OVERWRITE)

    total_seconds = perf_counter() - start_time
    print(f"Python UDF stage: {udf_seconds:.2f} seconds")
    print(f"Total pipeline: {total_seconds:.2f} seconds")

    ray.shutdown()


if __name__ == "__main__":
    main()
