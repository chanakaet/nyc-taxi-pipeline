"""Task 3, stage 3: Transform (+ the zone-lookup dimension load).

Maps cleaned columns onto the star schema's fact table shape: real
timestamps become dim_datetime surrogate keys, and any location/payment/
vendor code that isn't a recognized dimension row gets clamped to that
dimension's "Unknown" fallback rather than failing the load.
"""
import io

import pandas as pd
import requests
from prefect import get_run_logger, task

from etl.alerts import alert_on_task_failure
from etl.config import VALID_PAYMENT_TYPES, VALID_VENDOR_IDS, ZONE_LOOKUP_URL
from etl.db import upsert_dataframe

FACT_COLUMNS = [
    "pickup_datetime_id", "dropoff_datetime_id", "pickup_datetime", "dropoff_datetime",
    "pickup_location_id", "dropoff_location_id", "payment_type_id", "vendor_id",
    "passenger_count", "trip_distance", "trip_duration_minutes",
    "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "congestion_surcharge", "airport_fee", "total_amount",
    "rate_code_id", "store_and_fwd_flag", "source_month",
]


def _datetime_id(series: pd.Series) -> pd.Series:
    """Matches dim_datetime's surrogate key: YYYYMMDDHH as an integer."""
    return (
        series.dt.year * 1_000_000
        + series.dt.month * 10_000
        + series.dt.day * 100
        + series.dt.hour
    ).astype("int64")


@task(name="load-zone-lookup", retries=2, retry_delay_seconds=10, on_failure=[alert_on_task_failure])
def load_zone_lookup() -> int:
    """Downloads the official TLC taxi zone lookup and upserts it into
    dim_location. Idempotent — safe to run at the start of every flow.
    """
    logger = get_run_logger()
    resp = requests.get(ZONE_LOOKUP_URL, timeout=30)
    resp.raise_for_status()

    zones = pd.read_csv(io.StringIO(resp.text))
    zones = zones.rename(columns={
        "LocationID": "location_id",
        "Borough": "borough",
        "Zone": "zone",
        "service_zone": "service_zone",
    })[["location_id", "borough", "zone", "service_zone"]]
    zones = zones.dropna(subset=["location_id"])
    zones["zone"] = zones["zone"].fillna("Unknown")
    zones["service_zone"] = zones["service_zone"].fillna("Unknown")

    n = upsert_dataframe(zones, "dim_location", conflict_columns=["location_id"])
    logger.info(f"dim_location: upserted {n:,} zones from the TLC lookup")
    return n


@task(name="transform-month", on_failure=[alert_on_task_failure])
def transform_month(df: pd.DataFrame, month: str, known_location_ids: set) -> pd.DataFrame:
    logger = get_run_logger()

    out = pd.DataFrame(index=df.index)
    out["pickup_datetime"] = df["tpep_pickup_datetime"]
    out["dropoff_datetime"] = df["tpep_dropoff_datetime"]
    out["pickup_datetime_id"] = _datetime_id(df["tpep_pickup_datetime"])
    out["dropoff_datetime_id"] = _datetime_id(df["tpep_dropoff_datetime"])

    pu = df["PULocationID"].astype("Int64")
    do = df["DOLocationID"].astype("Int64")
    out["pickup_location_id"] = pu.where(pu.isin(known_location_ids), -1)
    out["dropoff_location_id"] = do.where(do.isin(known_location_ids), -1)

    payment_type = pd.to_numeric(df["payment_type"], errors="coerce").astype("Int64")
    out["payment_type_id"] = payment_type.where(payment_type.isin(VALID_PAYMENT_TYPES), 5)  # 5 = Unknown

    vendor = pd.to_numeric(df["VendorID"], errors="coerce").astype("Int64")
    out["vendor_id"] = vendor.where(vendor.isin(VALID_VENDOR_IDS), -1)  # -1 = Unknown

    out["passenger_count"] = pd.to_numeric(df["passenger_count"], errors="coerce").astype("Int64")
    out["trip_distance"] = df["trip_distance"]
    out["trip_duration_minutes"] = df["trip_duration_minutes"]

    money_columns = [
        "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
        "improvement_surcharge", "congestion_surcharge", "airport_fee", "total_amount",
    ]
    for col in money_columns:
        out[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)

    out["rate_code_id"] = pd.to_numeric(df["RatecodeID"], errors="coerce").astype("Int64")
    out["store_and_fwd_flag"] = df["store_and_fwd_flag"].where(
        df["store_and_fwd_flag"].isin(["Y", "N"]), None
    )
    out["source_month"] = month

    n_unknown_location = int(
        ((out["pickup_location_id"] == -1) | (out["dropoff_location_id"] == -1)).sum()
    )
    if n_unknown_location:
        logger.info(f"[{month}] {n_unknown_location:,} rows had an unrecognized LocationID, mapped to Unknown")

    return out[FACT_COLUMNS]
