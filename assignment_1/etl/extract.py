"""Task 3, stage 1: Extract."""
import pandas as pd
from prefect import get_run_logger, task

from etl.alerts import alert_on_task_failure
from etl.config import DATA_RAW_DIR

# The columns we actually need. Different monthly files have added columns
# over the years (e.g. airport_fee), so we read what's there and backfill
# anything missing rather than hard-requiring every column.
RAW_COLUMNS = [
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "passenger_count", "trip_distance", "RatecodeID", "store_and_fwd_flag",
    "PULocationID", "DOLocationID", "payment_type",
    "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "congestion_surcharge", "airport_fee", "total_amount",
]


@task(name="extract-month", retries=2, retry_delay_seconds=10, on_failure=[alert_on_task_failure])
def extract_month(month: str) -> pd.DataFrame:
    """Reads data/raw/yellow_tripdata_<month>.parquet into a DataFrame."""
    logger = get_run_logger()
    path = DATA_RAW_DIR / f"yellow_tripdata_{month}.parquet"
    if not path.exists():
        raise FileNotFoundError(
            f"{path} not found — run 'make download' first (check TAXI_MONTHS in .env includes {month})"
        )

    df = pd.read_parquet(path)
    for col in RAW_COLUMNS:
        if col not in df.columns:
            df[col] = pd.NA
    df = df[RAW_COLUMNS].copy()
    df["source_month"] = month

    logger.info(f"[{month}] extracted {len(df):,} raw rows from {path.name}")
    return df
