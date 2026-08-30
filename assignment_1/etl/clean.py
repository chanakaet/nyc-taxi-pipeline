"""Task 3, stage 2: Clean.

Drops structurally invalid rows (bad timestamps, impossible durations/
distances, negative money) and computes trip_duration_minutes. Every drop
is counted and logged by reason, both for the demo and for Task 4's row-count
metrics.
"""
import pandas as pd
from prefect import get_run_logger, task

from etl.alerts import alert_on_task_failure

from etl.config import MAX_TRIP_DISTANCE_MILES, MAX_TRIP_DURATION_MINUTES


@task(name="clean-month", on_failure=[alert_on_task_failure])
def clean_month(df: pd.DataFrame, month: str) -> pd.DataFrame:
    logger = get_run_logger()
    start_count = len(df)
    drop_counts: dict = {}

    def apply_filter(mask: pd.Series, reason: str) -> None:
        nonlocal df
        n_dropped = int((~mask).sum())
        if n_dropped:
            drop_counts[reason] = drop_counts.get(reason, 0) + n_dropped
        df = df[mask]

    df["tpep_pickup_datetime"] = pd.to_datetime(df["tpep_pickup_datetime"], errors="coerce")
    df["tpep_dropoff_datetime"] = pd.to_datetime(df["tpep_dropoff_datetime"], errors="coerce")
    apply_filter(
        df["tpep_pickup_datetime"].notna() & df["tpep_dropoff_datetime"].notna(),
        "missing_datetime",
    )

    df["trip_duration_minutes"] = (
        df["tpep_dropoff_datetime"] - df["tpep_pickup_datetime"]
    ).dt.total_seconds() / 60
    apply_filter(
        df["trip_duration_minutes"].between(0, MAX_TRIP_DURATION_MINUTES, inclusive="right"),
        "invalid_duration",
    )

    df["trip_distance"] = pd.to_numeric(df["trip_distance"], errors="coerce")
    apply_filter(
        df["trip_distance"].between(0, MAX_TRIP_DISTANCE_MILES, inclusive="both"),
        "invalid_distance",
    )

    df["fare_amount"] = pd.to_numeric(df["fare_amount"], errors="coerce")
    df["total_amount"] = pd.to_numeric(df["total_amount"], errors="coerce")
    apply_filter(df["fare_amount"] >= 0, "invalid_fare")
    apply_filter(df["total_amount"] >= 0, "invalid_total")

    apply_filter(
        df["PULocationID"].notna() & df["DOLocationID"].notna(),
        "missing_location",
    )

    before_dupes = len(df)
    df = df.drop_duplicates()
    if before_dupes != len(df):
        drop_counts["duplicate_row"] = before_dupes - len(df)

    kept = len(df)
    dropped = start_count - kept
    pct = (dropped / start_count) if start_count else 0
    logger.info(f"[{month}] cleaned {start_count:,} -> {kept:,} rows ({dropped:,} dropped, {pct:.1%})")
    for reason, n in sorted(drop_counts.items(), key=lambda kv: -kv[1]):
        logger.info(f"[{month}]   - {reason}: {n:,}")

    return df.reset_index(drop=True)
