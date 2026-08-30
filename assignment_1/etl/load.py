"""Task 3, stage 4: Load."""
from prefect import get_run_logger, task
from sqlalchemy import text

from etl.alerts import alert_on_task_failure
from etl.db import copy_dataframe, get_engine
from etl.transform import FACT_COLUMNS


@task(name="load-month", retries=1, on_failure=[alert_on_task_failure])
def load_month(df, month: str) -> int:
    """Loads df into fact_taxi_trips. Deletes any existing rows for this
    source_month first, so re-running the flow for a month you've already
    loaded replaces that month's data instead of duplicating it.
    """
    logger = get_run_logger()

    engine = get_engine()
    with engine.begin() as conn:
        deleted = conn.execute(
            text("DELETE FROM fact_taxi_trips WHERE source_month = :month"),
            {"month": month},
        ).rowcount
    if deleted:
        logger.info(f"[{month}] removed {deleted:,} existing rows for this month before reloading")

    n = copy_dataframe(df, "fact_taxi_trips", FACT_COLUMNS, logger=logger)
    logger.info(f"[{month}] loaded {n:,} rows into fact_taxi_trips")
    return n
