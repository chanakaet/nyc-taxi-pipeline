"""The Prefect flow that ties Extract -> Clean -> Transform -> Load together.

One sub-pipeline per configured month, sharing a single zone-lookup load
(and the set of known location IDs it produces) across all of them.

Task 4 (Monitoring & Logging) lives mostly here: every stage's row counts
already stream to Prefect's console logger; this flow additionally writes a
structured (JSON) audit trail — pipeline start/end times, per-month row
counts and duration, and explicit error handling — to logs/etl_<run>.jsonl
via etl.logging_utils, and both this flow and every task below it carry a
Prefect on_failure hook (etl.alerts) that turns any failure into a durable,
easy-to-grep alert record instead of a silent one.
"""
import time
from datetime import datetime, timezone
from typing import List, Optional

from prefect import flow, get_run_logger
from sqlalchemy import text

from etl.alerts import alert_on_flow_failure
from etl.clean import clean_month
from etl.config import TAXI_MONTHS
from etl.db import get_engine
from etl.extract import extract_month
from etl.load import load_month
from etl.logging_utils import current_log_file, get_logger
from etl.transform import load_zone_lookup, transform_month


@flow(name="taxi-batch-etl", log_prints=True, on_failure=[alert_on_flow_failure])
def taxi_etl_pipeline(months: Optional[List[str]] = None) -> dict:
    logger = get_run_logger()
    slog = get_logger(flow="taxi-batch-etl")

    months = months or TAXI_MONTHS
    pipeline_start = time.monotonic()
    started_at = datetime.now(timezone.utc).isoformat()

    slog.info("pipeline_start", months=months, started_at=started_at)
    logger.info(f"Starting taxi-batch-etl for months: {months}")
    logger.info(f"Structured audit log: {current_log_file()}")

    try:
        load_zone_lookup()

        engine = get_engine()
        with engine.connect() as conn:
            known_location_ids = {
                row[0] for row in conn.execute(text("SELECT location_id FROM dim_location"))
            }
        logger.info(f"{len(known_location_ids):,} known location IDs in dim_location")

        summary = {}
        for month in months:
            month_start = time.monotonic()
            try:
                raw_df = extract_month(month)
                clean_df = clean_month(raw_df, month)
                fact_df = transform_month(clean_df, month, known_location_ids)
                loaded = load_month(fact_df, month)
            except Exception as exc:
                # Explicit error handling: capture exactly which month and
                # which exception, before letting Prefect's own retry/failure
                # machinery (and the on_failure alert hooks above) take over.
                slog.error(
                    "month_failed",
                    month=month,
                    error_type=type(exc).__name__,
                    error=str(exc),
                    duration_seconds=round(time.monotonic() - month_start, 1),
                )
                raise

            month_result = {
                "extracted": len(raw_df),
                "cleaned": len(clean_df),
                "loaded": loaded,
            }
            summary[month] = month_result
            slog.info(
                "month_complete",
                month=month,
                duration_seconds=round(time.monotonic() - month_start, 1),
                **month_result,
            )

    except Exception as exc:
        slog.error(
            "pipeline_failed",
            error_type=type(exc).__name__,
            error=str(exc),
            duration_seconds=round(time.monotonic() - pipeline_start, 1),
        )
        raise

    duration = round(time.monotonic() - pipeline_start, 1)
    slog.info(
        "pipeline_complete",
        finished_at=datetime.now(timezone.utc).isoformat(),
        duration_seconds=duration,
        summary=summary,
    )
    logger.info(f"taxi-batch-etl complete in {duration}s: {summary}")
    return summary


if __name__ == "__main__":
    taxi_etl_pipeline()
