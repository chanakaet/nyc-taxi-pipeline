"""The wire format for taxi-trips-stream, and the handful of pure functions
around it — shared by the producer (which builds these) and the consumer
(which parses them), so the two can never quietly drift apart.
"""
import json
import math
from datetime import datetime, timezone
from typing import Any, Optional

# Columns read from the source parquet — same set Assignment 1's ETL reads,
# since this is the same underlying dataset.
RAW_COLUMNS = [
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "passenger_count", "trip_distance", "PULocationID", "DOLocationID",
    "payment_type", "fare_amount", "tip_amount", "total_amount",
]


def _clean_num(value: Any) -> Optional[float]:
    """NaN isn't valid JSON — pandas/pyarrow NaNs must become None."""
    if value is None:
        return None
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(f) else f


def row_to_event(row: dict, source_month: str, trip_seq: int) -> dict:
    """Builds one taxi-trips-stream event from a raw parquet row.

    `event_time` is the trip's real pickup timestamp — the field the
    consumer's sliding-window aggregation groups by. `produced_at` is the
    wall-clock time this message was actually sent, independent of
    event_time; the gap between the two is exactly what lets the consumer
    detect and handle out-of-order/late events.
    """
    pickup = row["tpep_pickup_datetime"]
    dropoff = row["tpep_dropoff_datetime"]
    return {
        "trip_id": f"{source_month}-{trip_seq}",
        "vendor_id": int(row["VendorID"]) if row.get("VendorID") == row.get("VendorID") else None,
        "event_time": pickup.isoformat() if hasattr(pickup, "isoformat") else str(pickup),
        "pickup_datetime": pickup.isoformat() if hasattr(pickup, "isoformat") else str(pickup),
        "dropoff_datetime": dropoff.isoformat() if hasattr(dropoff, "isoformat") else str(dropoff),
        "passenger_count": _clean_num(row.get("passenger_count")),
        "trip_distance": _clean_num(row.get("trip_distance")),
        "pu_location_id": _clean_num(row.get("PULocationID")),
        "do_location_id": _clean_num(row.get("DOLocationID")),
        "payment_type": _clean_num(row.get("payment_type")),
        "fare_amount": _clean_num(row.get("fare_amount")),
        "tip_amount": _clean_num(row.get("tip_amount")),
        "total_amount": _clean_num(row.get("total_amount")),
        "source_month": source_month,
        "produced_at": datetime.now(timezone.utc).isoformat(),
    }


def event_key(event: dict) -> bytes:
    """Kafka message key — pickup location, so all trips from the same zone
    land on the same partition (locality a consumer could exploit; also
    gives the topic real key-based distribution instead of round-robin).
    """
    loc = event.get("pu_location_id")
    return str(int(loc) if loc is not None else -1).encode("utf-8")


def serialize(event: dict) -> bytes:
    return json.dumps(event).encode("utf-8")


def deserialize(raw: bytes) -> dict:
    return json.loads(raw.decode("utf-8"))


def parse_event_time(event: dict) -> datetime:
    dt = datetime.fromisoformat(event["event_time"])
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
