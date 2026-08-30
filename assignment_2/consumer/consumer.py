"""Assignment 2, Task 3 — Stream Ingestion, Processing & Modeling.

Consumes taxi-trips-stream, writes every raw event to raw_trip_events, and
maintains the sliding-window aggregates from consumer.windowing, upserting
them into trip_window_aggregates as windows close (and re-upserting them if
a late event later corrects one). See windowing.py's docstring for how the
out-of-order handling actually works.

Delivery semantics: manual offset commits, committed only after a batch's
Postgres writes succeed — so a crash mid-batch re-consumes and re-writes
those messages rather than losing them (at-least-once). Both tables are
built to make that safe: raw_trip_events dedupes on trip_id, and window
aggregates are idempotent full-replace upserts, not increments.
"""
import logging
import sys
import time
from pathlib import Path

from confluent_kafka import Consumer, KafkaException
from prometheus_client import Counter, Gauge, start_http_server
from sqlalchemy import text

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common.config import (  # noqa: E402
    CONSUMER_FLUSH_INTERVAL_SECONDS,
    CONSUMER_METRICS_PORT,
    DATABASE_URL,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_CONSUMER_GROUP,
    KAFKA_TOPIC,
    SLIDE_INTERVAL_SECONDS,
    WATERMARK_SECONDS,
    WINDOW_SIZE_SECONDS,
)
from common.schemas import deserialize, parse_event_time  # noqa: E402
from consumer.windowing import SlidingWindowAggregator  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] consumer: %(message)s")
logger = logging.getLogger("consumer")

# --- Prometheus metrics (Task 4) ---
EVENTS_CONSUMED = Counter("taxi_consumer_events_total", "Raw events consumed from Kafka")
EVENTS_WRITTEN = Counter("taxi_consumer_raw_writes_total", "Raw events written to Postgres")
DESERIALIZE_ERRORS = Counter("taxi_consumer_deserialize_errors_total", "Messages that failed to parse")
WINDOWS_FLUSHED = Counter("taxi_consumer_windows_flushed_total", "Window aggregate upserts written")
LATE_EVENTS_MERGED = Counter("taxi_consumer_late_events_merged_total", "Events that corrected an already-flushed window")
EVENTS_TOO_LATE = Counter("taxi_consumer_events_dropped_too_late_total", "Events older than every tracked window — dropped")
ACTIVE_WINDOWS = Gauge("taxi_consumer_active_windows", "Windows currently held in memory")
CONSUMER_LAG = Gauge("taxi_consumer_lag_messages", "Sum of (high watermark - committed offset) across all assigned partitions")


def _report_lag(consumer: Consumer) -> None:
    """Sums (high watermark - current position) across assigned partitions
    — the standard consumer-lag definition Task 4 asks Grafana to plot.
    """
    try:
        partitions = consumer.assignment()
        if not partitions:
            return
        total_lag = 0
        for tp in partitions:
            low, high = consumer.get_watermark_offsets(tp, cached=True)
            position = consumer.position([tp])[0].offset
            if position < 0:  # no committed/consumed offset yet
                position = low
            total_lag += max(0, high - position)
        CONSUMER_LAG.set(total_lag)
    except KafkaException as exc:
        logger.warning(f"could not compute consumer lag: {exc}")


def _insert_raw_events(conn, events: list) -> int:
    if not events:
        return 0
    stmt = text("""
        INSERT INTO raw_trip_events
            (trip_id, vendor_id, event_time, pickup_datetime, dropoff_datetime,
             passenger_count, trip_distance, pu_location_id, do_location_id,
             payment_type, fare_amount, tip_amount, total_amount, source_month, produced_at)
        VALUES
            (:trip_id, :vendor_id, :event_time, :pickup_datetime, :dropoff_datetime,
             :passenger_count, :trip_distance, :pu_location_id, :do_location_id,
             :payment_type, :fare_amount, :tip_amount, :total_amount, :source_month, :produced_at)
        ON CONFLICT (trip_id) DO NOTHING
    """)
    conn.execute(stmt, events)
    return len(events)


def _upsert_windows(conn, rows: list) -> int:
    if not rows:
        return 0
    stmt = text("""
        INSERT INTO trip_window_aggregates
            (window_start, window_end, trip_count, total_revenue, total_distance,
             avg_fare, avg_distance, late_events_merged, last_updated_at)
        VALUES
            (:window_start, :window_end, :trip_count, :total_revenue, :total_distance,
             :avg_fare, :avg_distance, :late_events_merged, now())
        ON CONFLICT (window_start, window_end) DO UPDATE SET
            trip_count         = EXCLUDED.trip_count,
            total_revenue       = EXCLUDED.total_revenue,
            total_distance       = EXCLUDED.total_distance,
            avg_fare              = EXCLUDED.avg_fare,
            avg_distance            = EXCLUDED.avg_distance,
            late_events_merged        = EXCLUDED.late_events_merged,
            last_updated_at             = now()
    """)
    conn.execute(stmt, rows)
    return len(rows)


def run():
    from sqlalchemy import create_engine
    engine = create_engine(DATABASE_URL)

    start_http_server(CONSUMER_METRICS_PORT)
    logger.info(f"Prometheus metrics on :{CONSUMER_METRICS_PORT}/metrics")

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": KAFKA_CONSUMER_GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([KAFKA_TOPIC])
    logger.info(f"Subscribed to '{KAFKA_TOPIC}' as group '{KAFKA_CONSUMER_GROUP}'")

    aggregator = SlidingWindowAggregator(
        window_size_seconds=WINDOW_SIZE_SECONDS,
        slide_interval_seconds=SLIDE_INTERVAL_SECONDS,
        watermark_seconds=WATERMARK_SECONDS,
    )

    pending_raw_events: list = []
    last_flush = time.monotonic()
    last_late_merges_seen = 0

    def _flush(conn):
        nonlocal pending_raw_events, last_flush, last_late_merges_seen

        n_raw = _insert_raw_events(conn, pending_raw_events)
        EVENTS_WRITTEN.inc(n_raw)
        pending_raw_events = []

        ready = aggregator.ready_to_flush()
        rows = []
        for key, stats in ready:
            window_start, window_end = key
            rows.append({
                "window_start": window_start,
                "window_end": window_end,
                "trip_count": stats.trip_count,
                "total_revenue": round(stats.total_revenue, 2),
                "total_distance": round(stats.total_distance, 2),
                "avg_fare": stats.avg_fare,
                "avg_distance": stats.avg_distance,
                "late_events_merged": stats.late_events_merged,
            })
            aggregator.mark_flushed(key)
        n_windows = _upsert_windows(conn, rows)
        WINDOWS_FLUSHED.inc(n_windows)

        # aggregator.late_merges_total is cumulative since the aggregator was
        # created; report only what's new since the last flush.
        LATE_EVENTS_MERGED.inc(aggregator.late_merges_total - last_late_merges_seen)
        last_late_merges_seen = aggregator.late_merges_total

        evicted = aggregator.evict_stale()
        ACTIVE_WINDOWS.set(aggregator.active_window_count)

        consumer.commit(asynchronous=False)
        last_flush = time.monotonic()
        if n_raw or n_windows:
            logger.info(
                f"flushed {n_raw} raw events, {n_windows} window upserts "
                f"({aggregator.active_window_count} active windows, {evicted} evicted), offsets committed"
            )

    try:
        with engine.begin() as conn:
            pass  # fail fast if Postgres isn't reachable, before consuming anything

        while True:
            msg = consumer.poll(timeout=1.0)
            _report_lag(consumer)

            if msg is not None:
                if msg.error():
                    logger.error(f"Kafka error: {msg.error()}")
                else:
                    try:
                        event = deserialize(msg.value())
                        event_time = parse_event_time(event)
                    except (ValueError, KeyError) as exc:
                        DESERIALIZE_ERRORS.inc()
                        logger.error(f"failed to parse message at offset {msg.offset()}: {exc}")
                    else:
                        EVENTS_CONSUMED.inc()
                        pending_raw_events.append({
                            "trip_id": event["trip_id"],
                            "vendor_id": event.get("vendor_id"),
                            "event_time": event_time,
                            "pickup_datetime": event["pickup_datetime"],
                            "dropoff_datetime": event["dropoff_datetime"],
                            "passenger_count": event.get("passenger_count"),
                            "trip_distance": event.get("trip_distance"),
                            "pu_location_id": event.get("pu_location_id"),
                            "do_location_id": event.get("do_location_id"),
                            "payment_type": event.get("payment_type"),
                            "fare_amount": event.get("fare_amount"),
                            "tip_amount": event.get("tip_amount"),
                            "total_amount": event.get("total_amount"),
                            "source_month": event.get("source_month"),
                            "produced_at": event["produced_at"],
                        })
                        too_late = aggregator.add_event(
                            event_time,
                            fare_total=event.get("total_amount") or 0.0,
                            distance=event.get("trip_distance") or 0.0,
                        )
                        if too_late:
                            EVENTS_TOO_LATE.inc()

            if time.monotonic() - last_flush >= CONSUMER_FLUSH_INTERVAL_SECONDS:
                with engine.begin() as conn:
                    _flush(conn)

    except KeyboardInterrupt:
        logger.info("shutting down (Ctrl-C)...")
    finally:
        if pending_raw_events or aggregator.ready_to_flush():
            with engine.begin() as conn:
                _flush(conn)
        consumer.close()
        logger.info("consumer closed cleanly")


if __name__ == "__main__":
    run()
