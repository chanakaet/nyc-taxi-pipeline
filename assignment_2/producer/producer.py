"""Assignment 2, Task 2 — Stream Producer.

Reads the already-downloaded NYC taxi parquet files and replays them into
the taxi-trips-stream Kafka topic at a configurable rate (10-50 events/sec
per the brief; default 30). Two things make this more than a for-loop
around Producer.produce():

1. **Backpressure.** confluent-kafka's local produce queue is bounded
   (queue.buffering.max.messages); produce() raises BufferError when it's
   full rather than blocking forever. That's caught below and handled by
   polling (which drives delivery-callback processing and drains the queue)
   and retrying — the producer slows itself down to match what the broker
   can actually absorb instead of either blocking silently or dropping
   messages.
2. **Realistic out-of-order events.** The source file is naturally in
   pickup-time order, which would never exercise the consumer's late-event
   handling. A small ShuffleBuffer holds back a configurable fraction of
   events by a few seconds/positions before sending, producing a realistic
   amount of jitter without reordering the whole stream.
"""
import logging
import random
import sys
import time
from pathlib import Path

import pandas as pd
from confluent_kafka import KafkaException, Producer
from prometheus_client import Counter, Gauge, start_http_server

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common.config import (  # noqa: E402
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    PRODUCER_MAX_EVENTS,
    PRODUCER_METRICS_PORT,
    PRODUCER_OUT_OF_ORDER_RATE,
    PRODUCER_RATE_EPS,
    PRODUCER_SHUFFLE_BUFFER_SIZE,
    SOURCE_PARQUET_DIR,
    STREAM_MONTHS,
)
from common.schemas import RAW_COLUMNS, event_key, row_to_event, serialize  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] producer: %(message)s")
logger = logging.getLogger("producer")

# --- Prometheus metrics (Task 4) ---
EVENTS_PRODUCED = Counter("taxi_producer_events_total", "Events successfully produced to Kafka")
PRODUCE_ERRORS = Counter("taxi_producer_errors_total", "Events that failed to produce (after retries)")
BACKPRESSURE_RETRIES = Counter("taxi_producer_backpressure_retries_total", "Times produce() had to wait on a full local queue")
CURRENT_RATE = Gauge("taxi_producer_target_rate_eps", "Configured target events/second")


class _MaxEventsReached(Exception):
    """Internal control-flow signal for PRODUCER_MAX_EVENTS — not an error."""


class ShuffleBuffer:
    """Delays a `hold_rate` fraction of events until the buffer fills up,
    then releases everything currently held in shuffled order — simulates
    realistic late/out-of-order arrival (a delayed GPS ping, a retried send)
    without reordering the whole stream. Every event that goes in eventually
    comes out via push() or the final drain().
    """

    def __init__(self, size: int, hold_rate: float):
        self.size = max(1, size)
        self.hold_rate = hold_rate
        self._buffer: list = []

    def push(self, item) -> list:
        """Returns the list of items now ready to send (usually just
        `[item]`, occasionally `[]` while it's being held, occasionally a
        shuffled batch once the buffer fills)."""
        if random.random() >= self.hold_rate:
            return [item]

        self._buffer.append(item)
        if len(self._buffer) < self.size:
            return []

        random.shuffle(self._buffer)
        ready, self._buffer = self._buffer, []
        return ready

    def drain(self) -> list:
        """Flushes anything still held — call once at the end of the stream."""
        ready, self._buffer = self._buffer, []
        return ready


def _delivery_callback(err, msg):
    if err is not None:
        PRODUCE_ERRORS.inc()
        logger.error(f"delivery failed: {err} (topic={msg.topic()}, key={msg.key()})")
    else:
        EVENTS_PRODUCED.inc()


def _iter_month_rows(month: str):
    path = SOURCE_PARQUET_DIR / f"yellow_tripdata_{month}.parquet"
    if not path.exists():
        raise FileNotFoundError(
            f"{path} not found. This producer reuses Assignment 1's downloaded data — "
            f"run 'make download' in assignment_1/ first, or point SOURCE_PARQUET_DIR at your own files."
        )
    df = pd.read_parquet(path)
    for col in RAW_COLUMNS:
        if col not in df.columns:
            df[col] = pd.NA
    df["tpep_pickup_datetime"] = pd.to_datetime(df["tpep_pickup_datetime"], errors="coerce")
    df["tpep_dropoff_datetime"] = pd.to_datetime(df["tpep_dropoff_datetime"], errors="coerce")
    df = df.dropna(subset=["tpep_pickup_datetime", "tpep_dropoff_datetime"])
    # The raw TLC export is NOT time-ordered (spot-checked: the first 2,000
    # rows of the real January 2023 file span a full ~23 hours of pickup
    # times, not a tight cluster) — it's a bulk export, not a chronological
    # log. Sorting here is what makes "replay this as a live stream" mean
    # anything: it's the producer's job to turn a historical dump into
    # something that arrives in roughly real-time order, with ShuffleBuffer
    # below then adding a small, *controlled* amount of jitter on top —
    # rather than replaying the export's own incidental disorder, which
    # would swamp any watermark the consumer could reasonably use.
    df = df.sort_values("tpep_pickup_datetime", kind="stable")
    logger.info(f"[{month}] streaming {len(df):,} rows from {path.name} (sorted by pickup time)")
    # itertuples(), not to_dict("records") — at ~3M rows the latter alone
    # takes ~40s of dead time before the first event is even sent; itertuples
    # is both far faster and lazy, so the stream can start immediately.
    columns = df.columns
    for i, values in enumerate(df.itertuples(index=False, name=None)):
        row = dict(zip(columns, values))
        yield row_to_event(row, month, i)


def run(months=None, rate_eps=None, max_events=None):
    months = months or STREAM_MONTHS
    rate_eps = rate_eps or PRODUCER_RATE_EPS
    max_events = PRODUCER_MAX_EVENTS if max_events is None else max_events
    interval = 1.0 / rate_eps

    start_http_server(PRODUCER_METRICS_PORT)
    logger.info(f"Prometheus metrics on :{PRODUCER_METRICS_PORT}/metrics")
    CURRENT_RATE.set(rate_eps)

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "queue.buffering.max.messages": 100_000,
        "linger.ms": 20,
        "compression.type": "snappy",
    })

    shuffler = ShuffleBuffer(PRODUCER_SHUFFLE_BUFFER_SIZE, PRODUCER_OUT_OF_ORDER_RATE)
    sent = 0
    started = time.monotonic()

    def _send(event: dict):
        nonlocal sent
        payload = serialize(event)
        key = event_key(event)
        while True:
            try:
                producer.produce(KAFKA_TOPIC, value=payload, key=key, callback=_delivery_callback)
                break
            except BufferError:
                # Local queue is full — the broker/network can't keep up.
                # Poll to process outstanding deliveries (which frees queue
                # slots) instead of dropping the message or blocking forever.
                BACKPRESSURE_RETRIES.inc()
                producer.poll(0.1)
        producer.poll(0)
        sent += 1
        if sent % 500 == 0:
            elapsed = time.monotonic() - started
            logger.info(f"sent {sent:,} events ({sent / elapsed:.1f} eps actual)")

    try:
        for month in months:
            for event in _iter_month_rows(month):
                for ready in shuffler.push(event):
                    _send(ready)
                    time.sleep(interval)
                if max_events and sent >= max_events:
                    logger.info(f"reached PRODUCER_MAX_EVENTS={max_events}, stopping")
                    raise _MaxEventsReached
        for ready in shuffler.drain():
            _send(ready)
            time.sleep(interval)
    except _MaxEventsReached:
        for ready in shuffler.drain():
            _send(ready)
            time.sleep(interval)
    except KafkaException as exc:
        logger.error(f"producer failed: {exc}")
        raise
    finally:
        logger.info("flushing remaining messages...")
        producer.flush(30)
        elapsed = time.monotonic() - started
        logger.info(f"done: {sent:,} events sent in {elapsed:.1f}s ({sent / elapsed:.1f} eps average)")


if __name__ == "__main__":
    run()
