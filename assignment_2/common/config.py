"""Central configuration for both the producer (Task 2) and consumer (Task 3)
— one place, read once, same pattern Assignment 1's etl/config.py used.
"""
import os
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

# --- Kafka ---
# Host processes (this producer/consumer, run from your Mac's own venv, not
# from inside a container) talk to the PLAINTEXT_HOST listener.
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", f"localhost:{os.getenv('KAFKA_PORT', '9094')}")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "taxi-trips-stream")
KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "taxi-stream-consumer")

# --- Postgres (Assignment 2's own container — separate from Assignment 1's) ---
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5544")
POSTGRES_DB = os.getenv("POSTGRES_DB", "taxi_stream")
POSTGRES_USER = os.getenv("POSTGRES_USER", "taxi_admin")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "taxi_pass")

DATABASE_URL = (
    f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PASSWORD}"
    f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)

# --- Producer (Task 2) ---
SOURCE_PARQUET_DIR = (PROJECT_ROOT / os.getenv("SOURCE_PARQUET_DIR", "../assignment_1/data/raw")).resolve()
STREAM_MONTHS = [m.strip() for m in os.getenv("STREAM_MONTHS", "2023-01").split(",") if m.strip()]
PRODUCER_RATE_EPS = float(os.getenv("PRODUCER_RATE_EPS", "30"))  # events/second — brief asks for 10-50
PRODUCER_METRICS_PORT = int(os.getenv("PRODUCER_METRICS_PORT", "8001"))
# A full month at 10-50 eps is a 17-70 hour stream (3M rows / ~30 eps) — the
# point of a streaming demo is to watch the pipeline work, not to wait for it
# to finish. Unset (the default) streams every row; set this to a few
# thousand for a fast, complete demo run instead of Ctrl-C'ing an open-ended one.
_max_events = os.getenv("PRODUCER_MAX_EVENTS", "").strip()
PRODUCER_MAX_EVENTS = int(_max_events) if _max_events else None

# Out-of-order injection: the source parquet is naturally in pickup-time
# order, which would never exercise the consumer's late-event handling.
# Holding a small fraction of events back in a shuffle buffer produces a
# realistic amount of jitter (a late GPS ping, a delayed producer retry)
# without reordering the *whole* stream — see producer.py's ShuffleBuffer.
PRODUCER_OUT_OF_ORDER_RATE = float(os.getenv("PRODUCER_OUT_OF_ORDER_RATE", "0.05"))  # ~5% of events
PRODUCER_SHUFFLE_BUFFER_SIZE = int(os.getenv("PRODUCER_SHUFFLE_BUFFER_SIZE", "25"))

# --- Consumer / windowing (Task 3) ---
WINDOW_SIZE_SECONDS = int(os.getenv("WINDOW_SIZE_SECONDS", "300"))     # each window covers 5 minutes...
SLIDE_INTERVAL_SECONDS = int(os.getenv("SLIDE_INTERVAL_SECONDS", "60"))  # ...and a new one starts every 1 minute (sliding/hopping, not tumbling)
WATERMARK_SECONDS = int(os.getenv("WATERMARK_SECONDS", "60"))        # how late an event may arrive and still count
CONSUMER_METRICS_PORT = int(os.getenv("CONSUMER_METRICS_PORT", "8000"))
CONSUMER_FLUSH_INTERVAL_SECONDS = int(os.getenv("CONSUMER_FLUSH_INTERVAL_SECONDS", "5"))
