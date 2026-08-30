"""Central configuration for the ETL package — reads .env once, exposes
everything else (DB URL, paths, cleaning thresholds) as module-level
constants so every task imports from one place instead of re-reading env
vars everywhere.
"""
import os
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "taxi_dw")
POSTGRES_USER = os.getenv("POSTGRES_USER", "taxi_admin")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "taxi_pass")

DATABASE_URL = (
    f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PASSWORD}"
    f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)

DATA_RAW_DIR = PROJECT_ROOT / "data" / "raw"

TAXI_MONTHS = [m.strip() for m in os.getenv("TAXI_MONTHS", "2023-01,2023-02").split(",") if m.strip()]

# Official NYC TLC taxi zone lookup — used to populate the real dim_location
# rows (Task 2's schema seeds only a single 'Unknown' fallback row).
ZONE_LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

# --- Cleaning thresholds (Task 3) ---
# These are judgment calls where the assessment brief leaves scope open;
# documented here (and in the README) so they're easy to defend in a demo.
MAX_TRIP_DISTANCE_MILES = 100      # beyond this, treat as bad GPS/meter data
MAX_TRIP_DURATION_MINUTES = 360    # 6 hours — anything longer is not a normal taxi trip
VALID_PAYMENT_TYPES = {1, 2, 3, 4, 5, 6}   # TLC data dictionary
VALID_VENDOR_IDS = {1, 2}                    # TLC data dictionary (2023-era)
