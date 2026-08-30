# Keep the ETL fully local and quiet: disable Prefect Cloud telemetry/API
# logging before anything imports prefect (this file runs first as soon as
# any etl.* submodule is imported). No effect if you're already running
# with a real Prefect server/cloud configured elsewhere.
import os

os.environ.setdefault("PREFECT_CLIENT_ENABLE_ANONYMOUS_TELEMETRY", "false")
os.environ.setdefault("PREFECT_LOGGING_TO_API_ENABLED", "false")
os.environ.setdefault("PREFECT_SERVER_ANALYTICS_ENABLED", "false")
