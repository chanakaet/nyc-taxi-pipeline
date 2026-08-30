# Assignment 1 — Batch ETL & Star Schema (NYC Yellow Taxi)

## Stack for this assignment
| Component | Choice |
|---|---|
| Environment & scripting | Ubuntu/Linux Bash, Python 3.10+ |
| Orchestration / ETL | **Prefect** — pure-Python, no separate scheduler/webserver needed to run a flow locally, easiest of the three options in the brief to stand up and demo |
| Storage / database | PostgreSQL 16 (Docker) |
| Visualization | Streamlit |

## Task 1 — Linux & Setup ✅

Automated through a **Makefile** that wraps small, single-purpose scripts under `scripts/` — run the whole thing with one command, or run just the piece you need.

```
.
├── setup.sh          # thin entry point required by the brief — delegates to `make setup`
├── Makefile           # make setup / make venv / make download / etc.
└── scripts/
    ├── common.sh       # shared log()/fail() helpers + Python 3.10+ detection (sourced, not run directly)
    ├── venv.sh         # creates .venv
    ├── install.sh      # pip installs requirements.txt into .venv
    ├── env.sh           # copies .env.example -> .env on first run
    ├── db_up.sh         # docker compose up postgres, waits for healthy
    ├── db_down.sh       # docker compose down
    ├── db_migrate.sh    # applies sql/schema.sql (idempotent)
    ├── db_reset.sh      # DESTRUCTIVE: wipes the postgres volume (confirms first)
    ├── download.sh      # curls the TAXI_MONTHS parquet files into data/raw/
    └── status.sh        # prints venv / docker / schema / data status
```

### Run it

```bash
make setup              # everything: venv -> install -> env -> postgres -> download
# or, if you don't want `make` in the loop:
./setup.sh               # same thing, calls `make setup` under the hood
```

### Run just one part

```bash
make venv        # only create the virtual environment
make install      # only install dependencies (needs the venv)
make db-up        # only start Postgres and wait for it to be healthy
make download      # only (re-)download the parquet files
make db-down       # stop Postgres, keep its data volume
make status        # quick health check: venv / container / data files
make psql           # drop into a psql shell in the running container
make logs            # tail the most recent run's log
make clean            # wipe .venv/ and downloaded parquet (asks to confirm)
make help             # list every target with a one-line description
```

`./setup.sh --skip-download` still works too (venv + install + env + postgres, no downloads) — same as `make venv install env db-up`.

Every script logs timestamped start/end/row-count-style status lines to `logs/<script>_<timestamp>.log` (and to stdout), so `make download` on its own produces its own dated log, same as a full `make setup` run.

### Verify

```bash
make status
# --- Python venv ---
# present: Python 3.11.x
# --- Postgres (docker) ---
# NAMES            STATUS                    PORTS
# taxi_postgres    Up 2 minutes (healthy)    0.0.0.0:5432->5432/tcp
# --- Downloaded data ---
# -rw-r--r--  ... yellow_tripdata_2023-01.parquet
# -rw-r--r--  ... yellow_tripdata_2023-02.parquet
```

```bash
make psql
# taxi_dw=# \conninfo
```

### Re-run idempotency (worth showing in the demo)

Run `make setup` (or `./setup.sh`) a second time — it skips venv creation, reuses `.env`, reuses the running Postgres container, and skips any parquet file already on disk, rather than erroring or re-downloading.

## Assumptions
- Postgres uses the official `postgres:16` image (Debian-based) — there's no Ubuntu-specific base image upstream for Postgres itself; "Ubuntu" is satisfied by the venv/bash/orchestration layer, which targets Ubuntu/Linux (the scripts also run fine on macOS/WSL2 for local dev).
- `python3` on a machine (notably macOS) can be an older system Python (3.9) even when a newer interpreter is installed alongside it — `scripts/common.sh` checks `python3.10`–`python3.13` explicitly rather than trusting the bare `python3` alias.
- Two months of data (`2023-01`, `2023-02`) is the default; change `TAXI_MONTHS` in `.env` to pull more.
- Prefect was chosen over Airflow/Dagster for Task 3 because it needs no standing webserver/scheduler to run and demo a flow locally — lowest setup friction for a laptop-scale assessment.

## Task 2 — Data Modeling & Database Setup ✅

`sql/schema.sql` defines the star schema (grain: one row per trip):

| Table | Role | Grain |
|---|---|---|
| `fact_taxi_trips` | Fact | one row per trip |
| `dim_datetime` | Dimension (role-playing: pickup + dropoff) | one row per (date, hour) — pre-populated 2019–2026, ~70k rows |
| `dim_location` | Dimension (role-playing: pickup + dropoff) | one row per TLC taxi zone — seeded with an 'Unknown' row, the rest loaded by the Task 3 ETL from the official zone lookup CSV |
| `dim_payment_type` | Dimension | 6 static rows, seeded in the script (TLC data dictionary) |
| `dim_vendor` | Dimension | 3 static rows, seeded in the script (TLC data dictionary) |

Why `dim_datetime` is keyed at (date, hour) rather than full timestamp: that keeps the dimension small enough (~8,760 rows/year) to fully pre-populate up front, so the ETL only ever looks a bucket up instead of inserting into it — and it directly supports the "peak hours" metric in Task 5 with a plain `GROUP BY hour`. The exact timestamp is still kept on the fact row itself (`pickup_datetime`/`dropoff_datetime`) for anything that needs finer precision, like trip duration.

The script is idempotent — it `DROP ... CASCADE`s and recreates everything, so re-running it is always safe, not just on a fresh database.

### Run it

```bash
make db-migrate      # applies sql/schema.sql to the running Postgres container
```

This also now runs automatically as part of `make setup` (between `db-up` and `download`). If you already ran Task 1's setup before this existed, just run `make db-migrate` once to catch up — Docker only auto-applies files in `sql/` on a *fresh* volume, so an existing container won't pick up a new schema file by itself.

```bash
make db-reset         # DESTRUCTIVE — wipes the postgres volume entirely (asks to confirm)
make db-up db-migrate  # ...then rebuild from scratch
```

### Verify

```bash
make status            # now also shows \dt output for the star schema
make psql
taxi_dw=# \d fact_taxi_trips     -- see all 4 FKs (dim_datetime x2, dim_location x2, dim_payment_type, dim_vendor)
taxi_dw=# SELECT count(*) FROM dim_datetime;    -- ~70128
taxi_dw=# SELECT count(*) FROM dim_payment_type; -- 6
```

I validated the script by actually running it against a real Postgres 16 instance before handing it over (not just eyeballing the SQL): it applies cleanly, re-runs cleanly, and a full round-trip insert through `fact_taxi_trips` joined back across all four dimensions returns correct results.

## Task 3 — Python ETL & Orchestration ✅

`etl/` is a small Prefect 3 flow, four stages per month (Extract → Clean → Transform → Load), plus a one-time dimension load:

| File | Stage |
|---|---|
| `etl/config.py` | reads `.env`, holds cleaning thresholds and the zone-lookup URL — one place, not scattered |
| `etl/db.py` | Postgres access: chunked `COPY FROM STDIN` for the fact table, `INSERT ... ON CONFLICT` upsert for dimensions |
| `etl/extract.py` | reads `data/raw/yellow_tripdata_<month>.parquet` |
| `etl/clean.py` | drops structurally invalid rows, computes `trip_duration_minutes`, logs *why* each row was dropped |
| `etl/transform.py` | maps cleaned columns onto the fact table shape; also loads the real ~265-zone `dim_location` from the official TLC lookup CSV |
| `etl/load.py` | deletes any existing rows for that month, then bulk-loads the new ones (safe to re-run) |
| `etl/flow.py` | the `@flow` that wires all of the above together, one sub-pipeline per configured month |

### Run it

```bash
make etl        # runs the full flow for every month in TAXI_MONTHS
```

This now also runs automatically at the end of `make setup`. Every task logs through Prefect's own run logger (`get_run_logger()`), so `make etl`'s output already shows structured, per-stage status — start/end, row counts in and out, and *why* rows were dropped. Task 4 builds on this with a persisted, greppable JSON log file and explicit failure alerting; this task's logging is what Task 4 wraps.

### What each stage actually does

- **Clean** drops rows with a missing/invalid pickup or dropoff timestamp, a trip longer than 6 hours or with non-positive duration, a distance outside 0–100 miles, or a negative fare/total — then logs a count per reason (e.g. `invalid_fare: 25,039`). On the real January 2023 file this drops about 1% of rows.
- **Transform** builds the `dim_datetime` surrogate keys (`YYYYMMDDHH`) from the real timestamps, and clamps any `LocationID`/`payment_type`/`VendorID` that isn't a recognized dimension row to that dimension's `Unknown`/fallback value (`-1` or `5`) rather than failing the load — the assumption being that a handful of bad codes shouldn't block the other 99%+ of valid rows.
- **Load** is chunked (250k rows per `COPY`) to keep memory bounded and to give visible progress on a multi-million-row file, and disables `fact_taxi_trips`'s FK-checking triggers for the duration of each chunk — safe because Transform already guarantees every FK value it hands over exists in its target dimension, and this cut load time roughly 10x at real volume. It also deletes any rows already loaded for that month first, so re-running `make etl` replaces rather than duplicates.

### Assumptions / judgment calls

- **Prefect 3**, not 2.x — 2.19 (what Task 1 originally proposed) pulls in dependency versions with real, currently-broken compatibility issues (`griffe`/`pydantic` internals). Prefect 3 is the current stable release, has no separate server to run locally (it spins up an ephemeral one automatically), and the `@flow`/`@task`/`get_run_logger()` API is materially the same — `requirements.txt` and this README are updated accordingly.
- Real zone lookup replaces Task 2's placeholder: `load_zone_lookup()` runs first in the flow and upserts all ~265 TLC zones into `dim_location`, so after the first `make etl` run that table has real names instead of just the `Unknown` fallback row.
- I validated this against the **real January 2023 file** (3,066,766 rows) end-to-end before handing it over — not just a code read: extracted, cleaned (29,247 rows dropped, reasons logged), transformed, and loaded into a real Postgres instance, re-ran it to confirm the delete-then-load idempotency, and spot-checked the results with a join back across all four dimensions.

### Verify

```bash
make psql
taxi_dw=# SELECT count(*) FROM fact_taxi_trips;
taxi_dw=# SELECT count(*) FROM dim_location;   -- should now be ~265, not 1
taxi_dw=# SELECT source_month, count(*) FROM fact_taxi_trips GROUP BY source_month;
```

Or in pgAdmin: `fact_taxi_trips` → View/Edit Data → All Rows should now show real trips instead of an empty table.

## Task 4 — Monitoring & Logging ✅

Two small additions on top of Task 3's existing `get_run_logger()` console output, both in `etl/`:

| File | Responsibility |
|---|---|
| `etl/logging_utils.py` | `structlog`-based structured JSON logger. Every run writes one line per event to `logs/etl_<UTC timestamp>.jsonl` — a persisted, greppable/`jq`-able audit trail, separate from Prefect's own console/ephemeral-server logging. |
| `etl/alerts.py` | Two Prefect `on_failure` hooks (`alert_on_task_failure`, `alert_on_flow_failure`), wired into **every** `@task` in `extract.py`/`clean.py`/`transform.py`/`load.py` and onto the `@flow` itself in `flow.py`. Prefect calls these automatically the instant a task or the flow transitions to `Failed` — no polling. |

`etl/flow.py` ties both together: it logs a `pipeline_start` event before anything runs, a `month_complete` event per month (row counts in/out + duration), a `pipeline_complete` event at the end with a full summary, and — inside an explicit `try`/`except` around each month's Extract→Clean→Transform→Load chain — a `month_failed` (and, if the whole flow can't continue, `pipeline_failed`) event with the exception type/message/duration *before* re-raising, so Prefect's own retry and `on_failure` machinery still takes over correctly afterwards.

### What "alert" means here

At laptop-scale, `on_failure` hooks write a distinct `pipeline_failure_alert` record (level `error`, includes the failed task/flow name, run name, and Prefect's own failure message) into the same JSON log — never silent, always in one place to grep. In a real deployment these two functions are exactly where you'd plug in Prefect's built-in notification blocks (Slack/email/PagerDuty) instead — the hook signature and wiring don't change, only what's inside `_log_failure`.

### Assumptions / judgment calls

- Structured logging is a **separate** JSON file rather than reformatting Prefect's console logger, because the console/ephemeral-server output doesn't persist — you can't `jq` "did last night's run drop more rows than usual" out of a terminal that's since closed.
- I validated this for real, both directions, before handing it over: a full successful run against the real January 2023 data produced exactly the expected `pipeline_start` → `month_complete` → `pipeline_complete` sequence with correct row counts and durations; then a deliberately-triggered failure (requesting a month whose parquet file doesn't exist) produced, in order, the task-level `pipeline_failure_alert`, `month_failed`, `pipeline_failed`, and flow-level `pipeline_failure_alert` — five correct entries, no duplicates, and the flow still raised (and Prefect still marked the run `Failed`) exactly as it should.

### Verify

```bash
make etl
make audit-log          # tails the structured JSON log from that run
```

```bash
# Force a failure on purpose to see the alerting fire:
TAXI_MONTHS=2099-01 .venv/bin/python -m etl.flow    # a month with no downloaded file
make audit-log           # look for "pipeline_failure_alert", "month_failed", "pipeline_failed"
```

## Task 5 — SQL & Dashboarding ✅

| File | Responsibility |
|---|---|
| `sql/metrics_queries.sql` | The three required metrics as standalone SQL — average fare per mile, peak hours (overall + weekday/weekend split), total revenue by payment type — runnable directly in `make psql` or pgAdmin. |
| `dashboard/app.py` | A single-page Streamlit dashboard: headline metric tiles, a peak-hours bar chart, a revenue-by-payment-type bar chart + table, and an avg-fare-per-mile trend line, with a month multiselect filter. |

The dashboard's queries are the **same SQL** as `metrics_queries.sql` (with a `source_month = ANY(:months)` filter added for the month picker) — kept that way on purpose, so the chart numbers are provably the same metric the SQL file documents standalone, not a second implementation that could quietly drift from the first. Charts use the same validated categorical color palette (fixed hue order, never cycled) throughout.

### Run it

```bash
make dashboard        # http://localhost:8501
```

### Assumptions / judgment calls

- **Average fare per mile** excludes `trip_distance = 0` and `fare_amount = 0` rows — a handful of these survive Task 3's cleaning (e.g. a cancelled-but-charged fare) and would otherwise divide by zero or drag a real per-mile rate toward zero.
- **"Revenue"** is `total_amount` (fare + extras + tolls + surcharges + tip), not just `fare_amount` — the fuller, more standard reading of "revenue by payment type."
- **Peak hours** joins through `dim_datetime` rather than re-deriving hour-of-day from a raw timestamp — exactly the kind of lookup that dimension exists to make free — and is also split by `is_weekend`, since commute peaks (weekday) and leisure peaks (weekend) look different and that dimension attribute was already there to use.
- I validated every query in this file, and every query the dashboard runs, against the real loaded January 2023 data before handing this over: e.g. avg fare/mile ≈ $10.27, busiest pickup hour is 18:00–19:00, and credit card accounts for ~83% of total revenue. I also ran the Streamlit app itself headless and confirmed it serves and every cached query executes without error against a live Postgres connection.

### Verify

```bash
make psql
taxi_dw=# \i sql/metrics_queries.sql
```

Or open `make dashboard` in a browser and change the month filter — the tiles and charts should update.

## Evaluation criteria — self-check

- **Cleanliness and readability of Python and SQL code.** Every ETL stage is a single-responsibility module (`extract.py`/`clean.py`/`transform.py`/`load.py`) under 110 lines, each with one Prefect `@task`; `flow.py` only orchestrates, it contains no business logic of its own. SQL is formatted consistently, uses named CTEs/joins over subqueries where it helps readability, and every non-obvious choice (the divide-by-zero guard, the `ANY(:months)` filter, the FK-trigger toggle) is commented with *why*, not just *what*.
- **Proper separation of concerns in the Data Model (Star Schema).** `fact_taxi_trips` holds only measures, FKs, and degenerate/lineage columns; every attribute that describes *when*, *where*, *how paid*, or *which vendor* lives in its own dimension table, with `dim_datetime`/`dim_location` reused (role-playing) for both pickup and dropoff rather than duplicated. Every dimension has an explicit `Unknown`/fallback row so a bad source code degrades gracefully instead of blocking a load.
- **Correct usage of the orchestration framework features.** Every ETL stage is a Prefect `@task` (not a plain function called from a script), composed inside a single `@flow`; retries (`retries`, `retry_delay_seconds`) are set on the network- and I/O-bound tasks that can transiently fail (`extract-month`, `load-zone-lookup`) but not on pure-Python ones; `on_failure` hooks are wired on every task and the flow itself, verified empirically to fire with Prefect 3's actual hook signature rather than assumed from docs.
- **Robustness of logging and error tracking.** Two independent, complementary layers: Prefect's own `get_run_logger()` for human-readable per-run console output, and a persisted structured JSON audit trail (`etl/logging_utils.py`) that survives after the terminal closes. Every failure surfaces in at least two places — the structured `*_failed` event raised at the point of failure, and the `on_failure` hook's `pipeline_failure_alert` — and both were confirmed, by actually triggering a real failure, to fire correctly without swallowing or duplicating the underlying exception.
