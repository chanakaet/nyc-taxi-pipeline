-- ==============================================================================
-- schema.sql — Assignment 1, Task 2 (Data Modeling & Database Setup)
--
-- Star schema for NYC Yellow Taxi trip records, grain: one row per trip.
--
--            dim_datetime ─────┐
--                              │  (role-playing: pickup + dropoff)
--            dim_location ─────┼──►  fact_taxi_trips  ◄──── dim_payment_type
--                              │
--            dim_vendor  ──────┘
--
-- Re-runnable: drops and recreates everything, so `make db-migrate` is safe
-- to run any time the schema changes, not just on a first container init.
-- ==============================================================================

BEGIN;

DROP TABLE IF EXISTS fact_taxi_trips  CASCADE;
DROP TABLE IF EXISTS dim_datetime     CASCADE;
DROP TABLE IF EXISTS dim_location     CASCADE;
DROP TABLE IF EXISTS dim_payment_type CASCADE;
DROP TABLE IF EXISTS dim_vendor       CASCADE;

-- ------------------------------------------------------------------------------
-- DIM: dim_datetime
-- Grain: one row per (calendar date, hour-of-day) — ~8,760 rows/year, small
-- enough to pre-populate in full, so the ETL only ever needs to look a
-- timestamp up, never insert into this dimension. Reused (role-playing) for
-- both pickup and dropoff via two FKs on the fact table.
-- ------------------------------------------------------------------------------
CREATE TABLE dim_datetime (
    datetime_id         INTEGER PRIMARY KEY,   -- YYYYMMDDHH, human-readable and sortable
    full_date           DATE      NOT NULL,
    hour                SMALLINT  NOT NULL CHECK (hour BETWEEN 0 AND 23),
    day_of_week         SMALLINT  NOT NULL,   -- 0 = Sunday .. 6 = Saturday
    day_name            TEXT      NOT NULL,
    day_of_month        SMALLINT  NOT NULL,
    month               SMALLINT  NOT NULL,
    month_name          TEXT      NOT NULL,
    quarter             SMALLINT  NOT NULL,
    year                SMALLINT  NOT NULL,
    is_weekend          BOOLEAN   NOT NULL,
    time_of_day_bucket  TEXT      NOT NULL   -- Night / Morning / Afternoon / Evening
);

INSERT INTO dim_datetime
SELECT
    EXTRACT(YEAR FROM d)::INT * 1000000
        + EXTRACT(MONTH FROM d)::INT * 10000
        + EXTRACT(DAY FROM d)::INT * 100
        + h                                            AS datetime_id,
    d::DATE                                             AS full_date,
    h                                                    AS hour,
    EXTRACT(DOW FROM d)::SMALLINT                       AS day_of_week,
    TO_CHAR(d, 'FMDay')                                 AS day_name,
    EXTRACT(DAY FROM d)::SMALLINT                       AS day_of_month,
    EXTRACT(MONTH FROM d)::SMALLINT                     AS month,
    TO_CHAR(d, 'FMMonth')                               AS month_name,
    EXTRACT(QUARTER FROM d)::SMALLINT                   AS quarter,
    EXTRACT(YEAR FROM d)::SMALLINT                      AS year,
    EXTRACT(DOW FROM d) IN (0, 6)                       AS is_weekend,
    CASE
        WHEN h BETWEEN 5 AND 11  THEN 'Morning'
        WHEN h BETWEEN 12 AND 16 THEN 'Afternoon'
        WHEN h BETWEEN 17 AND 20 THEN 'Evening'
        ELSE 'Night'
    END                                                  AS time_of_day_bucket
FROM generate_series('2019-01-01'::DATE, '2026-12-31'::DATE, INTERVAL '1 day') AS d
CROSS JOIN generate_series(0, 23) AS h;

CREATE INDEX idx_dim_datetime_date ON dim_datetime (full_date);
CREATE INDEX idx_dim_datetime_hour ON dim_datetime (hour);

-- ------------------------------------------------------------------------------
-- DIM: dim_location
-- Grain: one row per NYC TLC taxi zone (LocationID from the official zone
-- lookup table — https://www.nyc.gov/assets/tlc/downloads/misc/taxi+_zone_lookup.csv).
-- Reused (role-playing) for both pickup and dropoff via two FKs on the fact
-- table. Seeded by the ETL (Task 3) from that same lookup CSV; a single
-- "Unknown" row is seeded here so the fact table always has something to
-- point a bad/missing LocationID at.
-- ------------------------------------------------------------------------------
CREATE TABLE dim_location (
    location_id   INTEGER PRIMARY KEY,   -- matches TLC's LocationID (1-265)
    borough       TEXT    NOT NULL,
    zone          TEXT    NOT NULL,
    service_zone  TEXT
);

INSERT INTO dim_location (location_id, borough, zone, service_zone)
VALUES (-1, 'Unknown', 'Unknown', 'Unknown');

CREATE INDEX idx_dim_location_borough ON dim_location (borough);

-- ------------------------------------------------------------------------------
-- DIM: dim_payment_type
-- Small, static enumeration straight from the TLC data dictionary — seeded
-- here directly rather than left for the ETL, since it never changes.
-- ------------------------------------------------------------------------------
CREATE TABLE dim_payment_type (
    payment_type_id  SMALLINT PRIMARY KEY,
    description      TEXT     NOT NULL
);

INSERT INTO dim_payment_type (payment_type_id, description) VALUES
    (1, 'Credit card'),
    (2, 'Cash'),
    (3, 'No charge'),
    (4, 'Dispute'),
    (5, 'Unknown'),
    (6, 'Voided trip');

-- ------------------------------------------------------------------------------
-- DIM: dim_vendor
-- Small, static enumeration (TLC data dictionary VendorID providers).
-- ------------------------------------------------------------------------------
CREATE TABLE dim_vendor (
    vendor_id    SMALLINT PRIMARY KEY,
    vendor_name  TEXT     NOT NULL
);

INSERT INTO dim_vendor (vendor_id, vendor_name) VALUES
    (-1, 'Unknown'),
    (1, 'Creative Mobile Technologies, LLC'),
    (2, 'Curb Mobility, LLC');

-- ------------------------------------------------------------------------------
-- FACT: fact_taxi_trips
-- Grain: one row per completed trip.
-- ------------------------------------------------------------------------------
CREATE TABLE fact_taxi_trips (
    trip_id                BIGSERIAL     PRIMARY KEY,

    -- role-playing datetime dimension (pickup + dropoff)
    pickup_datetime_id     INTEGER       NOT NULL REFERENCES dim_datetime (datetime_id),
    dropoff_datetime_id    INTEGER       NOT NULL REFERENCES dim_datetime (datetime_id),
    pickup_datetime        TIMESTAMP     NOT NULL,   -- kept in full for exact durations / late joins
    dropoff_datetime       TIMESTAMP     NOT NULL,

    -- role-playing location dimension (pickup + dropoff)
    pickup_location_id     INTEGER       NOT NULL REFERENCES dim_location (location_id),
    dropoff_location_id    INTEGER       NOT NULL REFERENCES dim_location (location_id),

    payment_type_id        SMALLINT      NOT NULL REFERENCES dim_payment_type (payment_type_id),
    vendor_id              SMALLINT      NOT NULL REFERENCES dim_vendor (vendor_id),

    -- measures
    passenger_count        SMALLINT,
    trip_distance          NUMERIC(8, 2) NOT NULL CHECK (trip_distance >= 0),
    trip_duration_minutes  NUMERIC(8, 2) NOT NULL CHECK (trip_duration_minutes >= 0),
    fare_amount            NUMERIC(8, 2) NOT NULL,
    extra                  NUMERIC(8, 2) NOT NULL DEFAULT 0,
    mta_tax                NUMERIC(8, 2) NOT NULL DEFAULT 0,
    tip_amount             NUMERIC(8, 2) NOT NULL DEFAULT 0,
    tolls_amount           NUMERIC(8, 2) NOT NULL DEFAULT 0,
    improvement_surcharge  NUMERIC(8, 2) NOT NULL DEFAULT 0,
    congestion_surcharge   NUMERIC(8, 2) NOT NULL DEFAULT 0,
    airport_fee            NUMERIC(8, 2) NOT NULL DEFAULT 0,
    total_amount           NUMERIC(8, 2) NOT NULL,

    -- degenerate dimensions / ETL lineage
    rate_code_id           SMALLINT,   -- TLC RatecodeID (1=Standard,2=JFK,3=Newark,...)
    store_and_fwd_flag     CHAR(1),    -- 'Y' / 'N'
    source_month           TEXT NOT NULL,   -- e.g. '2023-01', traces back to the source parquet file
    ingested_at            TIMESTAMP NOT NULL DEFAULT now()
);

-- Indexes on every FK plus the columns the Task 5 metric queries filter/group by.
CREATE INDEX idx_fact_pickup_datetime  ON fact_taxi_trips (pickup_datetime_id);
CREATE INDEX idx_fact_dropoff_datetime ON fact_taxi_trips (dropoff_datetime_id);
CREATE INDEX idx_fact_pickup_location  ON fact_taxi_trips (pickup_location_id);
CREATE INDEX idx_fact_dropoff_location ON fact_taxi_trips (dropoff_location_id);
CREATE INDEX idx_fact_payment_type     ON fact_taxi_trips (payment_type_id);
CREATE INDEX idx_fact_vendor           ON fact_taxi_trips (vendor_id);
CREATE INDEX idx_fact_source_month     ON fact_taxi_trips (source_month);

COMMIT;

-- ------------------------------------------------------------------------------
-- Optimization note (not applied by default, to keep a laptop-scale demo
-- simple): at real TLC volume (~3M trips/month) this fact table is a natural
-- candidate for PostgreSQL declarative RANGE partitioning on source_month —
-- `PARTITION BY RANGE (source_month)`, one partition per month — so monthly
-- queries and re-loads only ever touch one partition. Documented as a next
-- step rather than applied here.
-- ------------------------------------------------------------------------------
