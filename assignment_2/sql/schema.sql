-- ==============================================================================
-- schema.sql — Assignment 2, Task 3 (Stream Ingestion, Processing & Modeling)
--
-- Two tables per the brief: raw streaming events, and upserted window
-- aggregations. Re-runnable, same idempotent pattern as Assignment 1.
-- ==============================================================================

BEGIN;

DROP TABLE IF EXISTS trip_window_aggregates CASCADE;
DROP TABLE IF EXISTS raw_trip_events        CASCADE;

-- ------------------------------------------------------------------------------
-- Raw streaming events, written as-is off the Kafka topic. UNIQUE(trip_id)
-- makes the consumer's insert idempotent — re-consuming the same offsets
-- after a restart (at-least-once delivery) replaces rather than duplicates.
-- ------------------------------------------------------------------------------
CREATE TABLE raw_trip_events (
    id                BIGSERIAL    PRIMARY KEY,
    trip_id           TEXT         NOT NULL UNIQUE,
    vendor_id         SMALLINT,
    event_time        TIMESTAMPTZ  NOT NULL,   -- = pickup_datetime; what windowing groups by
    pickup_datetime   TIMESTAMPTZ  NOT NULL,
    dropoff_datetime  TIMESTAMPTZ  NOT NULL,
    passenger_count   SMALLINT,
    trip_distance     NUMERIC(8, 2),
    pu_location_id    INTEGER,
    do_location_id    INTEGER,
    payment_type      SMALLINT,
    fare_amount       NUMERIC(8, 2),
    tip_amount        NUMERIC(8, 2),
    total_amount      NUMERIC(8, 2),
    source_month      TEXT,
    produced_at       TIMESTAMPTZ  NOT NULL,   -- when the producer sent it
    consumed_at       TIMESTAMPTZ  NOT NULL DEFAULT now()  -- when this consumer wrote it
);

CREATE INDEX idx_raw_trip_events_event_time  ON raw_trip_events (event_time);
CREATE INDEX idx_raw_trip_events_pu_location ON raw_trip_events (pu_location_id);

-- ------------------------------------------------------------------------------
-- Sliding (hopping) window aggregates. One row per 5-minute window
-- (default WINDOW_SIZE_SECONDS=300, sliding every SLIDE_INTERVAL_SECONDS=60
-- — see consumer/windowing.py). Upserted, not inserted: a window's row is
-- fully replaced every time its aggregate changes, including after a late
-- event lands in an already-flushed window — that's what
-- late_events_merged tracks.
-- ------------------------------------------------------------------------------
CREATE TABLE trip_window_aggregates (
    window_start        TIMESTAMPTZ    NOT NULL,
    window_end           TIMESTAMPTZ    NOT NULL,
    trip_count            BIGINT          NOT NULL DEFAULT 0,
    total_revenue          NUMERIC(14, 2)  NOT NULL DEFAULT 0,
    total_distance          NUMERIC(14, 2)  NOT NULL DEFAULT 0,
    avg_fare                 NUMERIC(8, 2),
    avg_distance               NUMERIC(8, 2),
    late_events_merged           BIGINT NOT NULL DEFAULT 0,
    last_updated_at                TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, window_end)
);

CREATE INDEX idx_trip_window_aggregates_end ON trip_window_aggregates (window_end);

COMMIT;
