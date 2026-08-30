-- ==============================================================================
-- metrics_queries.sql — Assignment 1, Task 5 (SQL & Dashboarding)
--
-- Three analytical queries against the star schema, each written to be run
-- standalone (psql / pgAdmin) as well as reused verbatim by the Streamlit
-- dashboard in dashboard/app.py.
-- ==============================================================================

-- ------------------------------------------------------------------------------
-- 1. Average fare amount per mile
--
-- fare_amount / trip_distance per trip, averaged. Guards divide-by-zero by
-- excluding trip_distance = 0 (a handful of legitimately zero-distance trips
-- survive Task 3's cleaning — e.g. cancelled-but-charged fares — and would
-- otherwise blow up the ratio). Also excludes fare_amount = 0 so a free/void
-- trip doesn't drag a real per-mile rate to zero.
-- ------------------------------------------------------------------------------
SELECT
    ROUND(AVG(fare_amount / trip_distance), 2) AS avg_fare_per_mile,
    COUNT(*)                                   AS trips_considered
FROM fact_taxi_trips
WHERE trip_distance > 0
  AND fare_amount > 0;

-- Same metric, broken out by month — the more useful shape for a trend chart.
SELECT
    source_month,
    ROUND(AVG(fare_amount / trip_distance), 2) AS avg_fare_per_mile,
    COUNT(*)                                   AS trips_considered
FROM fact_taxi_trips
WHERE trip_distance > 0
  AND fare_amount > 0
GROUP BY source_month
ORDER BY source_month;

-- ------------------------------------------------------------------------------
-- 2. Peak hours for taxi rides
--
-- Trip counts by pickup hour-of-day, joined through dim_datetime (the star
-- schema's whole reason for pre-computing "hour" once instead of re-deriving
-- it from a timestamp in every query). Ranked so "peak hour" has a clear
-- answer, not just a bar chart to eyeball.
-- ------------------------------------------------------------------------------
SELECT
    dd.hour,
    COUNT(*)                                       AS trip_count,
    RANK() OVER (ORDER BY COUNT(*) DESC)            AS rank_by_volume
FROM fact_taxi_trips ft
JOIN dim_datetime dd ON dd.datetime_id = ft.pickup_datetime_id
GROUP BY dd.hour
ORDER BY dd.hour;

-- Peak hours split weekday vs. weekend (commute peaks vs. leisure peaks look
-- different, and dim_datetime.is_weekend makes this a free extra dimension).
SELECT
    CASE WHEN dd.is_weekend THEN 'Weekend' ELSE 'Weekday' END AS day_type,
    dd.hour,
    COUNT(*)                                                  AS trip_count
FROM fact_taxi_trips ft
JOIN dim_datetime dd ON dd.datetime_id = ft.pickup_datetime_id
GROUP BY day_type, dd.hour
ORDER BY day_type, dd.hour;

-- ------------------------------------------------------------------------------
-- 3. Total revenue by payment type
--
-- "Revenue" = total_amount (the full amount charged, including tolls/
-- surcharges/tips), joined to dim_payment_type for a human-readable label
-- rather than exposing the raw TLC integer code.
-- ------------------------------------------------------------------------------
SELECT
    dpt.description                       AS payment_type,
    COUNT(*)                              AS trip_count,
    ROUND(SUM(ft.total_amount), 2)        AS total_revenue,
    ROUND(AVG(ft.total_amount), 2)        AS avg_revenue_per_trip
FROM fact_taxi_trips ft
JOIN dim_payment_type dpt ON dpt.payment_type_id = ft.payment_type_id
GROUP BY dpt.description
ORDER BY total_revenue DESC;
