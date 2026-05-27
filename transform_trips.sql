-- ============================================================
-- transform_trips.sql
-- Business logic for NYC Yellow Taxi trip data
-- Applied via DuckDB inside the Airflow transform task
-- ============================================================

SELECT
    -- ── Identifiers ────────────────────────────────────────
    VendorID                                        AS vendor_id,

    -- ── Timestamps ─────────────────────────────────────────
    tpep_pickup_datetime                            AS pickup_at,
    tpep_dropoff_datetime                           AS dropoff_at,

    -- ── Derived time features ──────────────────────────────
    DATE_TRUNC('hour', tpep_pickup_datetime)        AS pickup_hour,
    DAYOFWEEK(tpep_pickup_datetime)                 AS pickup_dow,          -- 0=Sun … 6=Sat
    HOUR(tpep_pickup_datetime)                      AS pickup_hour_of_day,

    CASE
        WHEN DAYOFWEEK(tpep_pickup_datetime) IN (0, 6) THEN TRUE
        ELSE FALSE
    END                                             AS is_weekend,

    -- ── Trip metrics ───────────────────────────────────────
    passenger_count,
    ROUND(trip_distance, 2)                         AS trip_distance_miles,

    ROUND(
        trip_distance / NULLIF(
            EPOCH(tpep_dropoff_datetime - tpep_pickup_datetime) / 3600.0,
            0
        ), 2
    )                                               AS avg_speed_mph,

    EPOCH(tpep_dropoff_datetime - tpep_pickup_datetime) / 60.0
                                                    AS trip_duration_min,

    -- ── Fare breakdown ─────────────────────────────────────
    ROUND(fare_amount,   2)                         AS fare_amount,
    ROUND(tip_amount,    2)                         AS tip_amount,
    ROUND(total_amount,  2)                         AS total_amount,

    ROUND(
        CASE
            WHEN fare_amount > 0 THEN tip_amount / fare_amount
            ELSE NULL
        END, 4
    )                                               AS tip_rate,

    -- ── Payment & rate ─────────────────────────────────────
    CASE payment_type
        WHEN 1 THEN 'Credit Card'
        WHEN 2 THEN 'Cash'
        WHEN 3 THEN 'No Charge'
        WHEN 4 THEN 'Dispute'
        ELSE 'Unknown'
    END                                             AS payment_type,

    RatecodeID                                      AS rate_code_id,

    -- ── Location ───────────────────────────────────────────
    PULocationID                                    AS pickup_location_id,
    DOLocationID                                    AS dropoff_location_id,

    CASE
        WHEN PULocationID = DOLocationID THEN TRUE
        ELSE FALSE
    END                                             AS is_same_zone,

    -- ── Metadata ───────────────────────────────────────────
    store_and_fwd_flag                              AS store_and_forward,
    CURRENT_TIMESTAMP                               AS _processed_at

FROM raw_trips

WHERE
    -- Remove obvious data quality issues
    tpep_pickup_datetime  IS NOT NULL
    AND tpep_dropoff_datetime IS NOT NULL
    AND tpep_dropoff_datetime > tpep_pickup_datetime
    AND fare_amount        > 0
    AND trip_distance      > 0
    AND trip_distance      < 200                   -- outlier cap
    AND passenger_count   BETWEEN 1 AND 8
    AND total_amount       < 500                   -- outlier cap

ORDER BY
    pickup_at
