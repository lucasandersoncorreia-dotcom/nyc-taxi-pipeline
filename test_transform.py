"""
tests/test_transform.py
Unit tests for the NYC Taxi transformation SQL using DuckDB.
Run with: pytest tests/ -v
"""

import pytest
import duckdb
import pandas as pd
from pathlib import Path
from datetime import datetime

SQL_PATH = Path(__file__).parent.parent / "sql" / "transform_trips.sql"


@pytest.fixture(scope="module")
def con():
    """In-memory DuckDB connection with a synthetic raw_trips view."""
    conn = duckdb.connect()
    conn.execute("""
        CREATE TABLE raw_trips AS
        SELECT * FROM (VALUES
            -- (VendorID, pickup, dropoff, passengers, distance, rate, store_fwd, PU, DO, payment, fare, tip, total)
            (1, TIMESTAMP '2024-01-15 08:00:00', TIMESTAMP '2024-01-15 08:30:00', 2, 5.2, 1, 'N', 100, 200, 1, 18.50, 4.00, 24.30),
            (2, TIMESTAMP '2024-01-20 22:15:00', TIMESTAMP '2024-01-20 22:45:00', 1, 3.8, 1, 'N', 150, 250, 2, 14.00, 0.00, 16.50),
            -- Edge: zero fare — should be filtered
            (1, TIMESTAMP '2024-01-10 10:00:00', TIMESTAMP '2024-01-10 10:20:00', 1, 2.0, 1, 'N', 100, 100, 1,  0.00, 0.00,  0.00),
            -- Edge: zero distance — should be filtered
            (2, TIMESTAMP '2024-01-11 11:00:00', TIMESTAMP '2024-01-11 11:10:00', 1, 0.0, 1, 'N', 100, 200, 1, 10.00, 2.00, 13.50),
            -- Edge: dropoff before pickup — should be filtered
            (1, TIMESTAMP '2024-01-12 15:00:00', TIMESTAMP '2024-01-12 14:50:00', 1, 1.5, 1, 'N', 100, 200, 1,  8.00, 1.00, 10.50)
        ) t(
            VendorID, tpep_pickup_datetime, tpep_dropoff_datetime,
            passenger_count, trip_distance, RatecodeID, store_and_fwd_flag,
            PULocationID, DOLocationID, payment_type,
            fare_amount, tip_amount, total_amount
        )
    """)
    yield conn
    conn.close()


@pytest.fixture(scope="module")
def result(con):
    """Run transform SQL and return the result as a DataFrame."""
    sql = SQL_PATH.read_text()
    return con.execute(sql).fetchdf()


# ── Row count ─────────────────────────────────────────────────────────────────

def test_filters_bad_rows(result):
    """Only the 2 clean rows should survive quality filters."""
    assert len(result) == 2, f"Expected 2 rows, got {len(result)}"


# ── Column presence ───────────────────────────────────────────────────────────

def test_required_columns_present(result):
    expected = {
        "vendor_id", "pickup_at", "dropoff_at",
        "pickup_hour", "pickup_dow", "pickup_hour_of_day", "is_weekend",
        "passenger_count", "trip_distance_miles", "avg_speed_mph",
        "trip_duration_min", "fare_amount", "tip_amount", "total_amount",
        "tip_rate", "payment_type", "rate_code_id",
        "pickup_location_id", "dropoff_location_id",
        "is_same_zone", "store_and_forward", "_processed_at",
    }
    missing = expected - set(result.columns)
    assert not missing, f"Missing columns: {missing}"


# ── Business logic ────────────────────────────────────────────────────────────

def test_tip_rate_calculation(result):
    """tip_rate = tip / fare, rounded to 4 dp."""
    row = result[result["vendor_id"] == 1].iloc[0]
    expected = round(4.00 / 18.50, 4)
    assert abs(row["tip_rate"] - expected) < 1e-4


def test_weekend_flag(result):
    """2024-01-15 is Monday (is_weekend=False), 2024-01-20 is Saturday (is_weekend=True)."""
    mon = result[result["vendor_id"] == 1].iloc[0]
    sat = result[result["vendor_id"] == 2].iloc[0]
    assert mon["is_weekend"] == False
    assert sat["is_weekend"] == True


def test_payment_type_label(result):
    credit = result[result["vendor_id"] == 1].iloc[0]
    cash   = result[result["vendor_id"] == 2].iloc[0]
    assert credit["payment_type"] == "Credit Card"
    assert cash["payment_type"]   == "Cash"


def test_same_zone_flag(result):
    """No same-zone trips in clean rows."""
    assert result["is_same_zone"].sum() == 0


def test_trip_duration_positive(result):
    assert (result["trip_duration_min"] > 0).all()


def test_avg_speed_reasonable(result):
    """Speed should be > 0 and < 100 mph for city trips."""
    assert (result["avg_speed_mph"] > 0).all()
    assert (result["avg_speed_mph"] < 100).all()
