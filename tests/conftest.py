import pytest

pyspark = pytest.importorskip("pyspark")

from tripwh.spark_job import build_session  # noqa: E402
from tripwh.transform import RAW_COLUMNS, RAW_SCHEMA  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    session = build_session("tripwh-tests", "local[2]")
    yield session
    session.stop()


@pytest.fixture
def make_raw(spark):
    """Build a raw DataFrame from partial dicts; missing columns get a valid default."""
    base = {
        "trip_id": "T1", "driver_id": "D001", "rider_id": "R1", "pickup_zone_id": "1",
        "dropoff_zone_id": "2", "pickup_ts": "2026-01-05 09:00:00",
        "dropoff_ts": "2026-01-05 09:20:00", "distance_km": "8.40", "fare_amount": "21.50",
        "tip_amount": "2.00", "payment_type": "card", "status": "completed",
        "updated_at": "2026-01-05 09:25:00",
    }

    def build(*overrides):
        rows = [tuple({**base, **o}[c] for c in RAW_COLUMNS) for o in overrides]
        return spark.createDataFrame(rows, RAW_SCHEMA)

    return build
