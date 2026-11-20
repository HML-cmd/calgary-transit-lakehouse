"""
Tests for reporting.export. They need Spark, so they run in the Spark
container.
"""
import os
from datetime import date, datetime
from decimal import Decimal

import pytest

pytestmark = pytest.mark.skipif(
    "SPARK_CONF_DIR" not in os.environ, reason="needs Spark; run in the Spark container",
)


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]").appName("test-export")
        .config("spark.sql.catalogImplementation", "in-memory")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_export_keeps_types_power_bi_reads(spark, tmp_path):
    import pyarrow.parquet as pq

    from reporting.export import for_power_bi, write

    df = spark.createDataFrame(
        [(date(2026, 11, 19), Decimal("120"), Decimal("87.5"), None, datetime(2026, 11, 19, 18, 30))],
        "service_date date, departures decimal(20,0), otp_pct decimal(5,1), route_desc string, window_start timestamp",
    )
    path = tmp_path / "mart.parquet"
    assert write(for_power_bi(df, "America/Edmonton"), path) == 1

    table = pq.read_table(path)
    assert {f.name: str(f.type) for f in table.schema} == {
        "service_date": "date32[day]",
        "departures": "int64",
        "otp_pct": "double",
        "route_desc": "string",
        "window_start": "timestamp[us, tz=UTC]",
        "window_start_local": "timestamp[us]",
    }
    row = table.to_pylist()[0]
    assert (row["departures"], row["otp_pct"]) == (120, 87.5)
    # Spark's (Java's) time zone data has Calgary at UTC-6 in November 2026.
    assert row["window_start_local"] == datetime(2026, 11, 19, 12, 30)
    assert not list(tmp_path.glob("*.partial"))
