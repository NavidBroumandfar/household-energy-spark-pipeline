from __future__ import annotations

import math

import pytest
from pyspark.sql import SparkSession

from energy_pipeline.spark_transform import aggregate_frames, build_curated_frames


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = (
        SparkSession.builder.master("local[1]")
        .appName("household-energy-transform-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_curated_quarantine_and_aggregation(spark: SparkSession) -> None:
    columns = [
        "batch_id",
        "source_row",
        "date_text",
        "time_text",
        "global_active_power_text",
        "global_reactive_power_text",
        "voltage_text",
        "global_intensity_text",
        "sub_metering_1_text",
        "sub_metering_2_text",
        "sub_metering_3_text",
    ]
    rows = [
        ("batch", 1, "1/1/2007", "17:24:00", "1.0", "0.1", "240.0", "4.0", "1", "2", "3"),
        ("batch", 2, "1/1/2007", "17:25:00", "?", "?", "?", "?", "?", "?", "?"),
        ("batch", 3, "1/1/2007", "17:26:00", "not-a-number", "0.1", "240.0", "4.0", "1", "2", "3"),
        ("batch", 4, "not-a-date", "17:27:00", "1.0", "0.1", "240.0", "4.0", "1", "2", "3"),
    ]
    raw = spark.createDataFrame(rows, columns)

    curated, quarantine = build_curated_frames(raw, "run")
    assert curated.count() == 2
    assert quarantine.count() == 2
    assert {row.reason for row in quarantine.collect()} == {
        "malformed_numeric",
        "invalid_timestamp",
    }

    hourly, daily = aggregate_frames(curated, "run", "batch")
    hourly_row = hourly.first()
    daily_row = daily.first()

    assert hourly.count() == 1
    assert daily.count() == 1
    assert hourly_row.records_total == 2
    assert hourly_row.records_complete == 1
    assert math.isclose(hourly_row.estimated_energy_kwh, 1.0 / 60.0)
    assert daily_row.records_total == 2
