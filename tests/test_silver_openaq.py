import datetime as dt

import pytest

from aq_lakehouse import silver_openaq


def test_real_openaq_files_are_parsed(openaq_silver):
    assert openaq_silver.count() > 400
    params = {r[0] for r in openaq_silver.select("parameter").distinct().collect()}
    assert {"pm25", "pm10", "no2", "o3"} <= params


def test_offset_timestamps_converted_to_utc(openaq_silver):
    # "2024-01-01T05:00:00-07:00" → 12:00 UTC, heure locale 05:00
    r = openaq_silver.where("ts_local = '2024-01-01 05:00:00' AND parameter = 'no2'").first()
    assert r["ts_utc"] == dt.datetime(2024, 1, 1, 12, 0)
    assert r["utc_offset"] == "-07:00"


def test_no2_ppm_converted_to_ugm3(openaq_silver):
    r = openaq_silver.where("ts_local = '2024-01-01 05:00:00' AND parameter = 'no2'").first()
    assert r["raw_unit"] == "ppm" and r["unit"] == "µg/m³"
    assert r["value"] == pytest.approx(r["raw_value"] * 46.0055 * 1000 / 24.45, rel=1e-9)


@pytest.mark.parametrize(
    "param,unit,value,expected",
    [
        ("co", "ppm", 1.0, 28.010 / 24.45),
        ("pm25", "µg/m³", 12.0, 12.0),
        ("o3", "ppb", 50.0, 50 * 47.9982 / 24.45),
        ("temperature", "f", 212.0, 100.0),
    ],
)
def test_unit_normalisation(spark, param, unit, value, expected):
    df = spark.createDataFrame([(param, unit, value)], "parameter string, raw_unit string, raw_value double")
    assert silver_openaq.normalize_units(df).first()["value"] == pytest.approx(expected)


def test_sentinel_and_unknown_units_are_flagged(spark):
    df = spark.createDataFrame(
        [("pm25", "µg/m³", -999.0), ("pm25", "particles/cm³", 3.0), ("pm25", "µg/m³", 5000.0), ("pm25", "µg/m³", 8.0)],
        "parameter string, raw_unit string, raw_value double",
    )
    flags = [r["quality_flag"] for r in silver_openaq.flag_quality(silver_openaq.normalize_units(df)).collect()]
    assert flags == ["sentinel_value", "unit_unknown", "out_of_range", "ok"]


def test_republished_files_are_deduplicated(spark):
    from pyspark.sql import functions as F

    row = ("2178", "3919", "Del Norte", "2024-01-01T01:00:00-07:00", "35.1", "-106.5", "pm10", "µg/m³", "14.0")
    cols = (
        "location_id string, sensors_id string, location string, datetime string, lat string, lon string, "
        "parameter string, units string, value string"
    )
    df = (
        spark.createDataFrame([row, row], cols)
        .withColumn("_source_file", F.lit("f.csv.gz"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    silver, quarantine = silver_openaq.transform(df)
    assert silver.count() == 1 and quarantine.count() == 0
