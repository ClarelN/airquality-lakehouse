import csv
import datetime as dt
import os

from pyspark.sql import functions as F

from aq_lakehouse import silver_douala

from .conftest import CONF, SAMPLE


def test_schedule_reproduces_research_notebook_labels(spark, douala_silver):
    """Test de non-régression : le planning versionné dans conf/ redonne EXACTEMENT
    les étiquettes Intérieur/Extérieur calculées par le notebook pandas d'origine."""
    schedule = silver_douala.load_schedule(spark, CONF)
    legacy = douala_silver.where("source_format = 'legacy_cleaned' AND parameter = 'pm25'")
    from_schedule = silver_douala.assign_setting(
        legacy.select("sensor_id", "ts_local", F.lit(None).cast("string").alias("_raw_location")), schedule
    )
    mismatches = from_schedule.join(legacy.select("ts_local", F.col("setting").alias("expected")), "ts_local").where(
        "setting <> expected"
    )
    assert legacy.count() == 3661
    assert mismatches.count() == 0


def test_clock_correction_uses_file_name_year(spark):
    rows = [
        ("2025-04-24 23:13:12", "/landing/douala/2026_04_24_Nuit_Interieur.CSV"),
        ("2026-04-25 00:10:11", "/landing/douala/2026_04_25_Clarel.CSV"),
        ("2025-05-01 10:00:00", "/landing/douala/export_sans_date.csv"),
    ]
    df = spark.createDataFrame(rows, "date string, _source_file string").withColumn(
        "ts_raw", silver_douala.parse_timestamp("date")
    )
    out = {r["date"]: r for r in silver_douala.correct_clock(df).collect()}
    assert out["2025-04-24 23:13:12"]["ts_local"] == dt.datetime(2026, 4, 24, 23, 13, 12)
    assert out["2025-04-24 23:13:12"]["ts_corrected"] is True
    assert out["2026-04-25 00:10:11"]["ts_corrected"] is False
    assert out["2025-05-01 10:00:00"]["ts_local"].year == 2025  # pas de date de référence → inchangé


def test_unparseable_timestamps_go_to_quarantine(spark):
    raw = spark.createDataFrame(
        [("2026-05-01 00:00:02", "14.0", "x.csv"), ("pas une date", "12.0", "x.csv")],
        "date string, pm2_5_ug_m3 string, _source_file string",
    ).withColumn("_ingested_at", F.current_timestamp())
    silver, quarantine = silver_douala.transform(raw, silver_douala.load_schedule(spark, CONF))
    assert quarantine.count() == 1
    assert silver.where("parameter = 'pm25'").count() == 1


def test_timezone_douala_is_utc_plus_one(douala_silver):
    r = douala_silver.where("ts_local = '2026-05-01 00:00:02' AND parameter = 'pm25'").first()
    assert r["ts_utc"] == dt.datetime(2026, 4, 30, 23, 0, 2)
    assert r["value"] == 14.0 and r["unit"] == "µg/m³"


def test_no_duplicates_and_values_typed(douala_silver):
    keys = ["sensor_id", "ts_utc", "parameter"]
    assert douala_silver.groupBy(*keys).count().where("count > 1").count() == 0
    assert dict(douala_silver.dtypes)["value"] == "double"


def test_raw_export_is_preferred_over_legacy_duplicate(spark):
    base = "date string, pm2_5_ug_m3 string, pm2_5 string, location string, _source_file string"
    raw = spark.createDataFrame(
        [
            ("2026-04-27 10:00:00", "20.0", None, None, "/l/2026_04_27_raw.CSV"),
            ("2026-04-27 10:00:00", None, "19.0", "Intérieur", "/l/legacy_CLEANED_AllDays.csv"),
        ],
        base,
    ).withColumn("_ingested_at", F.current_timestamp())
    silver, _ = silver_douala.transform(raw, silver_douala.load_schedule(spark, CONF))
    rows = silver.where("parameter = 'pm25'").collect()
    assert len(rows) == 1 and rows[0]["value"] == 20.0 and rows[0]["source_format"] == "device_export"


def test_gap_detection_finds_known_outage(douala_silver):
    gaps = silver_douala.detect_gaps(
        douala_silver.where("parameter = 'pm25'"), "station_key", "ts_local", 60, 3
    ).collect()
    starts = {(g["gap_start"].strftime("%Y-%m-%d %H:%M"), g["gap_end"].strftime("%H:%M")) for g in gaps}
    assert ("2026-05-01 07:47", "08:22") in starts  # coupure réelle du 1er mai


def test_sample_files_exist():
    assert os.path.exists(os.path.join(SAMPLE, "douala", "legacy_CLEANED_AllDays.csv"))
    with open(os.path.join(CONF, "douala_location_schedule.csv"), encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    # intervalles contigus et ordonnés (pas de chevauchement)
    for a, b in zip(rows, rows[1:], strict=False):
        assert a["end_local"] == b["start_local"]
