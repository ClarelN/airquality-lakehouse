"""Orchestration des couches. Les notebooks Databricks et le script local appellent
ces fonctions : une seule implémentation, testée en CI, exécutée dans le cloud."""

from __future__ import annotations

import os
import uuid

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from . import bronze, gold, silver_common, silver_douala, silver_openaq
from .config import EXPECTED_INTERVAL_SECONDS, GAP_FACTOR, LakehouseConfig
from .io import ensure_schemas, export_csv, merge_into, overwrite_table, table_exists
from .quality import Checker

GOLD_TABLES = [
    "dim_station",
    "dim_parameter",
    "dim_date",
    "dim_setting",
    "fact_hourly",
    "fact_daily",
    "fact_weather_daily",
    "city_monthly",
    "anomalies_hourly",
    "douala_pollution_episodes",
    "douala_indoor_outdoor",
    "sensor_gaps",
]


def _has_files(path: str) -> bool:
    if not os.path.isdir(path):
        return False
    return any(files for _, _, files in os.walk(path))


# ──────────────────────────────────────────────────────────────────────────────
# BRONZE
# ──────────────────────────────────────────────────────────────────────────────

BRONZE_SOURCES = {
    # nom table : (sous-dossier landing, format, schéma imposé, lecteur batch, incrémental ?)
    # Douala : quelques Mo et des en-têtes qui varient d'un export à l'autre → rechargement
    # complet en batch (simple, déterministe). OpenAQ / météo : des dizaines de milliers de
    # petits fichiers → Auto Loader incrémental. On choisit la technique selon la volumétrie.
    "douala_raw": ("douala", "csv", None, bronze.read_douala_batch, False),
    "openaq_raw": ("openaq", "csv", bronze.OPENAQ_RAW_SCHEMA, bronze.read_openaq_batch, True),
    "weather_raw": ("weather", "json", None, bronze.read_weather_batch, True),
}


def run_bronze(spark: SparkSession, cfg: LakehouseConfig, streaming: bool) -> dict[str, int]:
    """``streaming=True`` (Databricks) : Auto Loader, trigger availableNow → ne traite que
    les nouveaux fichiers. ``streaming=False`` (local/CI) : rechargement complet."""
    ensure_schemas(spark, cfg)
    counts = {}
    for table, (sub, fmt, schema, batch_reader, incremental) in BRONZE_SOURCES.items():
        src = f"{cfg.landing_root}/{sub}"
        if not _has_files(src):
            print(f"[bronze] {table}: aucun fichier dans {src} → ignoré")
            continue
        target = cfg.table("bronze", table)
        if streaming and incremental:
            extra = {"pathGlobFilter": "*.csv.gz"} if table == "openaq_raw" else {"multiLine": "true"}
            df = bronze.autoloader_stream(
                spark, src, fmt, f"{cfg.checkpoint_root}/{table}/schema", table.replace("_raw", ""), schema, extra
            )
            q = (
                bronze.drop_metadata(df)
                .writeStream.option("checkpointLocation", f"{cfg.checkpoint_root}/{table}/cp")
                .option("mergeSchema", "true")
                .trigger(availableNow=True)
                .toTable(target)
            )
            q.awaitTermination()
        else:
            df = bronze.drop_metadata(batch_reader(spark, src))
            overwrite_table(df, target)
        counts[table] = spark.table(target).count()
        print(f"[bronze] {target}: {counts[table]:,} lignes")
    return counts


# ──────────────────────────────────────────────────────────────────────────────
# SILVER
# ──────────────────────────────────────────────────────────────────────────────


def run_silver(spark: SparkSession, cfg: LakehouseConfig) -> None:
    douala = openaq = None

    if table_exists(spark, cfg.table("bronze", "douala_raw")):
        schedule = silver_douala.load_schedule(spark, cfg.conf_dir)
        douala, q = silver_douala.transform(spark.table(cfg.table("bronze", "douala_raw")), schedule)
        merge_into(spark, douala, cfg.table("silver", "douala_measurements"), ["sensor_id", "ts_utc", "parameter"])
        overwrite_table(q, cfg.table("silver", "douala_quarantine"))
        douala = spark.table(cfg.table("silver", "douala_measurements"))

    if table_exists(spark, cfg.table("bronze", "openaq_raw")):
        oaq, q = silver_openaq.transform(spark.table(cfg.table("bronze", "openaq_raw")))
        merge_into(spark, oaq, cfg.table("silver", "openaq_measurements"), ["sensor_id", "ts_utc"], partition_by=None)
        overwrite_table(q, cfg.table("silver", "openaq_quarantine"))
        openaq = spark.table(cfg.table("silver", "openaq_measurements"))

    if table_exists(spark, cfg.table("bronze", "weather_raw")):
        w = silver_common.transform_weather(spark.table(cfg.table("bronze", "weather_raw")))
        merge_into(spark, w, cfg.table("silver", "weather_hourly"), ["city_key", "ts_utc"])

    stations = silver_common.build_dim_station(spark, cfg.conf_dir, openaq)
    overwrite_table(stations, cfg.table("silver", "stations"))

    unified = silver_common.unify_measurements(douala, openaq)
    overwrite_table(unified, cfg.table("silver", "measurements"), partition_by=["source"])
    n = spark.table(cfg.table("silver", "measurements")).count()
    print(f"[silver] {cfg.table('silver', 'measurements')}: {n:,} lignes")


# ──────────────────────────────────────────────────────────────────────────────
# GOLD
# ──────────────────────────────────────────────────────────────────────────────


def run_gold(spark: SparkSession, cfg: LakehouseConfig) -> None:
    m = spark.table(cfg.table("silver", "measurements"))
    stations = spark.table(cfg.table("silver", "stations"))
    g = lambda n: cfg.table("gold", n)  # noqa: E731

    overwrite_table(stations, g("dim_station"))
    overwrite_table(gold.build_dim_parameter(spark), g("dim_parameter"))
    overwrite_table(gold.build_dim_setting(spark), g("dim_setting"))
    bounds = m.agg(F.min("date_local"), F.max("date_local")).first()
    overwrite_table(gold.build_dim_date(spark, str(bounds[0]), str(bounds[1])), g("dim_date"))

    hourly = gold.build_fact_hourly(m)
    overwrite_table(hourly, g("fact_hourly"), partition_by=["source"])
    hourly = spark.table(g("fact_hourly"))

    daily = gold.build_fact_daily(hourly, stations)
    overwrite_table(daily, g("fact_daily"))
    daily = spark.table(g("fact_daily"))

    if table_exists(spark, cfg.table("silver", "weather_hourly")):
        tz = stations.groupBy("city_key").agg(F.first("timezone", ignorenulls=True).alias("timezone"))
        wd = gold.build_fact_weather_daily(spark.table(cfg.table("silver", "weather_hourly")), tz)
    else:
        wd = spark.createDataFrame(
            [],
            "city_key string, date_local date, temp_mean_c double, temp_max_c double, humidity_mean_pct double, "
            "precip_total_mm double, wind_mean_kmh double, is_rainy_day boolean, city_date_key string",
        )
    overwrite_table(wd, g("fact_weather_daily"))

    overwrite_table(gold.build_city_monthly(daily, stations), g("city_monthly"))
    overwrite_table(gold.build_anomalies_hourly(hourly), g("anomalies_hourly"))

    personal = m.where(F.col("source") == "personal_sensor")
    overwrite_table(gold.build_pollution_episodes(personal), g("douala_pollution_episodes"))
    overwrite_table(gold.build_indoor_outdoor(m), g("douala_indoor_outdoor"))

    gaps = silver_douala.detect_gaps(
        personal.where("parameter = 'pm25'"),
        "station_key",
        "ts_local",
        EXPECTED_INTERVAL_SECONDS["douala_sensor"],
        GAP_FACTOR,
    )
    overwrite_table(gaps, g("sensor_gaps"))
    for t in GOLD_TABLES:
        print(f"[gold] {g(t)}: {spark.table(g(t)).count():,} lignes")


# ──────────────────────────────────────────────────────────────────────────────
# QUALITÉ
# ──────────────────────────────────────────────────────────────────────────────


def run_quality(spark: SparkSession, cfg: LakehouseConfig, fail_on_error: bool = True) -> Checker:
    ck = Checker(run_id=uuid.uuid4().hex[:12])
    s, g = (lambda n: cfg.table("silver", n)), (lambda n: cfg.table("gold", n))

    m = spark.table(s("measurements"))
    ck.not_empty(m, s("measurements"))
    ck.no_nulls(m, s("measurements"), ["station_key", "ts_utc", "parameter", "value", "date_local"])
    ck.unique(m, s("measurements"), ["station_key", "ts_utc", "parameter"])
    ck.values_within_bounds(m, s("measurements"))
    ck.max_ratio(m, s("measurements"), "quality_flag <> 'ok'", 0.05, "share_flagged_rows<=5%")
    ck.max_ratio(m, s("measurements"), "setting = 'unknown'", 0.20, "share_unknown_setting<=20%")

    if table_exists(spark, s("douala_measurements")):
        d = spark.table(s("douala_measurements"))
        ck.expression(d, s("douala_measurements"), "year(ts_local) < 2026", "no_ts_before_2026_after_clock_fix")
    if table_exists(spark, s("openaq_quarantine")):
        bad = spark.table(s("openaq_quarantine")).where("reason = 'ligne illisible'").count()
        total = spark.table(cfg.table("bronze", "openaq_raw")).count()
        ck.ratio(s("openaq_quarantine"), bad, total, 0.01, "unreadable_rows<=1%")

    fh, fd, ds = spark.table(g("fact_hourly")), spark.table(g("fact_daily")), spark.table(g("dim_station"))
    ck.unique(fh, g("fact_hourly"), ["station_key", "setting", "parameter", "hour_local"])
    ck.expression(fh, g("fact_hourly"), "completeness < 0 OR completeness > 1", "completeness_in_[0,1]")
    ck.expression(fd, g("fact_daily"), "daily_min > daily_mean OR daily_mean > daily_max", "min<=mean<=max")
    ck.expression(
        fd, g("fact_daily"), "exceeds_who_24h IS NOT NULL AND NOT is_valid_day", "who_flag_only_on_valid_days"
    )
    ck.referential_integrity(fd, ds, "station_key", g("fact_daily"))
    ck.expression(fd, g("fact_daily"), "aqi < 0 OR aqi > 500", "aqi_in_[0,500]")
    ck.unique(spark.table(g("dim_date")), g("dim_date"), ["date"])
    ep = spark.table(g("douala_pollution_episodes"))
    ck.expression(
        ep, g("douala_pollution_episodes"), "duration_min <= 0 OR end_local < start_local", "episode_duration_positive"
    )
    ck.unique(ds, g("dim_station"), ["station_key"])
    ck.freshness(spark.table(s("measurements")), s("measurements"), "ts_utc", max_age_days=30)

    res = ck.to_df(spark)
    res.write.format("delta").mode("append").saveAsTable(cfg.table("ops", "dq_results"))
    print(ck.summary())
    if fail_on_error:
        ck.raise_on_error()
    return ck


def run_exports(spark: SparkSession, cfg: LakehouseConfig) -> list[str]:
    os.makedirs(cfg.export_root, exist_ok=True)
    out = [export_csv(spark, cfg.table("gold", t), cfg.export_root) for t in GOLD_TABLES]
    out.append(export_csv(spark, cfg.table("ops", "dq_results"), cfg.export_root))
    return out
