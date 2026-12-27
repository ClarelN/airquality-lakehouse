"""Silver — tables communes : référentiel des stations, météo, mesures unifiées."""

from __future__ import annotations

import csv
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

UNIFIED_COLUMNS = [
    "station_key",
    "source",
    "ts_utc",
    "ts_local",
    "period_start_local",
    "date_local",
    "parameter",
    "value",
    "unit",
    "setting",
    "quality_flag",
]


def _read_conf_csv(spark: SparkSession, path: str) -> DataFrame | None:
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    if not rows:
        return None
    return spark.createDataFrame(rows)


def city_key(city: F.Column, country: F.Column) -> F.Column:
    """'Douala', 'CM' → 'douala-cm' (clé stable pour Power BI et la météo)."""
    norm = F.lower(F.regexp_replace(F.translate(city, "éèêëàâäîïôöùûüç", "eeeeaaaiioouuuc"), r"[^0-9A-Za-z]+", "-"))
    return F.concat_ws("-", F.regexp_replace(norm, r"(^-+|-+$)", ""), F.lower(country))


def build_dim_station(spark: SparkSession, conf_dir: str, openaq_silver: DataFrame | None) -> DataFrame:
    """Référentiel des stations : capteur(s) personnel(s) + stations OpenAQ.
    Les métadonnées OpenAQ viennent de ``conf/openaq_locations.csv`` (généré par
    ``scripts/discover_openaq_locations.py``) ; à défaut, on reconstruit le minimum
    (nom, coordonnées) depuis les mesures elles-mêmes."""
    personal = _read_conf_csv(spark, os.path.join(conf_dir, "stations_personal.csv"))
    frames = []
    if personal is not None:
        frames.append(
            personal.select(
                F.concat(F.lit("personal-"), "sensor_id").alias("station_key"),
                F.lit("personal_sensor").alias("source"),
                F.col("sensor_id").alias("source_id"),
                "station_name",
                "city",
                F.col("country_code"),
                "country_name",
                F.col("latitude").cast("double").alias("latitude"),
                F.col("longitude").cast("double").alias("longitude"),
                "provider",
                F.lit(False).alias("is_reference_monitor"),
                "timezone",
            )
        )
    locs = _read_conf_csv(spark, os.path.join(conf_dir, "openaq_locations.csv"))
    if locs is not None:
        frames.append(
            locs.select(
                F.concat(F.lit("openaq-"), "location_id").alias("station_key"),
                F.lit("openaq").alias("source"),
                F.col("location_id").alias("source_id"),
                F.col("location_name").alias("station_name"),
                F.coalesce(F.nullif(F.col("locality"), F.lit("")), F.col("location_name")).alias("city"),
                "country_code",
                "country_name",
                F.col("latitude").cast("double").alias("latitude"),
                F.col("longitude").cast("double").alias("longitude"),
                "provider",
                (F.lower("is_monitor") == "true").alias("is_reference_monitor"),
                "timezone",
            )
        )
    if openaq_silver is not None:
        # Stations présentes dans les données mais absentes du référentiel
        observed = openaq_silver.groupBy("station_key", "location_id").agg(
            F.first("latitude", ignorenulls=True).alias("latitude"),
            F.first("longitude", ignorenulls=True).alias("longitude"),
        )
        known = frames[-1].select("station_key") if locs is not None else None
        if known is not None:
            observed = observed.join(known, "station_key", "left_anti")
        frames.append(
            observed.select(
                "station_key",
                F.lit("openaq").alias("source"),
                F.col("location_id").cast("string").alias("source_id"),
                F.concat(F.lit("OpenAQ "), F.col("location_id").cast("string")).alias("station_name"),
                F.lit("Inconnue").alias("city"),
                F.lit("??").alias("country_code"),
                F.lit("Inconnu").alias("country_name"),
                "latitude",
                "longitude",
                F.lit("OpenAQ").alias("provider"),
                F.lit(None).cast("boolean").alias("is_reference_monitor"),
                F.lit(None).cast("string").alias("timezone"),
            )
        )
    out = frames[0]
    for f in frames[1:]:
        out = out.unionByName(f)
    return out.withColumn("city_key", city_key(F.col("city"), F.col("country_code"))).dropDuplicates(["station_key"])


def transform_weather(bronze: DataFrame) -> DataFrame:
    """JSON Open-Meteo (tableaux horaires parallèles) → une ligne par ville et par heure.
    ``arrays_zip`` + ``explode`` : transformation colonne→ligne entièrement distribuée."""
    h = "hourly"
    zipped = bronze.select(
        F.regexp_extract("_source_file", r"city_key=([^/]+)", 1).alias("city_key"),
        F.explode(
            F.arrays_zip(
                F.col(f"{h}.time").alias("time"),
                F.col(f"{h}.temperature_2m").alias("temperature_c"),
                F.col(f"{h}.relative_humidity_2m").alias("humidity_pct"),
                F.col(f"{h}.precipitation").alias("precipitation_mm"),
                F.col(f"{h}.wind_speed_10m").alias("wind_speed_kmh"),
            )
        ).alias("r"),
        "_ingested_at",
    )
    df = zipped.select(
        "city_key",
        F.to_timestamp("r.time", "yyyy-MM-dd'T'HH:mm").alias("ts_utc"),
        F.col("r.temperature_c").cast("double").alias("temperature_c"),
        F.col("r.humidity_pct").cast("double").alias("humidity_pct"),
        F.col("r.precipitation_mm").cast("double").alias("precipitation_mm"),
        F.col("r.wind_speed_kmh").cast("double").alias("wind_speed_kmh"),
        "_ingested_at",
    ).where(F.col("ts_utc").isNotNull())
    return df.dropDuplicates(["city_key", "ts_utc"])


def unify_measurements(douala: DataFrame | None, openaq: DataFrame | None) -> DataFrame:
    """Vue unifiée multi-sources (format long), base de toute la couche Gold.
    ``period_start_local`` : début de la période mesurée. OpenAQ horodate la FIN de
    l'heure ; le capteur personnel horodate l'instant de mesure (pas d'1 min)."""
    frames = []
    if douala is not None:
        frames.append(
            douala.select(
                "station_key",
                F.lit("personal_sensor").alias("source"),
                "ts_utc",
                "ts_local",
                F.col("ts_local").alias("period_start_local"),
                "date_local",
                "parameter",
                "value",
                "unit",
                "setting",
                "quality_flag",
            )
        )
    if openaq is not None:
        frames.append(
            openaq.select(
                "station_key",
                F.lit("openaq").alias("source"),
                "ts_utc",
                "ts_local",
                (F.col("ts_local") - F.expr("INTERVAL 1 HOUR")).alias("period_start_local"),
                F.to_date(F.col("ts_local") - F.expr("INTERVAL 1 HOUR")).alias("date_local"),
                "parameter",
                "value",
                "unit",
                F.lit("outdoor").alias("setting"),
                "quality_flag",
            )
        )
    out = frames[0]
    for f in frames[1:]:
        out = out.unionByName(f)
    return out.select(*UNIFIED_COLUMNS)
