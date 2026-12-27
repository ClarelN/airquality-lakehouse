"""Couche SILVER — archive publique OpenAQ (AWS Open Data, ``s3://openaq-data-archive``).

Format source (un fichier ``.csv.gz`` par station et par jour) :
``location_id, sensors_id, location, datetime, lat, lon, parameter, units, value``
où ``datetime`` est en heure locale avec décalage ISO-8601 (ex. ``2024-01-01T05:00:00+01:00``)
et marque la FIN de la période de mesure (convention OpenAQ v3).
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from .config import CANONICAL_UNITS, MOLAR_MASS, MOLAR_VOLUME_25C, OPENAQ_PARAMETER_ALIASES, PHYSICAL_BOUNDS

SILVER_COLUMNS = [
    "station_key",
    "location_id",
    "sensor_id",
    "ts_utc",
    "ts_local",
    "date_local",
    "utc_offset",
    "parameter",
    "value",
    "unit",
    "raw_value",
    "raw_unit",
    "latitude",
    "longitude",
    "quality_flag",
    "_source_file",
    "_ingested_at",
]


def _map_expr(d: dict) -> F.Column:
    return F.create_map(*[x for kv in d.items() for x in (F.lit(kv[0]), F.lit(kv[1]))])


def normalize_units(df: DataFrame) -> DataFrame:
    """Convertit vers l'unité canonique :
    - gaz en ppm/ppb → µg/m³ (mg/m³ pour CO) avec V_m = 24,45 L/mol (25 °C) ;
    - températures en °F → °C.
    Les combinaisons non prévues sont marquées ``unit_unknown`` et exclues de Gold."""
    p, u, v = F.col("parameter"), F.lower(F.trim(F.col("raw_unit"))), F.col("raw_value")
    mm = _map_expr(MOLAR_MASS)[p]
    ugm3 = u.isin("µg/m³", "ug/m3", "µg/m3", "μg/m³")
    mgm3 = u.isin("mg/m³", "mg/m3")
    ppm, ppb = u == "ppm", u == "ppb"
    is_co = p == "co"
    value = (
        F.when(p.isin("temperature") & u.isin("f", "°f", "fahrenheit"), (v - 32) * 5 / 9)
        .when(p.isin("temperature", "humidity"), v)
        .when(is_co & ppm, v * mm / MOLAR_VOLUME_25C)
        .when(is_co & ppb, v * mm / MOLAR_VOLUME_25C / 1000)
        .when(is_co & mgm3, v)
        .when(is_co & ugm3, v / 1000)
        .when(ugm3, v)
        .when(mgm3, v * 1000)
        .when(ppm & mm.isNotNull(), v * mm * 1000 / MOLAR_VOLUME_25C)
        .when(ppb & mm.isNotNull(), v * mm / MOLAR_VOLUME_25C)
    )
    return df.withColumn("value", value).withColumn("unit", _map_expr(CANONICAL_UNITS)[p])


def flag_quality(df: DataFrame) -> DataFrame:
    bounds = None
    for p, (lo, hi) in PHYSICAL_BOUNDS.items():
        c = (F.col("parameter") == p) & ((F.col("value") < lo) | (F.col("value") > hi))
        bounds = c if bounds is None else (bounds | c)
    return df.withColumn(
        "quality_flag",
        F.when(F.col("raw_value") <= -999, "sentinel_value")  # valeurs « -999 » des fournisseurs
        .when(F.col("value").isNull(), "unit_unknown")
        .when(bounds, "out_of_range")
        .otherwise("ok"),
    )


def transform(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Bronze → (silver, quarantaine)."""
    aliases = _map_expr(OPENAQ_PARAMETER_ALIASES)
    df = bronze.select(
        F.expr("try_cast(location_id AS BIGINT)").alias("location_id"),
        F.expr("try_cast(sensors_id AS BIGINT)").alias("sensor_id"),
        F.col("datetime").alias("_raw_datetime"),
        F.expr("try_cast(lat AS DOUBLE)").alias("latitude"),
        F.expr("try_cast(lon AS DOUBLE)").alias("longitude"),
        aliases[F.lower(F.trim("parameter"))].alias("parameter"),
        F.col("parameter").alias("_raw_parameter"),
        F.col("units").alias("raw_unit"),
        F.expr("try_cast(value AS DOUBLE)").alias("raw_value"),
        "_source_file",
        "_ingested_at",
    )
    df = (
        df.withColumn("ts_utc", F.try_to_timestamp("_raw_datetime", F.lit("yyyy-MM-dd'T'HH:mm:ssXXX")))
        # L'heure locale est la partie gauche de la chaîne ISO (avant le décalage)
        .withColumn("ts_local", F.try_to_timestamp(F.substring("_raw_datetime", 1, 19), F.lit("yyyy-MM-dd'T'HH:mm:ss")))
        .withColumn("utc_offset", F.regexp_extract("_raw_datetime", r"([+-]\d{2}:\d{2}|Z)$", 1))
        .withColumn("date_local", F.to_date("ts_local"))
    )
    bad = (
        F.col("ts_utc").isNull()
        | F.col("location_id").isNull()
        | F.col("sensor_id").isNull()
        | F.col("raw_value").isNull()
    )
    quarantine = df.where(bad | F.col("parameter").isNull()).select(
        "_raw_datetime",
        "_raw_parameter",
        "raw_value",
        "_source_file",
        "_ingested_at",
        F.when(bad, "ligne illisible").otherwise("paramètre hors périmètre").alias("reason"),
    )
    good = df.where(~bad & F.col("parameter").isNotNull())
    good = flag_quality(normalize_units(good)).withColumn(
        "station_key", F.concat(F.lit("openaq-"), F.col("location_id").cast("string"))
    )
    # Fichiers ré-publiés par OpenAQ (patchs) → doublons : on garde la version la plus récente
    w = Window.partitionBy("sensor_id", "ts_utc").orderBy(F.col("_ingested_at").desc(), F.col("_source_file").desc())
    good = good.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
    return good.select(*SILVER_COLUMNS), quarantine
