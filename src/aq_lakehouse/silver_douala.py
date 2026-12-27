"""Couche SILVER — capteur personnel de Douala.

Portage en PySpark du nettoyage du notebook de recherche
(``analyse_qualite_air_douala.ipynb``), rendu générique et configurable :

| Notebook pandas (avant)                      | Pipeline Spark (après)                               |
|----------------------------------------------|------------------------------------------------------|
| ``str.replace('2025-', '2026-')``            | correction d'horloge générique : l'année de la mesure |
|                                              | est recalée sur la date contenue dans le nom du fichier |
| renommage manuel des colonnes                | dictionnaire d'alias (exports bruts + ancien format)  |
| suppression TEMP/HUMI/AQI/PARTICLES          | conservées (utiles au contexte) mais typées          |
| ``dropna`` sur les polluants                 | idem + quarantaine des horodatages illisibles         |
| fonctions ``assign_location_24/25/26…``      | table de planning versionnée (``conf/``) + jointure   |
|                                              | par intervalle : plus de code à modifier par jour     |
| exclusion des périodes « Inconnu »           | ``setting = 'transition'`` : gardé, mais exclu en Gold |
| (aucun contrôle)                             | bornes physiques, dédoublonnage, détection des trous  |
"""

from __future__ import annotations

import csv
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from .config import CANONICAL_UNITS, PHYSICAL_BOUNDS

DEFAULT_SENSOR_ID = "douala-res-01"
DEFAULT_TZ = "Africa/Douala"  # UTC+1, pas d'heure d'été

# Alias de colonnes (noms déjà « nettoyés » par bronze.sanitize_column_name)
COLUMN_ALIASES: dict[str, list[str]] = {
    "pm25": ["pm2_5_ug_m3", "pm2_5", "pm25"],
    "pm10": ["pm10_ug_m3", "pm10"],
    "particles": ["particles_per_l", "particles"],
    "aqi_device": ["aqi"],
    "hcho": ["hcho_mg_m3", "hcho"],
    "tvoc": ["tvoc_mg_m3", "tvoc"],
    "temperature": ["temp", "temperature"],
    "humidity": ["humi_rh", "humi", "humidity"],
}
MEASURE_COLUMNS = list(COLUMN_ALIASES)

TIMESTAMP_FORMATS = [
    "yyyy-MM-dd HH:mm:ss",
    "yyyy/MM/dd HH:mm:ss",
    "dd/MM/yyyy HH:mm:ss",
    "yyyy-MM-dd HH:mm",
    "dd/MM/yyyy HH:mm",
]

LEGACY_LOCATION_MAP = {"Intérieur": "indoor", "Interieur": "indoor", "Extérieur": "outdoor", "Exterieur": "outdoor"}

SILVER_COLUMNS = [
    "station_key",
    "sensor_id",
    "ts_utc",
    "ts_local",
    "date_local",
    "parameter",
    "value",
    "unit",
    "setting",
    "quality_flag",
    "ts_corrected",
    "source_format",
    "_source_file",
    "_ingested_at",
]


def _first_existing(df: DataFrame, names: list[str]):
    """Coalesce de tous les alias présents : après ``unionByName`` des différents formats
    d'export, une même mesure peut se trouver dans l'une OU l'autre colonne."""
    present = [F.col(n) for n in names if n in df.columns]
    if not present:
        return F.lit(None).cast("string")
    return present[0] if len(present) == 1 else F.coalesce(*present)


def parse_timestamp(col: str = "date"):
    return F.coalesce(*[F.try_to_timestamp(F.trim(F.col(col)), F.lit(fmt)) for fmt in TIMESTAMP_FORMATS])


def standardize(bronze: DataFrame, sensor_id: str = DEFAULT_SENSOR_ID) -> DataFrame:
    """Format large typé : une ligne par horodatage, une colonne par mesure."""
    cols = [_first_existing(bronze, aliases).alias(f"_raw_{name}") for name, aliases in COLUMN_ALIASES.items()]
    df = bronze.select(
        F.col("date").alias("_raw_date"),
        _first_existing(bronze, ["tempunit"]).alias("_raw_tempunit"),
        _first_existing(bronze, ["location"]).alias("_raw_location"),
        *cols,
        "_source_file",
        "_ingested_at",
    )
    for name in MEASURE_COLUMNS:
        df = df.withColumn(name, F.expr(f"try_cast(_raw_{name} AS DOUBLE)"))
    df = (
        df.withColumn("sensor_id", F.lit(sensor_id))
        .withColumn("ts_raw", parse_timestamp("_raw_date"))
        .withColumn(
            "source_format",
            F.when(F.col("_raw_location").isNotNull(), F.lit("legacy_cleaned")).otherwise(F.lit("device_export")),
        )
    )
    # Température en °F → °C si l'unité l'indique
    df = df.withColumn(
        "temperature",
        F.when(F.upper(F.col("_raw_tempunit")) == "F", (F.col("temperature") - 32) * 5 / 9).otherwise(
            F.col("temperature")
        ),
    )
    return df


def correct_clock(df: DataFrame) -> DataFrame:
    """Correction d'horloge : le capteur repart parfois en 2025 après une coupure.
    La date du nom de fichier (ex. ``2026_04_24_...csv``) fait foi pour l'année."""
    file_year = F.regexp_extract(F.col("_source_file"), r"(20\d{2})[_-](\d{2})[_-](\d{2})", 1)
    df = df.withColumn("_file_year", F.when(file_year != "", file_year.cast("int")))
    needs_fix = F.col("_file_year").isNotNull() & (F.year("ts_raw") != F.col("_file_year"))
    return df.withColumn("ts_corrected", F.coalesce(needs_fix, F.lit(False))).withColumn(
        "ts_local",
        F.when(needs_fix, F.expr("ts_raw + make_interval(_file_year - year(ts_raw))")).otherwise(F.col("ts_raw")),
    )


def load_schedule(spark: SparkSession, conf_dir: str) -> DataFrame:
    """Planning intérieur/extérieur versionné dans ``conf/douala_location_schedule.csv``.
    Lu avec le module csv de Python : fonctionne avec un chemin du workspace
    Databricks comme en local, sans dépendre du système de fichiers Spark."""
    path = os.path.join(conf_dir, "douala_location_schedule.csv")
    with open(path, encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    df = spark.createDataFrame(rows)
    return df.select(
        "sensor_id",
        F.to_timestamp("start_local").alias("start_local"),
        F.to_timestamp("end_local").alias("end_local"),
        "setting",
    )


def assign_setting(df: DataFrame, schedule: DataFrame) -> DataFrame:
    """Jointure par intervalle [début, fin[ avec le planning (broadcast : petite table)."""
    s = schedule.alias("s")
    joined = df.alias("d").join(
        F.broadcast(s),
        (F.col("d.sensor_id") == F.col("s.sensor_id"))
        & (F.col("d.ts_local") >= F.col("s.start_local"))
        & (F.col("d.ts_local") < F.col("s.end_local")),
        "left",
    )
    legacy = F.col("d._raw_location")
    mapping = F.create_map(*[x for kv in LEGACY_LOCATION_MAP.items() for x in (F.lit(kv[0]), F.lit(kv[1]))])
    setting = F.coalesce(F.col("s.setting"), mapping[legacy], F.lit("unknown"))
    return joined.select("d.*", setting.alias("setting"))


def to_long(df: DataFrame, tz: str = DEFAULT_TZ) -> DataFrame:
    long = df.unpivot(
        ids=[
            "sensor_id",
            "ts_local",
            "ts_corrected",
            "setting",
            "source_format",
            "_source_file",
            "_ingested_at",
        ],
        values=MEASURE_COLUMNS,
        variableColumnName="parameter",
        valueColumnName="value",
    ).where(F.col("value").isNotNull())
    unit_map = F.create_map(*[x for kv in CANONICAL_UNITS.items() for x in (F.lit(kv[0]), F.lit(kv[1]))])
    return (
        long.withColumn("ts_utc", F.to_utc_timestamp("ts_local", tz))
        .withColumn("date_local", F.to_date("ts_local"))
        .withColumn("unit", unit_map[F.col("parameter")])
        .withColumn("station_key", F.concat(F.lit("personal-"), F.col("sensor_id")))
    )


def flag_quality(df: DataFrame) -> DataFrame:
    cond = None
    for p, (lo, hi) in PHYSICAL_BOUNDS.items():
        c = (F.col("parameter") == p) & ((F.col("value") < lo) | (F.col("value") > hi))
        cond = c if cond is None else (cond | c)
    return df.withColumn("quality_flag", F.when(cond, F.lit("out_of_range")).otherwise(F.lit("ok")))


def deduplicate(df: DataFrame) -> DataFrame:
    """Une seule valeur par (capteur, instant, paramètre). Priorité à l'export brut du
    capteur sur l'ancien CSV nettoyé, puis à l'ingestion la plus récente."""
    w = Window.partitionBy("sensor_id", "ts_utc", "parameter").orderBy(
        F.when(F.col("source_format") == "device_export", 0).otherwise(1),
        F.col("_ingested_at").desc(),
        F.col("_source_file").desc(),
    )
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def transform(
    bronze: DataFrame, schedule: DataFrame, sensor_id: str = DEFAULT_SENSOR_ID
) -> tuple[DataFrame, DataFrame]:
    """Bronze → (silver, quarantaine)."""
    std = standardize(bronze, sensor_id)
    quarantine = std.where(F.col("ts_raw").isNull()).select(
        "_raw_date",
        "_source_file",
        "_ingested_at",
        F.lit("timestamp illisible").alias("reason"),
    )
    good = correct_clock(std.where(F.col("ts_raw").isNotNull()))
    good = assign_setting(good, schedule)
    silver = deduplicate(flag_quality(to_long(good)))
    return silver.select(*SILVER_COLUMNS), quarantine


def detect_gaps(df: DataFrame, station_col: str, ts_col: str, expected_seconds: int, factor: int = 3) -> DataFrame:
    """Trous de mesure : écart entre deux horodatages consécutifs > factor × pas attendu.
    Exemple réel : le 1er mai 2026, aucune mesure entre 07:47 et 08:22."""
    ts = df.select(station_col, ts_col).distinct()
    w = Window.partitionBy(station_col).orderBy(ts_col)
    return (
        ts.withColumn("gap_start", F.lag(ts_col).over(w))
        .withColumn("gap_end", F.col(ts_col))
        .withColumn("gap_seconds", F.col("gap_end").cast("long") - F.col("gap_start").cast("long"))
        .where(F.col("gap_seconds") > expected_seconds * factor)
        .withColumn("gap_minutes", F.round(F.col("gap_seconds") / 60, 1))
        .withColumn("missing_points_est", (F.col("gap_seconds") / expected_seconds - 1).cast("int"))
        .select(station_col, "gap_start", "gap_end", "gap_minutes", "missing_points_est")
    )
