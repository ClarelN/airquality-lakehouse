"""Couche BRONZE : données brutes, telles que reçues, + métadonnées de lignage.

Principes :
- aucune règle métier ici (pas de filtrage, pas de cast) → on peut toujours rejouer Silver ;
- toutes les colonnes sont des chaînes : un fichier mal formé ne casse pas l'ingestion ;
- chaque ligne porte son fichier source et son horodatage d'ingestion (traçabilité) ;
- sur Databricks, ingestion incrémentale via Auto Loader (``cloudFiles``) ;
  en local / CI, lecture batch des mêmes fichiers avec la même fonction de normalisation.
"""

from __future__ import annotations

import re

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

OPENAQ_RAW_SCHEMA = T.StructType(
    [
        T.StructField("location_id", T.StringType()),
        T.StructField("sensors_id", T.StringType()),
        T.StructField("location", T.StringType()),
        T.StructField("datetime", T.StringType()),
        T.StructField("lat", T.StringType()),
        T.StructField("lon", T.StringType()),
        T.StructField("parameter", T.StringType()),
        T.StructField("units", T.StringType()),
        T.StructField("value", T.StringType()),
    ]
)


def sanitize_column_name(name: str) -> str:
    """``'PM2.5(ug/m3)'`` → ``'pm2_5_ug_m3'``. Delta refuse les espaces, parenthèses, etc."""
    clean = re.sub(r"[^0-9a-zA-Z]+", "_", name.strip()).strip("_").lower()
    return clean or "col"


def sanitize_columns(df: DataFrame) -> DataFrame:
    seen: dict[str, int] = {}
    cols = []
    for c in df.columns:
        if c.startswith("_"):  # colonnes techniques (_metadata, _rescued_data…)
            cols.append(F.col(f"`{c}`"))
            continue
        new = sanitize_column_name(c)
        if new in seen:
            seen[new] += 1
            new = f"{new}_{seen[new]}"
        else:
            seen[new] = 0
        cols.append(F.col(f"`{c}`").alias(new))
    return df.select(*cols)


def add_lineage(df: DataFrame, source_system: str) -> DataFrame:
    """Ajoute les colonnes de lignage à partir de la colonne cachée ``_metadata``
    (disponible en batch comme en streaming, Spark ≥ 3.3 / Databricks)."""
    return (
        df.withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_file_modified_at", F.col("_metadata.file_modification_time"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_system", F.lit(source_system))
    )


# ──────────────────────────────────────────────────────────────────────────────
# Lecteurs batch (local, CI, ou re-traitement complet sur Databricks)
# ──────────────────────────────────────────────────────────────────────────────


def read_douala_batch(spark: SparkSession, path: str) -> DataFrame:
    """Lit tous les CSV du capteur (exports bruts *et* ancien format nettoyé).
    Les en-têtes diffèrent d'un export à l'autre : on lit chaque fichier en
    chaînes puis on aligne par nom (``unionByName(allowMissingColumns=True)``)."""
    df = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .option("recursiveFileLookup", True)
        .option("pathGlobFilter", "*.[cC][sS][vV]")
        .option("mode", "PERMISSIVE")
        .csv(path)
    )
    # _metadata.file_path plutôt que input_file_name() (non supporté sur serverless)
    files = [r[0] for r in df.select("_metadata.file_path").distinct().collect()]
    if len(files) <= 1:
        return add_lineage(sanitize_columns(df.select("*", "_metadata")), "douala_sensor")
    # En-têtes hétérogènes : lecture fichier par fichier puis alignement par nom
    parts = []
    for f in sorted(files):
        part = spark.read.option("header", True).option("inferSchema", False).csv(f)
        parts.append(add_lineage(sanitize_columns(part.select("*", "_metadata")), "douala_sensor"))
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p, allowMissingColumns=True)
    return out


def read_openaq_batch(spark: SparkSession, path: str) -> DataFrame:
    df = (
        spark.read.option("header", True)
        .option("recursiveFileLookup", True)
        .option("pathGlobFilter", "*.csv.gz")
        .schema(OPENAQ_RAW_SCHEMA)
        .csv(path)
    )
    return add_lineage(df.select("*", "_metadata"), "openaq")


def read_weather_batch(spark: SparkSession, path: str) -> DataFrame:
    df = (
        spark.read.option("multiLine", True)
        .option("recursiveFileLookup", True)
        .option("pathGlobFilter", "*.json")
        .json(path)
    )
    return add_lineage(df.select("*", "_metadata"), "open_meteo")


# ──────────────────────────────────────────────────────────────────────────────
# Lecteurs streaming Auto Loader (Databricks uniquement)
# ──────────────────────────────────────────────────────────────────────────────


def autoloader_stream(
    spark: SparkSession,
    path: str,
    fmt: str,
    schema_location: str,
    source_system: str,
    schema: T.StructType | None = None,
    extra_options: dict[str, str] | None = None,
) -> DataFrame:
    """Flux Auto Loader : ne lit que les nouveaux fichiers, garde l'historique des
    fichiers traités dans le checkpoint (exactly-once) et gère l'évolution de schéma."""
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", fmt)
        .option("cloudFiles.schemaLocation", schema_location)
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns" if schema is None else "none")
        .option("rescuedDataColumn", "_rescued_data")
    )
    if fmt == "csv":
        reader = reader.option("header", "true")
    for k, v in (extra_options or {}).items():
        reader = reader.option(k, v)
    if schema is not None:
        reader = reader.schema(schema)
    df = reader.load(path).select("*", "_metadata")
    if fmt == "csv":
        df = sanitize_columns(df)
    return add_lineage(df, source_system)


def drop_metadata(df: DataFrame) -> DataFrame:
    return df.drop("_metadata")
