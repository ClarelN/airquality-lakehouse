"""Entrées/sorties Delta : création des schémas, écriture idempotente (MERGE), exports."""

from __future__ import annotations

import os
import shutil
import uuid

from pyspark.sql import DataFrame, SparkSession

from .config import LakehouseConfig


def is_databricks() -> bool:
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def ensure_schemas(spark: SparkSession, cfg: LakehouseConfig) -> None:
    for layer in ("bronze", "silver", "gold", "ops"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.schema(layer)}")
    if cfg.catalog:  # Unity Catalog : volumes pour les fichiers bruts, checkpoints, exports
        spark.sql(f"CREATE VOLUME IF NOT EXISTS {cfg.schema('bronze')}.landing")
        spark.sql(f"CREATE VOLUME IF NOT EXISTS {cfg.schema('bronze')}.checkpoints")
        spark.sql(f"CREATE VOLUME IF NOT EXISTS {cfg.schema('gold')}.exports")


def table_exists(spark: SparkSession, name: str) -> bool:
    return spark.catalog.tableExists(name)


def overwrite_table(df: DataFrame, name: str, partition_by: list[str] | None = None) -> None:
    w = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition_by:
        w = w.partitionBy(*partition_by)
    w.saveAsTable(name)


def merge_into(
    spark: SparkSession, df: DataFrame, target: str, keys: list[str], partition_by: list[str] | None = None
) -> None:
    """Upsert idempotent : rejouer le pipeline sur les mêmes fichiers ne crée pas de doublons."""
    if not table_exists(spark, target):
        overwrite_table(df, target, partition_by)
        return
    view = f"_src_{uuid.uuid4().hex[:8]}"
    df.createOrReplaceTempView(view)
    on = " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in keys)
    spark.sql(
        f"""
        MERGE INTO {target} t
        USING {view} s
        ON {on}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    spark.catalog.dropTempView(view)


def export_csv(spark: SparkSession, table: str, out_dir: str) -> str:
    """Exporte une table Gold en UN fichier CSV (pour Power BI sans connecteur)."""
    name = table.split(".")[-1]
    tmp = os.path.join(out_dir, f"_tmp_{name}")
    spark.table(table).coalesce(1).write.mode("overwrite").option("header", True).csv(tmp)
    part = next(f for f in os.listdir(tmp) if f.startswith("part-") and f.endswith(".csv"))
    final = os.path.join(out_dir, f"{name}.csv")
    shutil.copyfile(os.path.join(tmp, part), final)
    shutil.rmtree(tmp, ignore_errors=True)
    return final
