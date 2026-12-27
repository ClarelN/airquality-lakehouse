# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze — données brutes + lignage
# MAGIC - **OpenAQ / météo** : Auto Loader (`cloudFiles`, `trigger(availableNow=True)`) → seuls les
# MAGIC   nouveaux fichiers sont lus ; l'état est gardé dans le checkpoint (exactly-once).
# MAGIC - **Capteur Douala** : rechargement complet en batch (quelques Mo, en-têtes variables).
# MAGIC - Toutes les colonnes restent des chaînes ; chaque ligne garde `_source_file` et `_ingested_at`.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from pyspark.sql import functions as F

from aq_lakehouse.pipeline import run_bronze

counts = run_bronze(spark, cfg, streaming=True)
counts

# COMMAND ----------

from functools import reduce

parts = [
    spark.table(cfg.table("bronze", t)).select("_source_system", "_source_file", "_ingested_at")
    for t in counts
]
summary = reduce(lambda a, b: a.unionByName(b), parts).groupBy("_source_system").agg(
    F.count("*").alias("lignes"),
    F.countDistinct("_source_file").alias("fichiers"),
    F.max("_ingested_at").alias("derniere_ingestion"),
)
display(summary)
