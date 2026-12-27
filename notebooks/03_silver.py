# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver — nettoyage, typage, conformité
# MAGIC Portage PySpark du notebook de recherche (correction d'horloge 2025→2026, planning
# MAGIC intérieur/extérieur, suppression des valeurs manquantes) + règles d'ingénierie :
# MAGIC bornes physiques, conversions d'unités (ppm/ppb → µg/m³), fuseaux horaires, dédoublonnage,
# MAGIC quarantaine des lignes illisibles, écriture idempotente par `MERGE`.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from aq_lakehouse.pipeline import run_silver

run_silver(spark, cfg)

# COMMAND ----------

# MAGIC %md #### Contrôle rapide

# COMMAND ----------

display(spark.sql(f"""
  SELECT source, setting, parameter, quality_flag, count(*) AS n, round(avg(value), 2) AS moyenne
  FROM {cfg.table('silver', 'measurements')}
  GROUP BY ALL ORDER BY source, parameter, setting
"""))
