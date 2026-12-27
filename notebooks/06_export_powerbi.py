# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Export pour Power BI
# MAGIC Option A (recommandée) : Power BI Desktop se connecte directement au SQL Warehouse
# MAGIC (connecteur « Databricks »). Option B : ce notebook écrit un CSV par table Gold dans
# MAGIC le volume `aq_gold.exports`, à télécharger depuis Catalog Explorer.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from aq_lakehouse.pipeline import run_exports

for f in run_exports(spark, cfg):
    print(f)
