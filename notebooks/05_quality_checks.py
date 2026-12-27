# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Contrôles qualité
# MAGIC Résultats historisés dans `aq_ops.dq_results`. Un contrôle **bloquant** en échec fait
# MAGIC échouer la tâche → le job s'arrête avant l'export (pas de tableau de bord faux).

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from aq_lakehouse.pipeline import run_quality

ck = run_quality(spark, cfg, fail_on_error=False)
display(ck.to_df(spark))
ck.raise_on_error()
