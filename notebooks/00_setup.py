# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Mise en place
# MAGIC Crée les schémas `aq_bronze`, `aq_silver`, `aq_gold`, `aq_ops` et les volumes
# MAGIC (`landing`, `checkpoints`, `exports`), puis copie les données d'exemple du dépôt
# MAGIC dans la zone d'atterrissage pour pouvoir lancer le pipeline immédiatement.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

import shutil

from aq_lakehouse.io import ensure_schemas

ensure_schemas(spark, cfg)
display(spark.sql(f"SHOW SCHEMAS IN {CATALOG} LIKE 'aq_*'"))

# COMMAND ----------

dbutils.widgets.dropdown("copy_sample_data", "true", ["true", "false"], "Copier les données d'exemple")
if dbutils.widgets.get("copy_sample_data") == "true":
    for sub in ("douala", "openaq"):
        src = os.path.join(REPO_ROOT, "data", "sample", sub)
        dst = os.path.join(cfg.landing_root, sub)
        shutil.copytree(src, dst, dirs_exist_ok=True)
        print(f"{src} → {dst}")

display(dbutils.fs.ls(cfg.landing_root))
