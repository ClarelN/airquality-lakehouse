# Databricks notebook source
# MAGIC %md
# MAGIC ### Configuration commune (appelée par `%run ./_common` dans chaque notebook)
# MAGIC Rend le package `src/aq_lakehouse` importable depuis le dossier Git et construit la configuration.

# COMMAND ----------

import os
import sys

dbutils.widgets.text("catalog", "workspace", "Catalogue Unity Catalog")
CATALOG = dbutils.widgets.get("catalog")

# Dossier Git Databricks : <repo>/notebooks/<ce notebook> → racine du dépôt = dossier parent
REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), ".."))
SRC = os.path.join(REPO_ROOT, "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from aq_lakehouse.config import LakehouseConfig  # noqa: E402

cfg = LakehouseConfig(
    catalog=CATALOG,
    landing_root=f"/Volumes/{CATALOG}/aq_bronze/landing",
    checkpoint_root=f"/Volumes/{CATALOG}/aq_bronze/checkpoints",
    export_root=f"/Volumes/{CATALOG}/aq_gold/exports",
    conf_dir=os.path.join(REPO_ROOT, "conf"),
)
spark.conf.set("spark.sql.session.timeZone", "UTC")
print(f"Dépôt : {REPO_ROOT}\nCatalogue : {CATALOG}\nLanding : {cfg.landing_root}")
