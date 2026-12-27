"""SparkSession locale avec Delta Lake (tests, CI, démo). Inutile sur Databricks."""

from __future__ import annotations

import os
import sys


def get_local_spark(warehouse_dir: str, app_name: str = "aq-lakehouse-local"):
    # même interpréteur Python pour le driver et les workers
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", os.path.abspath(warehouse_dir))
        .config("spark.sql.session.timeZone", "UTC")  # identique au serverless Databricks
        .config("spark.sql.ansi.enabled", "true")  # idem : le code doit tolérer le mode ANSI
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={os.path.abspath(warehouse_dir)}")
    )
    jars_dir = os.environ.get("AQ_SPARK_JARS_DIR")  # réseau sans accès Ivy : jars Delta pré-téléchargés
    if jars_dir:
        jars = ",".join(os.path.join(jars_dir, j) for j in sorted(os.listdir(jars_dir)) if j.endswith(".jar"))
        return builder.config("spark.jars", jars).getOrCreate()
    return configure_spark_with_delta_pip(builder).getOrCreate()
