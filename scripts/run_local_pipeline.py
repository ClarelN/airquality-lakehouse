"""Exécute TOUT le pipeline en local sur les données d'exemple (``data/sample``).

    python scripts/run_local_pipeline.py            # → ./.local_lakehouse/
    python scripts/run_local_pipeline.py --landing landing   # vos propres fichiers

Prérequis : Java 17+, ``pip install -r requirements-dev.txt``. Sous Windows, préférez
WSL ou directement Databricks (PySpark natif Windows demande winutils.exe).
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "src"))

from aq_lakehouse import pipeline  # noqa: E402
from aq_lakehouse.config import local_config  # noqa: E402
from aq_lakehouse.spark_local import get_local_spark  # noqa: E402


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--workdir", default=os.path.join(ROOT, ".local_lakehouse"))
    p.add_argument(
        "--landing",
        default=os.path.join(ROOT, "data", "sample"),
        help="Dossier contenant douala/, openaq/ et (optionnel) weather/",
    )
    p.add_argument("--clean", action="store_true", help="Repartir de zéro")
    a = p.parse_args()

    if a.clean and os.path.exists(a.workdir):
        shutil.rmtree(a.workdir)
    cfg = local_config(a.workdir)
    cfg = cfg.__class__(**{**cfg.__dict__, "landing_root": os.path.abspath(a.landing)})

    spark = get_local_spark(os.path.join(a.workdir, "warehouse"))
    t0 = time.time()
    pipeline.run_bronze(spark, cfg, streaming=False)
    pipeline.run_silver(spark, cfg)
    pipeline.run_gold(spark, cfg)
    pipeline.run_quality(spark, cfg, fail_on_error=True)
    files = pipeline.run_exports(spark, cfg)
    print(f"\n{len(files)} exports CSV dans {cfg.export_root} — pipeline terminé en {time.time() - t0:.0f} s")
    spark.stop()


if __name__ == "__main__":
    main()
