"""Test de bout en bout : landing → bronze → silver → gold → qualité → exports CSV."""

import os

from aq_lakehouse import pipeline
from aq_lakehouse.config import local_config

from .conftest import SAMPLE


def test_full_pipeline_is_idempotent(spark, tmp_path):
    cfg = local_config(str(tmp_path))
    cfg = cfg.__class__(**{**cfg.__dict__, "landing_root": SAMPLE})
    for _ in range(2):  # deux exécutions → mêmes résultats (MERGE, pas de doublons)
        pipeline.run_bronze(spark, cfg, streaming=False)
        pipeline.run_silver(spark, cfg)
        pipeline.run_gold(spark, cfg)
    ck = pipeline.run_quality(spark, cfg, fail_on_error=True)
    assert all(r.passed for r in ck.results if r.severity == "error")
    n = spark.table(cfg.table("silver", "douala_measurements")).count()
    assert (
        n
        == spark.table(cfg.table("silver", "douala_measurements"))
        .dropDuplicates(["sensor_id", "ts_utc", "parameter"])
        .count()
    )
    files = pipeline.run_exports(spark, cfg)
    assert len(files) == len(pipeline.GOLD_TABLES) + 1 and all(os.path.getsize(f) > 0 for f in files)
