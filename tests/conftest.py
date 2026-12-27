import os
import sys

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "src"))
SAMPLE = os.path.join(ROOT, "data", "sample")
CONF = os.path.join(ROOT, "conf")


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from aq_lakehouse.spark_local import get_local_spark

    s = get_local_spark(str(tmp_path_factory.mktemp("warehouse")))
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def douala_bronze(spark):
    from aq_lakehouse import bronze

    return bronze.drop_metadata(bronze.read_douala_batch(spark, os.path.join(SAMPLE, "douala"))).cache()


@pytest.fixture(scope="session")
def douala_silver(spark, douala_bronze):
    from aq_lakehouse import silver_douala

    schedule = silver_douala.load_schedule(spark, CONF)
    silver, _ = silver_douala.transform(douala_bronze, schedule)
    return silver.cache()


@pytest.fixture(scope="session")
def openaq_silver(spark):
    from aq_lakehouse import bronze, silver_openaq

    b = bronze.drop_metadata(bronze.read_openaq_batch(spark, os.path.join(SAMPLE, "openaq")))
    silver, _ = silver_openaq.transform(b)
    return silver.cache()
