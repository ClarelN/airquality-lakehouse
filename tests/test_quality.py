import pytest

from aq_lakehouse.quality import Checker, DataQualityError


def test_checker_blocks_on_error_and_tolerates_warnings(spark):
    df = spark.createDataFrame([("a", 1), ("a", 1), ("b", None)], "k string, v int")
    ck = Checker("t")
    ck.not_empty(df, "t")
    ck.unique(df, "t", ["k"], severity="warn")
    ck.no_nulls(df, "t", ["v"], severity="error")
    assert [r.passed for r in ck.results] == [True, False, False]
    assert ck.to_df(spark).count() == 3
    with pytest.raises(DataQualityError):
        ck.raise_on_error()


def test_checker_passes_when_clean(spark):
    df = spark.createDataFrame([("a", 1)], "k string, v int")
    ck = Checker("t")
    ck.unique(df, "t", ["k"])
    ck.no_nulls(df, "t", ["v"])
    ck.raise_on_error()
