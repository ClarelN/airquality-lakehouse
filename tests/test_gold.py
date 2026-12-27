import os

import pandas as pd
import pytest
from pyspark.sql import functions as F

from aq_lakehouse import gold, silver_common

from .conftest import CONF, SAMPLE


@pytest.fixture(scope="module")
def measurements(douala_silver, openaq_silver):
    return silver_common.unify_measurements(douala_silver, openaq_silver).cache()


@pytest.fixture(scope="module")
def stations(spark, openaq_silver):
    return silver_common.build_dim_station(spark, CONF, openaq_silver)


@pytest.mark.parametrize(
    "conc,expected",
    [
        (0.0, 0),
        (9.0, 50),
        (9.1, 51),
        (35.4, 100),
        (35.5, 101),
        (55.4, 150),
        (125.4, 200),
        (225.4, 300),
        (325.4, 500),
        (900.0, 500),
    ],
)
def test_aqi_pm25_epa_2024(spark, conc, expected):
    df = spark.createDataFrame([(conc,)], "c double")
    assert df.select(gold.aqi_expr("pm25", F.col("c")).alias("a")).first()["a"] == expected


def test_aqi_categories(spark):
    df = spark.createDataFrame([(42,), (75,), (151,), (500,)], "a int")
    cats = [r[0] for r in df.select(gold.aqi_category_expr(F.col("a"))).collect()]
    assert cats == ["Bon", "Modéré", "Mauvais", "Dangereux"]


def test_indoor_outdoor_ratio_matches_research_notebook(measurements):
    """Non-régression : mêmes ratios I/E que la section 6 du notebook pandas."""
    df = pd.read_csv(os.path.join(SAMPLE, "douala", "legacy_CLEANED_AllDays.csv"), parse_dates=["DATE"])
    day = df[df.DATE.dt.day == 25]
    expected = day[day.Location == "Intérieur"]["PM2.5"].mean() / day[day.Location == "Extérieur"]["PM2.5"].mean()
    r = gold.build_indoor_outdoor(measurements).where("date_local = '2026-04-25' AND parameter = 'pm25'").first()
    assert r["ratio_ie"] == pytest.approx(expected, abs=1e-3)
    assert r["interpretation"] == "Intérieur > Extérieur"


def test_hourly_completeness_and_daily_validity(measurements, stations):
    hourly = gold.build_fact_hourly(measurements)
    assert hourly.where("completeness > 1 OR completeness < 0").count() == 0
    daily = gold.build_fact_daily(hourly, stations)
    # 27 avril : capteur intérieur 24 h/24 → journée valide, conformité OMS évaluée
    d27 = daily.where("date_local = '2026-04-27' AND parameter = 'pm25' AND setting = 'indoor'").first()
    assert d27["is_valid_day"] and d27["exceeds_who_24h"] is not None
    # 24 avril : 47 minutes de mesure → journée non valide, pas de verdict OMS
    d24 = daily.where("date_local = '2026-04-24' AND parameter = 'pm25'").first()
    assert not d24["is_valid_day"] and d24["exceeds_who_24h"] is None


def test_openaq_hour_ending_convention(measurements):
    # valeur horodatée 2024-01-01T01:00 (fin de période) → heure 00:00 → jour du 1er janvier
    hourly = gold.build_fact_hourly(measurements.where("source = 'openaq'"))
    assert hourly.agg(F.min("hour_local")).first()[0].hour == 0


def test_pollution_episode_of_may_first_is_detected(measurements):
    ep = gold.build_pollution_episodes(measurements.where("source = 'personal_sensor'"))
    may1 = ep.where("date_local = '2026-05-01'").collect()
    assert len(may1) == 1
    e = may1[0]
    assert e["start_local"].hour == 10 and e["peak_value"] > 400 and e["peak_over_baseline"] > 10


def test_dim_date_french_labels(spark):
    d = gold.build_dim_date(spark, "2026-05-01", "2026-05-03").orderBy("date").collect()
    assert [r["day_name_fr"] for r in d] == ["vendredi", "samedi", "dimanche"]
    assert d[0]["month_name_fr"] == "mai" and d[1]["is_weekend"]


def test_city_key_python_and_spark_agree(spark):
    from aq_lakehouse.ingestion.open_meteo import city_key

    for city, cc in [("Douala", "CM"), ("Yaoundé", "CM"), ("Côte d'Ivoire City", "CI")]:
        spark_key = (
            spark.createDataFrame([(city, cc)], "c string, k string")
            .select(silver_common.city_key(F.col("c"), F.col("k")))
            .first()[0]
        )
        assert spark_key == city_key(city, cc)
