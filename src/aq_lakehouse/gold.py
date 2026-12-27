"""Couche GOLD : tables métier prêtes pour Power BI (schéma en étoile).

Faits : ``fact_hourly``, ``fact_daily``, ``fact_weather_daily``
Dimensions : ``dim_station``, ``dim_parameter``, ``dim_date``
Analyses : ``city_monthly``, ``anomalies_hourly``, ``douala_pollution_episodes``,
``douala_indoor_outdoor``, ``sensor_gaps``
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from .config import (
    AQI_BREAKPOINTS,
    AQI_CATEGORIES_FR,
    CANONICAL_UNITS,
    EXPECTED_INTERVAL_SECONDS,
    MIN_HOURLY_COMPLETENESS,
    MIN_VALID_HOURS_PER_DAY,
    PARAMETER_LABELS_FR,
    SETTING_LABELS_FR,
    WHO_2021_GUIDELINES,
)

ANALYSABLE_SETTINGS = ("indoor", "outdoor", "unknown")


# ──────────────────────────────────────────────────────────────────────────────
# Indices
# ──────────────────────────────────────────────────────────────────────────────


def aqi_expr(parameter: str, conc: F.Column) -> F.Column:
    """Interpolation linéaire US EPA : I = (Ih−Il)/(Ch−Cl) × (C−Cl) + Il.
    Concentration tronquée (0,1 µg/m³ pour PM2.5, 1 µg/m³ pour PM10)."""
    c = F.floor(conc * 10) / 10 if parameter == "pm25" else F.floor(conc)
    expr = None
    for c_lo, c_hi, i_lo, i_hi in AQI_BREAKPOINTS[parameter]:
        val = F.round((i_hi - i_lo) / (c_hi - c_lo) * (c - c_lo) + i_lo).cast("int")
        cond = (c >= c_lo) & (c <= c_hi)
        expr = F.when(cond, val) if expr is None else expr.when(cond, val)
    top = AQI_BREAKPOINTS[parameter][-1][1]
    return expr.when(c > top, F.lit(500))


def aqi_category_expr(aqi: F.Column) -> F.Column:
    expr = None
    for lo, hi, label in AQI_CATEGORIES_FR:
        cond = (aqi >= lo) & (aqi <= hi)
        expr = F.when(cond, label) if expr is None else expr.when(cond, label)
    return expr


# ──────────────────────────────────────────────────────────────────────────────
# Faits
# ──────────────────────────────────────────────────────────────────────────────


def build_fact_hourly(measurements: DataFrame) -> DataFrame:
    """Agrégation horaire + taux de complétude (nb de mesures / nb attendu)."""
    expected = F.create_map(
        *[
            x
            for kv in {"personal_sensor": 3600 // EXPECTED_INTERVAL_SECONDS["douala_sensor"], "openaq": 1}.items()
            for x in (F.lit(kv[0]), F.lit(kv[1]))
        ]
    )
    df = measurements.where((F.col("quality_flag") == "ok") & F.col("setting").isin(*ANALYSABLE_SETTINGS))
    df = df.withColumn("hour_local", F.date_trunc("hour", "period_start_local"))
    agg = df.groupBy("station_key", "source", "setting", "parameter", "unit", "hour_local").agg(
        F.avg("value").alias("value_avg"),
        F.min("value").alias("value_min"),
        F.max("value").alias("value_max"),
        F.count("value").alias("n_obs"),
    )
    return (
        agg.withColumn("completeness", F.least(F.lit(1.0), F.col("n_obs") / expected[F.col("source")]))
        .withColumn("is_valid_hour", F.col("completeness") >= MIN_HOURLY_COMPLETENESS)
        .withColumn("date_local", F.to_date("hour_local"))
        .withColumn("hour_of_day", F.hour("hour_local"))
        .withColumn("value_avg", F.round("value_avg", 3))
    )


def build_fact_daily(fact_hourly: DataFrame, dim_station: DataFrame) -> DataFrame:
    """Moyenne journalière sur les heures valides, conformité OMS et AQI.
    Une journée n'est « réglementaire » que si ≥ 18 h valides ; sinon l'indicateur
    OMS reste NULL (on n'affirme pas un dépassement sur une journée incomplète)."""
    who24 = F.create_map(
        *[x for p, g in WHO_2021_GUIDELINES.items() if g.get("24h") for x in (F.lit(p), F.lit(g["24h"]))]
    )
    valid = fact_hourly.where("is_valid_hour")
    daily = valid.groupBy("station_key", "source", "setting", "parameter", "unit", "date_local").agg(
        F.round(F.avg("value_avg"), 3).alias("daily_mean"),
        F.round(F.max("value_max"), 3).alias("daily_max"),
        F.round(F.min("value_min"), 3).alias("daily_min"),
        F.count("*").alias("n_valid_hours"),
    )
    daily = (
        daily.withColumn("is_valid_day", F.col("n_valid_hours") >= MIN_VALID_HOURS_PER_DAY)
        .withColumn("who_24h_limit", who24[F.col("parameter")])
        .withColumn("ratio_to_who", F.round(F.col("daily_mean") / F.col("who_24h_limit"), 2))
        .withColumn(
            "exceeds_who_24h",
            F.when(
                F.col("is_valid_day") & F.col("who_24h_limit").isNotNull(), F.col("daily_mean") > F.col("who_24h_limit")
            ),
        )
        .withColumn(
            "aqi",
            F.when(F.col("parameter") == "pm25", aqi_expr("pm25", F.col("daily_mean"))).when(
                F.col("parameter") == "pm10", aqi_expr("pm10", F.col("daily_mean"))
            ),
        )
        .withColumn("aqi_category", aqi_category_expr(F.col("aqi")))
    )
    stations = dim_station.select("station_key", "city_key", "country_code")
    return daily.join(stations, "station_key", "left").withColumn(
        "city_date_key", F.concat_ws("|", "city_key", F.col("date_local").cast("string"))
    )


def build_fact_weather_daily(weather_silver: DataFrame, tz_by_city: DataFrame | None = None) -> DataFrame:
    df = weather_silver.withColumn("date_local", F.to_date("ts_utc"))
    if tz_by_city is not None:
        df = df.join(tz_by_city, "city_key", "left").withColumn(
            "date_local", F.to_date(F.from_utc_timestamp("ts_utc", F.coalesce("timezone", F.lit("UTC"))))
        )
    return (
        df.groupBy("city_key", "date_local")
        .agg(
            F.round(F.avg("temperature_c"), 1).alias("temp_mean_c"),
            F.round(F.max("temperature_c"), 1).alias("temp_max_c"),
            F.round(F.avg("humidity_pct"), 1).alias("humidity_mean_pct"),
            F.round(F.sum("precipitation_mm"), 1).alias("precip_total_mm"),
            F.round(F.avg("wind_speed_kmh"), 1).alias("wind_mean_kmh"),
        )
        .withColumn("is_rainy_day", F.col("precip_total_mm") >= 1.0)
        .withColumn("city_date_key", F.concat_ws("|", "city_key", F.col("date_local").cast("string")))
    )


# ──────────────────────────────────────────────────────────────────────────────
# Dimensions
# ──────────────────────────────────────────────────────────────────────────────


def build_dim_parameter(spark: SparkSession) -> DataFrame:
    rows = []
    for p, unit in CANONICAL_UNITS.items():
        g = WHO_2021_GUIDELINES.get(p, {})
        rows.append((p, PARAMETER_LABELS_FR.get(p, p), unit, g.get("24h"), g.get("annual"), p in ("pm25", "pm10")))
    return spark.createDataFrame(
        rows, "parameter string, label_fr string, unit string, who_24h double, who_annual double, has_aqi boolean"
    )


def build_dim_date(spark: SparkSession, start: str, end: str) -> DataFrame:
    mois = [
        "janvier",
        "février",
        "mars",
        "avril",
        "mai",
        "juin",
        "juillet",
        "août",
        "septembre",
        "octobre",
        "novembre",
        "décembre",
    ]
    jours = ["lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche"]
    month_map = F.create_map(*[x for i, m in enumerate(mois, 1) for x in (F.lit(i), F.lit(m))])
    day_map = F.create_map(*[x for i, d in enumerate(jours, 1) for x in (F.lit(i), F.lit(d))])
    df = spark.sql(f"SELECT explode(sequence(to_date('{start}'), to_date('{end}'), interval 1 day)) AS date")
    dow = ((F.dayofweek("date") + 5) % 7) + 1  # 1 = lundi
    return (
        df.withColumn("year", F.year("date"))
        .withColumn("month", F.month("date"))
        .withColumn("month_name_fr", month_map[F.month("date")])
        .withColumn("year_month", F.date_format("date", "yyyy-MM"))
        .withColumn("day_of_week", dow)
        .withColumn("day_name_fr", day_map[dow])
        .withColumn("is_weekend", dow >= 6)
        # Saisons au Cameroun (littoral) : sèche ≈ nov.–mars, pluies ≈ avr.–oct.
        .withColumn(
            "season_cm",
            F.when(F.month("date").isin(11, 12, 1, 2, 3), "Saison sèche").otherwise("Saison des pluies"),
        )
    )


def build_dim_setting(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(list(SETTING_LABELS_FR.items()), "setting string, setting_label_fr string")


# ──────────────────────────────────────────────────────────────────────────────
# Analyses
# ──────────────────────────────────────────────────────────────────────────────


def build_city_monthly(fact_daily: DataFrame, dim_station: DataFrame) -> DataFrame:
    """Comparaison entre villes : moyenne mensuelle, P95, % de jours > OMS, classement."""
    d = fact_daily.where("is_valid_day AND setting = 'outdoor'").join(
        dim_station.select("station_key", "city", "country_name"), "station_key"
    )
    agg = d.groupBy(
        "country_code",
        "country_name",
        "city",
        "city_key",
        "parameter",
        F.date_format("date_local", "yyyy-MM").alias("year_month"),
    ).agg(
        F.round(F.avg("daily_mean"), 2).alias("monthly_mean"),
        F.round(F.percentile_approx("daily_mean", 0.95), 2).alias("p95_daily_mean"),
        F.countDistinct("date_local").alias("n_valid_days"),
        F.countDistinct("station_key").alias("n_stations"),
        F.round(100 * F.avg(F.col("exceeds_who_24h").cast("int")), 1).alias("pct_days_above_who"),
    )
    w = Window.partitionBy("parameter", "year_month").orderBy(F.col("monthly_mean").desc())
    return agg.withColumn("rank_most_polluted", F.dense_rank().over(w))


def build_anomalies_hourly(fact_hourly: DataFrame, z_threshold: float = 3.0, baseline_days: int = 7) -> DataFrame:
    """Détection d'anomalies : score z de chaque heure par rapport aux 7 jours
    précédents de la même station (fenêtre glissante temporelle, heure courante exclue)."""
    df = fact_hourly.where("is_valid_hour").withColumn("_t", F.col("hour_local").cast("long"))
    w = Window.partitionBy("station_key", "setting", "parameter").orderBy("_t").rangeBetween(-baseline_days * 86400, -1)
    df = (
        df.withColumn("baseline_mean", F.avg("value_avg").over(w))
        .withColumn("baseline_std", F.stddev("value_avg").over(w))
        .withColumn("baseline_n", F.count("value_avg").over(w))
        .withColumn("z_score", (F.col("value_avg") - F.col("baseline_mean")) / F.col("baseline_std"))
    )
    return df.where(
        (F.col("baseline_n") >= 24) & (F.col("baseline_std") > 0) & (F.col("z_score") > z_threshold)
    ).select(
        "station_key",
        "setting",
        "parameter",
        "hour_local",
        "date_local",
        "value_avg",
        F.round("baseline_mean", 3).alias("baseline_mean"),
        F.round("z_score", 2).alias("z_score"),
    )


def build_pollution_episodes(
    minute_measurements: DataFrame,
    parameter: str = "pm25",
    factor: float = 3.0,
    min_level: float = 35.5,
    baseline_minutes: int = 60,
    max_gap_minutes: int = 3,
) -> DataFrame:
    """Épisodes de pollution à la minute (capteur personnel) :
    1. ligne de base = médiane glissante des 60 minutes précédentes ;
    2. minute « en pic » si valeur > max(3 × base, 35,5 µg/m³ = seuil AQI « sensibles ») ;
    3. sessionisation : les minutes en pic séparées de ≤ 3 min forment un même épisode.
    Exemple réel : 1er mai 2026 vers 10 h, PM2.5 ≈ 400 µg/m³ (AQI 500) pendant ~8 min."""
    m = minute_measurements.where(
        (F.col("parameter") == parameter)
        & (F.col("quality_flag") == "ok")
        & F.col("setting").isin(*ANALYSABLE_SETTINGS)
    ).withColumn("_t", F.col("ts_local").cast("long"))
    w_base = Window.partitionBy("station_key").orderBy("_t").rangeBetween(-baseline_minutes * 60, -1)
    m = m.withColumn("baseline", F.percentile_approx("value", 0.5).over(w_base))
    m = m.withColumn(
        "is_peak",
        F.col("baseline").isNotNull() & (F.col("value") > F.greatest(F.col("baseline") * factor, F.lit(min_level))),
    )
    peaks = m.where("is_peak")
    w = Window.partitionBy("station_key").orderBy("_t")
    peaks = peaks.withColumn(
        "_new",
        F.when(
            F.lag("_t").over(w).isNull() | ((F.col("_t") - F.lag("_t").over(w)) > max_gap_minutes * 60), 1
        ).otherwise(0),
    ).withColumn("episode_seq", F.sum("_new").over(w.rowsBetween(Window.unboundedPreceding, 0)))
    ep = peaks.groupBy("station_key", "episode_seq").agg(
        F.min("ts_local").alias("start_local"),
        F.max("ts_local").alias("end_local"),
        F.count("*").alias("n_minutes"),
        F.round(F.max("value"), 1).alias("peak_value"),
        F.round(F.avg("value"), 1).alias("mean_value"),
        F.round(F.first("baseline"), 1).alias("baseline_before"),
        F.first("setting").alias("setting"),
    )
    return (
        ep.withColumn("parameter", F.lit(parameter))
        .withColumn(
            "duration_min", ((F.col("end_local").cast("long") - F.col("start_local").cast("long")) / 60 + 1).cast("int")
        )
        .withColumn("peak_over_baseline", F.round(F.col("peak_value") / F.col("baseline_before"), 1))
        .withColumn("date_local", F.to_date("start_local"))
        .withColumn("episode_id", F.concat_ws("-", "station_key", F.date_format("start_local", "yyyyMMddHHmm")))
        .drop("episode_seq")
    )


def build_indoor_outdoor(measurements: DataFrame) -> DataFrame:
    """Ratio Intérieur/Extérieur (I/E) par jour et polluant — repris du notebook de recherche.
    Calculé à la minute (et non à l'heure) : avec l'alternance 2 h / 2 h décalée de 42 min,
    aucune heure pleine n'est entièrement intérieure ou extérieure.
    I/E > 1,1 : source intérieure dominante ; < 0,9 : pollution venant de l'extérieur."""
    df = measurements.where(
        (F.col("source") == "personal_sensor")
        & (F.col("quality_flag") == "ok")
        & F.col("setting").isin("indoor", "outdoor")
    )
    p = (
        df.groupBy("station_key", "date_local", "parameter")
        .pivot("setting", ["indoor", "outdoor"])
        .agg(F.avg("value").alias("mean"), F.count("value").alias("n"))
        .where(F.col("indoor_mean").isNotNull() & F.col("outdoor_mean").isNotNull() & (F.col("outdoor_mean") > 0))
    )
    ratio = F.round(F.col("indoor_mean") / F.col("outdoor_mean"), 3)
    return p.select(
        "station_key",
        "date_local",
        "parameter",
        F.round("indoor_mean", 3).alias("mean_indoor"),
        F.round("outdoor_mean", 3).alias("mean_outdoor"),
        F.col("indoor_n").alias("n_minutes_indoor"),
        F.col("outdoor_n").alias("n_minutes_outdoor"),
        ratio.alias("ratio_ie"),
        F.when(ratio > 1.1, "Intérieur > Extérieur")
        .when(ratio < 0.9, "Extérieur > Intérieur")
        .otherwise("Équilibré")
        .alias("interpretation"),
    )
