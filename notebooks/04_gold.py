# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold — modèle en étoile pour Power BI
# MAGIC | Table | Grain | Usage |
# MAGIC |---|---|---|
# MAGIC | `fact_hourly` | station × paramètre × heure | courbes, profils horaires, complétude |
# MAGIC | `fact_daily` | station × paramètre × jour | conformité OMS 2021, AQI US EPA |
# MAGIC | `city_monthly` | ville × paramètre × mois | classement des villes africaines |
# MAGIC | `douala_pollution_episodes` | épisode | pics à la minute (sessionisation) |
# MAGIC | `douala_indoor_outdoor` | jour × paramètre | ratio I/E |
# MAGIC | `anomalies_hourly` | heure anormale | score z sur 7 jours glissants |
# MAGIC | `sensor_gaps` | trou de mesure | fiabilité du capteur |
# MAGIC | `dim_*` | — | station, paramètre, date, emplacement |

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from aq_lakehouse.pipeline import run_gold

run_gold(spark, cfg)

# COMMAND ----------

display(spark.table(cfg.table("gold", "douala_pollution_episodes")).orderBy("peak_value", ascending=False))
