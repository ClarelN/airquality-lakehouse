# Databricks notebook source
# MAGIC %md
# MAGIC # 07 · Analyses SQL (vitrine)
# MAGIC Requêtes prêtes à copier dans un tableau de bord Databricks SQL ou à citer en entretien.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

g = lambda t: cfg.table("gold", t)  # noqa: E731

# COMMAND ----------

# MAGIC %md ### Villes africaines les plus exposées aux PM2.5 (moyenne des jours valides)

# COMMAND ----------

display(spark.sql(f"""
  SELECT city, country_name,
         round(avg(monthly_mean), 1)        AS pm25_moyen,
         round(avg(pct_days_above_who), 1)  AS pct_jours_au_dessus_oms,
         sum(n_valid_days)                  AS jours_valides
  FROM {g('city_monthly')} WHERE parameter = 'pm25'
  GROUP BY ALL HAVING jours_valides >= 30
  ORDER BY pm25_moyen DESC
"""))

# COMMAND ----------

# MAGIC %md ### Profil horaire moyen à Douala (intérieur vs extérieur)

# COMMAND ----------

display(spark.sql(f"""
  SELECT hour_of_day, setting, round(avg(value_avg), 1) AS pm25
  FROM {g('fact_hourly')}
  WHERE source = 'personal_sensor' AND parameter = 'pm25' AND setting IN ('indoor', 'outdoor')
  GROUP BY ALL ORDER BY hour_of_day
"""))

# COMMAND ----------

# MAGIC %md ### Effet de la pluie sur les particules (jours pluvieux vs secs)

# COMMAND ----------

display(spark.sql(f"""
  SELECT w.is_rainy_day, d.city_key, round(avg(d.daily_mean), 1) AS pm25_moyen, count(*) AS jours
  FROM {g('fact_daily')} d JOIN {g('fact_weather_daily')} w USING (city_date_key)
  WHERE d.parameter = 'pm25' AND d.is_valid_day
  GROUP BY ALL ORDER BY d.city_key, w.is_rainy_day
"""))
