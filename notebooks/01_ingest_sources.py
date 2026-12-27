# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Ingestion des sources externes → Volume `landing`
# MAGIC
# MAGIC | Source | Accès | Contenu |
# MAGIC |---|---|---|
# MAGIC | **OpenAQ** (AWS Open Data) | HTTPS public, sans clé | mesures horaires des stations africaines |
# MAGIC | **Open-Meteo / ERA5** | HTTPS public, sans clé | météo horaire par ville |
# MAGIC
# MAGIC ⚠️ Databricks Free Edition limite l'accès Internet sortant à quelques domaines.
# MAGIC Si ce notebook échoue avec une erreur réseau, lancez le **même code** sur votre PC
# MAGIC (`python scripts/ingest_sources.py …`) puis envoyez les fichiers dans le volume
# MAGIC (`databricks fs cp -r …`) — voir `docs/GUIDE_DATABRICKS.md`, étape 5.
# MAGIC
# MAGIC Prérequis : `conf/openaq_locations.csv` rempli (commande `discover`, à faire sur le PC).

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

import datetime as dt

from aq_lakehouse.ingestion import open_meteo, openaq_archive, openaq_locations

dbutils.widgets.text("start", "2024-01-01", "Début")
dbutils.widgets.text("end", "2025-12-31", "Fin")
dbutils.widgets.text("max_stations", "0", "Nb max de stations (0 = toutes)")
start = dt.date.fromisoformat(dbutils.widgets.get("start"))
end = dt.date.fromisoformat(dbutils.widgets.get("end"))
max_st = int(dbutils.widgets.get("max_stations"))

ids = openaq_locations.read_location_ids(os.path.join(cfg.conf_dir, "openaq_locations.csv"))
ids = ids[:max_st] if max_st else ids
print(f"{len(ids)} stations OpenAQ — {start} → {end}")

# COMMAND ----------

try:
    openaq_archive.download(ids, start, end, cfg.landing_openaq, workers=16)
except Exception as e:  # réseau sortant bloqué (Free Edition) → plan B : ingestion depuis le PC
    print(f"❌ Téléchargement impossible depuis Databricks : {e}\n"
          "→ Utilisez scripts/ingest_sources.py sur votre PC (docs/GUIDE_DATABRICKS.md, étape 5).")

# COMMAND ----------

for key, (lat, lon) in sorted(open_meteo.cities_from_conf(cfg.conf_dir).items()):
    try:
        open_meteo.download_city(key, lat, lon, start, end, cfg.landing_weather)
        print(f"✅ {key}")
    except Exception as e:
        print(f"❌ {key}: {e}")
