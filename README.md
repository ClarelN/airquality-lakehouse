# 🌍 Observatoire de la qualité de l'air — Douala & Afrique

**Lakehouse PySpark / Delta Lake sur Databricks, architecture médaillon, contrôles qualité, CI et tableau de bord Power BI.**

Ce projet industrialise une recherche personnelle : un capteur low-cost installé dans une résidence
de **Douala (Cameroun)** mesurait PM2.5, PM10, formaldéhyde (HCHO) et COV totaux (TVOC) toutes les
minutes, à l'intérieur puis à l'extérieur. L'analyse d'origine tenait dans un notebook pandas. Elle devient
ici un **pipeline de données reproductible**. Les mesures sont confrontées à l'**archive publique OpenAQ**
de plusieurs pays africains et à la **météo ERA5**, puis évaluées selon les **lignes directrices OMS 2021**.

> Stack : Databricks (Free Edition, serverless) · PySpark 4 · Delta Lake · Unity Catalog · Auto Loader ·
> Lakeflow Jobs · Databricks Asset Bundles · pytest · GitHub Actions · Power BI

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A[Capteur Douala<br/>CSV/minute]:::src
        B[OpenAQ<br/>AWS Open Data S3<br/>csv.gz/station/jour]:::src
        C[Open-Meteo ERA5<br/>JSON horaire]:::src
    end
    subgraph Landing["Volume UC : aq_bronze.landing"]
        L[(fichiers bruts)]
    end
    subgraph Bronze["🥉 aq_bronze"]
        B1[douala_raw]
        B2[openaq_raw]
        B3[weather_raw]
    end
    subgraph Silver["🥈 aq_silver"]
        S1[douala_measurements]
        S2[openaq_measurements]
        S3[weather_hourly]
        S4[stations]
        S5[measurements<br/>vue unifiée]
        Q[(quarantaine)]
    end
    subgraph Gold["🥇 aq_gold : schéma en étoile"]
        G1[fact_hourly]
        G2[fact_daily<br/>OMS + AQI]
        G3[city_monthly]
        G4[douala_pollution_episodes]
        G5[douala_indoor_outdoor]
        G6[anomalies_hourly · sensor_gaps]
        D[dim_station · dim_date<br/>dim_parameter · dim_setting]
    end
    OPS[(aq_ops.dq_results)]
    PBI[Power BI Desktop]:::out

    A --> L
    B -- "HTTPS anonyme<br/>sync incrémentale" --> L
    C --> L
    L -- "batch" --> B1
    L -- "Auto Loader" --> B2 & B3
    B1 --> S1
    B2 --> S2
    B3 --> S3
    S1 & S2 --> S5
    S1 & S2 -.-> Q
    S5 --> G1 --> G2 --> G3
    S5 --> G4 & G5 & G6
    S4 --> D
    S3 --> G2
    Gold --> OPS
    Gold -- "connecteur Databricks<br/>ou export CSV" --> PBI

    classDef src fill:#e3f2fd,stroke:#1565c0
    classDef out fill:#fff3e0,stroke:#ef6c00
```

**Orchestration** : un job Lakeflow (déclaré en code dans `databricks.yml`) enchaîne
`bronze → silver → gold → quality → export_powerbi`. Si un contrôle qualité bloquant échoue,
le job s'arrête avant l'export et le tableau de bord ne reçoit pas de données fausses.

---

## Ce que fait chaque couche

### 🥉 Bronze : brut et traçable
- Toutes les colonnes restent des **chaînes**, sans aucune règle métier. Silver peut donc être rejoué à tout moment.
- Chaque ligne porte son **lignage** : `_source_file`, `_file_modified_at`, `_ingested_at`, `_source_system`.
- **Auto Loader** (`cloudFiles`, `availableNow`) pour OpenAQ et la météo : seuls les nouveaux fichiers sont
  lus et l'état est gardé dans un checkpoint (exactly-once). Le capteur de Douala (quelques Mo, en-têtes qui varient
  d'un export à l'autre) est rechargé en batch. **La technique suit la volumétrie.**

### 🥈 Silver : nettoyé, typé, conforme
Le nettoyage du notebook de recherche est porté en PySpark, en version **générique** :

| Notebook pandas (avant) | Pipeline Spark (après) |
|---|---|
| `str.replace('2025-', '2026-')` | **Correction d'horloge** : l'année est recalée sur la date du nom de fichier et la ligne est marquée `ts_corrected` |
| Renommage manuel des colonnes | **Dictionnaire d'alias** : exports bruts et ancien format nettoyé sont fusionnés (`unionByName`) |
| `assign_location_24/25/26()` codées en dur | **Planning versionné** `conf/douala_location_schedule.csv` + jointure par intervalle (broadcast) |
| Périodes « Inconnu » supprimées | Gardées avec `setting = 'transition'` et exclues en Gold (rien n'est perdu) |
| — | Bornes physiques, **quarantaine** des lignes illisibles, **dédoublonnage**, fuseau `Africa/Douala` vers UTC |

Pour OpenAQ :
- horodatages ISO-8601 avec décalage convertis en UTC, en gardant l'heure locale ;
- **conversion d'unités** ppm/ppb vers µg/m³ (V<sub>m</sub> = 24,45 L/mol) ;
- valeurs sentinelles `-999` marquées ;
- fichiers republiés dédoublonnés ;
- écriture **idempotente par `MERGE`** : rejouer le pipeline ne crée aucun doublon (vérifié par test).

### 🥇 Gold : prêt pour la décision
- `fact_hourly` : moyenne, min, max et **taux de complétude** par heure. Une heure est valide si au moins 75 % des mesures attendues sont présentes.
- `fact_daily` : moyenne journalière, **dépassement du seuil OMS 2021** (PM2.5 : 15 µg/m³/24 h) et **AQI US EPA (barème 2024)**.
  Le verdict OMS n'est rendu que pour les **journées valides** (≥ 18 h) : on n'affirme pas un dépassement sur une demi-journée.
- `city_monthly` : comparaison et **classement des villes africaines** (moyenne, P95, % de jours au-dessus du seuil OMS).
- `douala_pollution_episodes` : **sessionisation** des pics à la minute. Une minute est en pic si elle dépasse 3 × la médiane glissante de l'heure précédente ; les minutes en pic proches sont regroupées en épisodes.
- `douala_indoor_outdoor` : **ratio Intérieur/Extérieur** (repris du notebook, recalculé à la minute).
- `anomalies_hourly` : **score z** par rapport aux 7 jours précédents (fenêtre temporelle glissante).
- `sensor_gaps` : **trous de mesure** du capteur (fiabilité).
- Dimensions `dim_station`, `dim_date` (libellés FR, saisons du Cameroun), `dim_parameter` (seuils OMS) et `dim_setting`.

### ✅ Qualité des données
Un mini-framework d'« expectations » (`src/aq_lakehouse/quality.py`), sans dépendance, réalise ces contrôles :
non-vide, nulls, unicité des clés, bornes physiques, intégrité référentielle fait→dimension,
cohérence min ≤ moyenne ≤ max, part de lignes signalées, fraîcheur des données. Les résultats sont **historisés** dans
`aq_ops.dq_results` et affichés dans Power BI. La sévérité `error` bloque le job ; `warn` ne fait que signaler.

---

## Résultats sur les données de Douala (extraits réels)

Ces résultats ont été obtenus en local sur le jeu d'exemple : 4 732 relevés bruts, soit 23 212 mesures après passage au format long.

| Constat | Valeur |
|---|---|
| Épisode le plus intense | **1er mai 2026, 10:01 → 10:30** : PM2.5 jusqu'à **402,8 µg/m³** (AQI 500), soit **22 ×** le niveau de base de l'heure précédente |
| Ratio Intérieur/Extérieur PM2.5, 25 avril | **3,35** : l'air intérieur était 3 fois plus chargé que l'air extérieur (sources domestiques) |
| Ratio I/E PM2.5, 26 avril (alternance 2 h / 2 h) | **1,02** : équilibré |
| Seule journée complète (27 avril, intérieur) | PM2.5 moyen **16,2 µg/m³**, au-dessus du seuil OMS 24 h (15 µg/m³) |
| Épisodes de pollution détectés | **7** : 5 à l'intérieur, 1 à l'extérieur, 1 non renseigné (1er mai) |
| Trous de mesure détectés | **6**, dont la coupure du 1er mai **07:47 → 08:22** (35 min) |

> 🔁 Après l'ingestion complète d'OpenAQ, complétez ce tableau avec le classement des villes
> (`07_analyses`) et le volume traité (notebook `02_bronze` : nombre de fichiers et de lignes).

---

## Arborescence

```
├── conf/                         # référentiels versionnés (aucune règle métier codée en dur)
│   ├── douala_location_schedule.csv   # planning intérieur/extérieur du capteur
│   ├── stations_personal.csv          # métadonnées du capteur personnel
│   ├── openaq_countries.csv           # pays africains étudiés
│   └── openaq_locations.csv           # stations OpenAQ (généré par `discover`)
├── data/sample/                  # échantillons réels : Douala + 3 fichiers OpenAQ (tests)
├── data/sample_outputs/          # exports Gold de démo pour démarrer Power BI tout de suite
├── notebooks/                    # notebooks Databricks (format source .py)
│   ├── _common.py  00_setup.py  01_ingest_sources.py  02_bronze.py
│   └── 03_silver.py  04_gold.py  05_quality_checks.py  06_export_powerbi.py  07_analyses.py
├── src/aq_lakehouse/             # TOUTE la logique (importée par les notebooks, testée en CI)
│   ├── bronze.py  silver_douala.py  silver_openaq.py  silver_common.py  gold.py
│   ├── quality.py  io.py  pipeline.py  config.py  spark_local.py
│   └── ingestion/  openaq_archive.py  openaq_locations.py  open_meteo.py
├── scripts/
│   ├── ingest_sources.py         # CLI : discover | openaq | weather
│   └── run_local_pipeline.py     # pipeline complet en local (Spark + Delta)
├── tests/                        # 39 tests pytest (unitaires + bout en bout)
├── docs/                         # guides Databricks, Power BI, entretien
├── databricks.yml                # Asset Bundle : job planifié en code
└── .github/workflows/ci.yml      # lint + tests + pipeline complet à chaque push
```

**Choix d'architecture** : les notebooks restent minces. Ils appellent `src/aq_lakehouse`, qui est
**testé en CI** sur un Spark local avec Delta. Le code qui tourne dans le cloud est donc celui qui est testé.

---

## Démarrage

| Étape | Où | Guide |
|---|---|---|
| 1. Créer un compte Databricks Free Edition (gratuit, sans carte bancaire) | navigateur | [docs/GUIDE_DATABRICKS.md](docs/GUIDE_DATABRICKS.md) |
| 2. Importer ce dépôt comme dossier Git et lancer `00_setup` | Databricks | idem |
| 3. Récupérer la liste des stations africaines et télécharger OpenAQ et la météo | PC (ou Databricks) | idem, étapes 4-5 |
| 4. Lancer le job `aq-lakehouse-pipeline` | Databricks | idem, étape 6 |
| 5. Construire le tableau de bord | Power BI Desktop | [docs/GUIDE_POWERBI.md](docs/GUIDE_POWERBI.md) |

Tests en local (Linux, macOS ou WSL, Java 17+) :
```bash
pip install -r requirements-dev.txt
pytest -q                                   # 39 tests
python scripts/run_local_pipeline.py --clean  # pipeline complet → .local_lakehouse/exports/*.csv
```

---

## Limites connues et pistes (V2)
- **Capteur low-cost non calibré** : les PM d'un capteur optique surestiment par forte humidité (> 70 % HR à Douala).
  Une V2 pourrait appliquer une correction d'humidité (type EPA) en comparant avec une station de référence proche.
- **Databricks Free Edition** : l'accès Internet sortant est limité. L'ingestion peut donc tourner sur le PC (même code),
  puis les fichiers sont déposés dans le volume. Le reste du pipeline tourne entièrement dans le cloud.
- Pistes : Lakeflow Declarative Pipelines (expectations natives), modèle de prévision PM2.5 (MLflow),
  alertes quand l'AQI dépasse 150, Power BI Service avec actualisation planifiée.

---

## Pour le CV

> **Lakehouse qualité de l'air — Douala & Afrique** (Databricks, PySpark, Delta Lake, Power BI)
> - Conçu un **lakehouse en architecture médaillon** (Bronze/Silver/Gold) sur Databricks (Unity Catalog, serverless), qui intègre un capteur IoT personnel et l'archive **OpenAQ (AWS Open Data)** de 10 pays africains, ainsi que la météo ERA5.
> - Industrialisé une analyse de recherche pandas en **pipeline PySpark idempotent** : ingestion incrémentale **Auto Loader**, `MERGE` Delta, correction d'horloge, conversions d'unités, quarantaine, dédoublonnage.
> - Mis en place **22 contrôles qualité** historisés et bloquants, **39 tests pytest** et une **CI GitHub Actions**. Le job est déployé en code (**Databricks Asset Bundles**).
> - Construit un **modèle en étoile** et un tableau de bord **Power BI** : conformité aux seuils **OMS 2021**, AQI US EPA, classement des villes, détection d'**épisodes de pollution** par sessionisation et de **ratios intérieur/extérieur**.

Questions probables en entretien et réponses : [docs/ENTRETIEN.md](docs/ENTRETIEN.md).

---

*Données : OpenAQ (licences par fournisseur, voir openaq.org) · Open-Meteo / ERA5 (CC BY 4.0) · capteur personnel de l'auteur.*
