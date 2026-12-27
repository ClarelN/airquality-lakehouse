# Guide Power BI : tableau de bord « Observatoire de la qualité de l'air »

Outil : **Power BI Desktop** (gratuit, Windows, Microsoft Store). Durée : 3 à 4 h.

---

## 1. Charger les données

### Option A : connecteur Databricks (recommandée, c'est elle qu'on montre en entretien)
1. **Accueil → Obtenir les données → Plus… →** cherchez **Databricks** → *Se connecter*.
2. *Server Hostname* et *HTTP Path* : ceux du SQL Warehouse (guide Databricks, étape 7).
3. Mode : **Import**. Avec un warehouse 2X-Small et des quotas journaliers, DirectQuery
   enverrait une requête à chaque clic.
4. Authentification : **Personal Access Token** → collez le jeton.
5. Navigateur : `workspace` → `aq_gold`. Cochez toutes les tables, puis `aq_ops.dq_results`.

### Option B : fichiers CSV exportés
**Obtenir les données → Dossier** → choisissez le dossier des CSV téléchargés → *Combiner* n'est pas
nécessaire : chargez chaque fichier comme une table.
Dans Power Query, vérifiez les types : `date_local` en *Date*, `hour_local` et `start_local` en *Date/Heure*,
les colonnes `is_*` et `exceeds_*` en *Vrai/Faux*.

---

## 2. Modèle (schéma en étoile)

Onglet **Modèle**. Créez ces relations (1 → plusieurs, filtrage simple) :

| De (1) | Vers (*) |
|---|---|
| `dim_station[station_key]` | `fact_daily`, `fact_hourly`, `anomalies_hourly`, `douala_pollution_episodes`, `douala_indoor_outdoor`, `sensor_gaps` |
| `dim_date[date]` | `fact_daily[date_local]`, `fact_hourly[date_local]`, `douala_pollution_episodes[date_local]`, `douala_indoor_outdoor[date_local]`, `anomalies_hourly[date_local]` |
| `dim_parameter[parameter]` | `fact_daily`, `fact_hourly`, `douala_indoor_outdoor`, `anomalies_hourly` |
| `dim_setting[setting]` | `fact_daily`, `fact_hourly` |
| `fact_weather_daily[city_date_key]` | `fact_daily[city_date_key]` |

- Marquez `dim_date` comme **table de dates** (clic droit → *Marquer comme table de dates* → colonne `date`).
- Triez `dim_date[month_name_fr]` par `month` et `day_name_fr` par `day_of_week` (*Trier par colonne*).
- `city_monthly` et `dq_results` restent des tables autonomes, avec leurs propres segments.
- Masquez les colonnes techniques (clés, `city_date_key`) dans la vue rapport.

---

## 3. Mesures DAX

Créez une table vide `_Mesures` (*Entrer des données* → une colonne → OK) pour les ranger.

```DAX
PM25 moyen =
CALCULATE ( AVERAGE ( fact_daily[daily_mean] ),
            fact_daily[parameter] = "pm25", fact_daily[is_valid_day] = TRUE () )

PM10 moyen =
CALCULATE ( AVERAGE ( fact_daily[daily_mean] ),
            fact_daily[parameter] = "pm10", fact_daily[is_valid_day] = TRUE () )

Jours valides =
CALCULATE ( DISTINCTCOUNT ( fact_daily[date_local] ), fact_daily[is_valid_day] = TRUE () )

Jours au-dessus OMS =
CALCULATE ( DISTINCTCOUNT ( fact_daily[date_local] ), fact_daily[exceeds_who_24h] = TRUE () )

% jours au-dessus OMS = DIVIDE ( [Jours au-dessus OMS], [Jours valides] )

Multiple du seuil OMS annuel =      -- OMS 2021 : PM2.5 annuel = 5 µg/m³
DIVIDE ( [PM25 moyen], 5 )

AQI max = MAX ( fact_daily[aqi] )

Catégorie AQI max =
VAR a = [AQI max]
RETURN SWITCH ( TRUE (),
    ISBLANK ( a ), BLANK (),
    a <= 50,  "Bon",
    a <= 100, "Modéré",
    a <= 150, "Mauvais pour les personnes sensibles",
    a <= 200, "Mauvais",
    a <= 300, "Très mauvais",
    "Dangereux" )

Couleur AQI =                        -- pour la mise en forme conditionnelle (« Valeur du champ »)
VAR a = [AQI max]
RETURN SWITCH ( TRUE (),
    a <= 50,  "#00E400", a <= 100, "#FFFF00", a <= 150, "#FF7E00",
    a <= 200, "#FF0000", a <= 300, "#8F3F97", "#7E0023" )

PM2.5 horaire = CALCULATE ( AVERAGE ( fact_hourly[value_avg] ), fact_hourly[parameter] = "pm25" )

Complétude moyenne = AVERAGE ( fact_hourly[completeness] )

Nb épisodes = COUNTROWS ( douala_pollution_episodes )
Pic max épisode = MAX ( douala_pollution_episodes[peak_value] )
Durée moyenne épisode (min) = AVERAGE ( douala_pollution_episodes[duration_min] )

Ratio I/E PM2.5 =
CALCULATE ( AVERAGE ( douala_indoor_outdoor[ratio_ie] ), douala_indoor_outdoor[parameter] = "pm25" )

Rang ville (PM2.5) =
IF ( HASONEVALUE ( dim_station[city] ),
     RANKX ( ALLSELECTED ( dim_station[city] ), [PM25 moyen], , DESC, DENSE ) )

Dernier contrôle qualité = MAX ( dq_results[checked_at] )

Contrôles OK (dernier run) =
VAR lastTs  = MAX ( dq_results[checked_at] )
VAR lastRun = CALCULATE ( MAX ( dq_results[run_id] ), dq_results[checked_at] = lastTs )
RETURN DIVIDE (
    CALCULATE ( COUNTROWS ( dq_results ), dq_results[run_id] = lastRun, dq_results[passed] = TRUE () ),
    CALCULATE ( COUNTROWS ( dq_results ), dq_results[run_id] = lastRun ) )
```

---

## 4. Pages du rapport

Thème conseillé : fond clair, une couleur par emplacement (Intérieur `#1565C0`, Extérieur `#C62828`,
reprises de votre notebook) et les couleurs officielles de l'AQI pour tout ce qui touche à l'indice.

### Page 1 : Vue Afrique
| Visuel | Champs |
|---|---|
| 4 cartes KPI | `[PM25 moyen]`, `[% jours au-dessus OMS]`, `[Multiple du seuil OMS annuel]`, nb de stations (`DISTINCTCOUNT(dim_station[station_key])`) |
| **Carte** (Azure Maps ou Carte) | Latitude/Longitude de `dim_station`, taille = `[PM25 moyen]`, couleur = `[Couleur AQI]` |
| Barres horizontales « villes les plus exposées » | Axe `dim_station[city]`, valeur `[PM25 moyen]`, ligne constante à 15 (seuil OMS 24 h) |
| Courbe mensuelle | Axe `dim_date[year_month]`, valeur `[PM25 moyen]`, légende `dim_station[country_name]` |
| Segments | Pays, année, paramètre |

### Page 2 : Douala, mon capteur
| Visuel | Champs |
|---|---|
| Courbe minute/heure | Axe `fact_hourly[hour_local]`, valeur `[PM2.5 horaire]`, légende `dim_setting[setting_label_fr]` |
| Profil journalier | Axe `fact_hourly[hour_of_day]` (0-23), valeur `[PM2.5 horaire]`, légende emplacement |
| Histogramme groupé I/E | `douala_indoor_outdoor` : axe `date_local`, valeurs `mean_indoor`, `mean_outdoor` + carte `[Ratio I/E PM2.5]` |
| Tableau des épisodes | `start_local`, `duration_min`, `peak_value`, `baseline_before`, `peak_over_baseline`, `setting`, trié par pic |
| Carte « événement du 1er mai » | `[Pic max épisode]` avec un texte narratif (zone de texte) |

### Page 3 : Conformité OMS
| Visuel | Champs |
|---|---|
| **Matrice calendrier** | Lignes `dim_date[month_name_fr]`, colonnes `dim_date[day_of_week]`, valeurs `[PM25 moyen]`, mise en forme d'arrière-plan avec `[Couleur AQI]` |
| Histogramme empilé | Axe `dim_station[city]`, valeurs : jours au-dessus et en dessous du seuil OMS |
| Nuage de points météo | X `fact_weather_daily[precip_total_mm]`, Y `fact_daily[daily_mean]` (PM2.5) : effet de lessivage de la pluie |
| Comparaison saisons | `dim_date[season_cm]` × `[PM25 moyen]` (saison sèche vs saison des pluies) |

### Page 4 : Qualité des données (celle qui fait la différence en entretien)
| Visuel | Champs |
|---|---|
| Carte KPI | `[Contrôles OK (dernier run)]`, `[Dernier contrôle qualité]`, `[Complétude moyenne]` |
| Tableau | `dq_results` : `table_name`, `check_name`, `severity`, `passed`, `details` (filtre : dernier `run_id`) |
| Barres | `sensor_gaps` : `gap_start` × `gap_minutes` (les coupures du capteur) |
| Jauge | `[Complétude moyenne]`, cible 0,75 |

---

## 5. Finitions qui comptent pour un recruteur
- Une **info-bulle** sur chaque KPI qui explique la règle (« journée valide = au moins 18 h de mesures »).
- Une page d'accueil avec le schéma d'architecture du README et 3 phrases de contexte.
- Des **signets** « Douala » et « Afrique », plus des boutons de navigation.
- Exportez une **capture de chaque page** dans `docs/img/` et affichez-les dans le README.
- Si vous avez un compte Microsoft scolaire, publiez sur Power BI Service (*Publier*) et mettez le lien dans le README.
