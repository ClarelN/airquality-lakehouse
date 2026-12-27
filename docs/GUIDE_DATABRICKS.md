# Guide pas à pas : Databricks Free Edition (0 €)

Durée : environ 1 h 30, hors téléchargement d'OpenAQ. Il faut un PC Windows, un compte GitHub et une adresse e-mail.

> Free Edition : calcul **serverless uniquement**, un SQL Warehouse 2X-Small, 5 tâches de job en parallèle
> au maximum, quotas journaliers (si vous les dépassez, le calcul s'arrête jusqu'au lendemain sans perte de données) et accès
> Internet sortant restreint à quelques domaines. Usage non commercial.
> Source : [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).

---

## Étape 1 · Créer le compte (5 min)
1. Ouvrez la [page d'inscription Free Edition](https://login.databricks.com/?dbx_source=docs&intent=CE_SIGN_UP).
2. Inscrivez-vous avec Google, Microsoft ou votre e-mail. **Aucune carte bancaire n'est demandée.**
3. Databricks crée votre espace de travail. Notez son URL (`https://xxxx.cloud.databricks.com`).
4. *Optionnel* : liez votre profil LinkedIn dans les paramètres du compte. Cela relève certains quotas.

## Étape 2 · Publier le dépôt sur GitHub (10 min)
1. Créez un dépôt **public** `airquality-lakehouse` sur GitHub (vide, sans README).
2. Sur votre PC, dans le dossier du projet :
   ```powershell
   git init
   git add .
   git commit -m "Lakehouse qualité de l'air : bronze/silver/gold, tests, CI"
   git branch -M main
   git remote add origin https://github.com/<votre-compte>/airquality-lakehouse.git
   git push -u origin main
   ```
3. Dans l'onglet **Actions** de GitHub, la CI se lance : lint, 39 tests, pipeline complet. Le badge vert compte sur un CV.

## Étape 3 · Importer le dépôt dans Databricks (5 min)
1. Menu **Workspace** → votre dossier utilisateur → **Create → Git folder**.
2. URL du dépôt : `https://github.com/<votre-compte>/airquality-lakehouse.git`, fournisseur : GitHub → **Create Git folder**.
3. Ouvrez `notebooks/00_setup` et attachez-le au calcul **Serverless** (en haut à droite) → **Run all**.
   - Le notebook crée les schémas `aq_bronze`, `aq_silver`, `aq_gold`, `aq_ops` et les volumes `landing`, `checkpoints`, `exports`.
   - Il copie les données d'exemple (Douala + 3 fichiers OpenAQ) dans `landing`.
   - Si le catalogue ne s'appelle pas `workspace` (menu **Catalog**), changez le widget `catalog`.
4. Lancez `02_bronze`, `03_silver`, `04_gold` et `05_quality_checks` (Run all dans chacun).
   **Le pipeline tourne déjà de bout en bout dans le cloud sur vos données de Douala.**

## Étape 4 · Lister les stations africaines (PC, 10 min)
1. Créez une clé API gratuite OpenAQ : https://explore.openaq.org/register, puis copiez la clé (menu *Account*).
2. Sur le PC, dans PowerShell, à la racine du projet (Python 3.10+, aucune librairie à installer) :
   ```powershell
   $env:OPENAQ_API_KEY = "votre_cle"
   python scripts/ingest_sources.py discover --since 2024-01-01 --max-per-country 15
   ```
   Le script remplit `conf/openaq_locations.csv` : les stations des 10 pays de `conf/openaq_countries.csv`
   qui mesurent les PM2.5 depuis 2024, 15 au maximum par pays (les plus récemment actives).
3. Ouvrez le CSV pour vérifier les villes. Supprimez les lignes que vous ne voulez pas.
4. Faites un `git commit` du fichier, un `git push`, puis dans Databricks : Git folder → **Pull**.

## Étape 5 · Télécharger OpenAQ et la météo
**Option A : directement depuis Databricks.** Ouvrez `01_ingest_sources` et réglez `start`, `end` et
`max_stations` (commencez par `5` pour tester), puis lancez-le. Si vous obtenez une erreur réseau, Free Edition bloque ce domaine :
passez à l'option B.

**Option B : depuis le PC (fiable)**
```powershell
# 1. Estimer le volume sans rien télécharger
python scripts/ingest_sources.py openaq --start 2024-01-01 --end 2025-12-31 --dry-run
# 2. Télécharger (reprise automatique, les fichiers déjà présents sont ignorés)
python scripts/ingest_sources.py openaq  --start 2024-01-01 --end 2025-12-31
python scripts/ingest_sources.py weather --start 2024-01-01 --end 2025-12-31
```
Ensuite, envoyez les fichiers dans le volume avec la **Databricks CLI** :
```powershell
winget install Databricks.DatabricksCLI          # puis rouvrir PowerShell
databricks auth login --host https://xxxx.cloud.databricks.com
databricks fs cp -r landing/openaq  dbfs:/Volumes/workspace/aq_bronze/landing/openaq  --overwrite
databricks fs cp -r landing/weather dbfs:/Volumes/workspace/aq_bronze/landing/weather --overwrite
```
> Vos **CSV bruts** du capteur (les exports du 24 au 28 avril, celui du 1er mai, etc.) vont dans
> `dbfs:/Volumes/workspace/aq_bronze/landing/douala/`. Gardez la date dans le nom du fichier
> (`2026_04_24_...csv`), car la correction d'horloge s'en sert. Ajoutez les nouvelles périodes
> intérieur/extérieur dans `conf/douala_location_schedule.csv`.

Volume indicatif : environ 150 stations × 730 jours ≈ 100 000 petits fichiers `csv.gz`, soit plusieurs millions de lignes.
C'est le scénario classique du « problème des petits fichiers » que résout Auto Loader. Un bon point à raconter en entretien.

## Étape 6 · Créer le job planifié
**Option A : en code (Asset Bundle, recommandé pour le CV)**
```powershell
# dans databricks.yml, remplacez VOTRE-WORKSPACE par votre URL
databricks bundle validate
databricks bundle deploy
databricks bundle run aq_lakehouse_pipeline
```
**Option B : dans l'interface.** Menu **Jobs & Pipelines → Create → Job**. Ajoutez 5 tâches *Notebook*
(`02_bronze` → `03_silver` → `04_gold` → `05_quality_checks` → `06_export_powerbi`), chacune
dépendant de la précédente, toutes en **Serverless**, avec le paramètre de job `catalog = workspace`.

Après l'exécution, faites une capture d'écran du **graphe du job** (5 tâches vertes) pour le README.

## Étape 7 · Préparer Power BI
- **Connexion directe** (recommandée) : menu **SQL Warehouses** → votre warehouse → onglet
  **Connection details**, puis notez *Server hostname* et *HTTP path*. Créez ensuite un **jeton d'accès personnel** :
  avatar → **Settings → Developer → Access tokens → Generate new token** (durée 90 jours).
- **Sans connexion** : lancez `06_export_powerbi`, puis dans **Catalog → workspace → aq_gold → exports**,
  téléchargez les CSV.

Suite : [GUIDE_POWERBI.md](GUIDE_POWERBI.md).

---

## Dépannage
| Symptôme | Cause probable | Solution |
|---|---|---|
| `ModuleNotFoundError: aq_lakehouse` | notebook ouvert hors du dossier Git | ouvrez-le depuis le Git folder (le chemin `../src` est relatif) |
| `CREATE VOLUME` refusé | catalogue différent | réglez le widget `catalog` sur le nom affiché dans **Catalog** |
| Erreur réseau dans `01_ingest_sources` | domaine bloqué en Free Edition | étape 5, option B |
| Calcul arrêté pour la journée | quota journalier atteint | réduisez la période (`--start/--end`) ou attendez le lendemain |
| `DataQualityError` dans `05_quality_checks` | un contrôle bloquant a échoué | lisez le tableau affiché : il indique la table, la règle et le nombre de lignes concernées |
