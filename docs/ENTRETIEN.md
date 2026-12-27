# Préparer l'entretien : questions probables et éléments de réponse

Ce sont des pistes pour construire **vos** réponses, pas un texte à réciter. Un recruteur creuse toujours
le « pourquoi » derrière chaque choix.

---

### « Présentez votre projet en 1 minute. »
J'ai mesuré la qualité de l'air chez moi à Douala avec un capteur low-cost, d'abord analysé avec pandas.
Je l'ai industrialisé en lakehouse Databricks : architecture médaillon, ingestion incrémentale
de l'archive OpenAQ de 10 pays africains et de la météo, puis conformité OMS 2021, détection d'épisodes de pollution
et comparaison intérieur/extérieur. Le tout est testé (39 tests, CI GitHub) et restitué dans Power BI.
J'ai découvert par exemple que le 25 avril l'air intérieur était 3,4 fois plus chargé en PM2.5 que l'air extérieur.

### « Pourquoi Spark ? Vos données de capteur tiennent dans Excel. »
C'est vrai pour le capteur seul, et c'est pour cela que je recharge cette source en batch simple.
Spark se justifie pour OpenAQ : environ 100 000 petits fichiers compressés et plusieurs millions de lignes, avec des
fenêtres glissantes par station (anomalies, sessionisation) qui se distribuent naturellement.
Je choisis la technique selon la volumétrie, pas l'inverse.

### « Pourquoi l'architecture médaillon ? »
- **Bronze** garde le brut en chaînes avec le lignage. Si je corrige une règle, je rejoue Silver sans re-télécharger.
- **Silver** applique les règles techniques : types, unités, fuseaux, doublons, quarantaine.
- **Gold** applique les règles métier : seuils OMS, AQI, agrégats.
Chaque couche a un contrat clair et est testable séparément.

### « Comment garantissez-vous l'idempotence ? »
Auto Loader garde dans un checkpoint la liste des fichiers déjà traités (exactly-once). En Silver, j'écris
par `MERGE` sur une clé naturelle (`sensor_id`, `ts_utc`, `parameter`), donc rejouer ne crée pas de doublon.
Un test de bout en bout exécute le pipeline deux fois et vérifie l'unicité.

### « Comment gérez-vous la qualité des données ? »
22 contrôles déclaratifs : unicité, nulls, bornes physiques, intégrité référentielle, cohérence min ≤ moyenne ≤ max,
fraîcheur. Ils sont historisés dans `aq_ops.dq_results` et affichés dans Power BI. Les contrôles bloquants arrêtent
le job avant l'export, ce qui évite de publier un tableau de bord faux. Les lignes illisibles vont en **quarantaine**
au lieu d'être supprimées en silence.

### « Un problème concret rencontré ? »
- **Horloge du capteur** : après une coupure, il repartait en 2025. Au lieu d'un `replace('2025','2026')`
  codé en dur, j'utilise la date du nom de fichier comme référence, et la correction est tracée (`ts_corrected`).
- **Alternance intérieur/extérieur décalée de 42 min** : aucune heure pleine n'était « pure ». Le ratio I/E
  est donc calculé à la minute et non à l'heure. Je l'ai vérifié par un test de non-régression contre le notebook d'origine.
- **Convention OpenAQ** : l'horodatage marque la *fin* de l'heure. Sans correction, la première heure du jour
  aurait été comptée la veille.
- **Free Edition** : l'Internet sortant est restreint. J'ai écrit l'ingestion en Python standard pour qu'elle tourne
  indifféremment sur le PC ou dans Databricks.

### « Pourquoi ne pas dire qu'une journée dépasse l'OMS dès que la moyenne dépasse 15 ? »
Parce qu'une moyenne sur 3 h n'est pas une moyenne 24 h. Comme l'OMS et l'EPA, j'exige au moins 75 % de complétude
(au moins 18 h valides), sinon le verdict reste NULL. C'est plus prudent et c'est défendable.

### « Comment détectez-vous les épisodes de pollution ? »
On calcule une médiane glissante sur les 60 minutes précédentes. Une minute est « en pic » si sa valeur dépasse
max(3 × médiane, 35,5 µg/m³). Ensuite vient une **sessionisation** avec `lag` et une somme cumulative : un nouvel épisode
commence quand l'écart avec le pic précédent dépasse 3 min. Le 1er mai à 10 h, la méthode trouve 30 min à 402,8 µg/m³ au maximum.

### « Et si vous aviez plus de temps ? »
- Calibration humidité/référence du capteur low-cost.
- Lakeflow Declarative Pipelines (expectations natives).
- Prévision J+1 avec MLflow.
- Alertes AQI.
- Power BI Service avec actualisation planifiée.

### « Comment testez-vous du code Spark ? »
Toute la logique est dans un package Python (`src/aq_lakehouse`). Les notebooks ne font que l'appeler.
En CI, un Spark local avec Delta (mode ANSI et fuseau UTC, comme le serverless Databricks) exécute 39 tests :
des cas unitaires (conversion d'unités, barème AQI, correction d'horloge) et un test de bout en bout sur de vraies données.
