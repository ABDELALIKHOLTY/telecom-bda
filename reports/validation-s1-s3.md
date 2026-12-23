# Bilan avant le Sprint 4 · 23 décembre 2026

**Décision proposée** — commencer les quatre tableaux de bord Superset. La recette fonctionnelle du périmètre testé est positive. La conformité intégrale au CDC reste ouverte.

Les essais portent sur le commit `4c33721`. Chaque sprint utilise ses propres données de test. Il s’agit de contrôles intégrés par sprint. Le suivi d’un même événement depuis le producteur jusqu’aux tableaux de bord reste à effectuer au Sprint 4.

## Mesures du jour

| Contrôle | Résultat observé | Lecture |
| --- | --- | --- |
| Tests Python | 96 réussis, 89 % de lignes couvertes sur 18 modules, minimum 73,81 % | Tous les modules mesurés dépassent 70 %. Les scripts auxiliaires ne sont pas tous inclus. |
| S1 · Infrastructure | Hive 3.1.3 et JDBC, YARN, deux répliques HDFS lues, trois topics Kafka à trois partitions et trois répliques synchronisées, minimum ISR de deux | Contrôles réussis sans interrompre les services |
| S1 · Débit | 51 000 CDR en 300,001 s, 10 200 pour chaque minute et 42 847 messages de facturation | Seuil de 10 000 CDR/min atteint |
| S1 · Intégrité | 50 455 valides et 545 rejetés, 51 000 lignes rapprochées sur neuf champs entre Kafka et Parquet, multiplicités et partitions vérifiées | Aucun écart de rapprochement |
| S2 · Batch | 1 000 000 de CDR valides, aucun rejet, trois DAGs et 12 tâches réussies | 252,032 s sur 300 s, marge de 47,968 s |
| S2 · Relecture Hive | 1 000 000 en brut et dans chacun des deux agrégats, zéro anomalie de KPI ou de cellule sur les contrôles exécutés, cinq semaines de Top 100 et 5 174 scores valides | Volumes attendus retrouvés |
| S3 · Alertes | Quatre types détectés à chaud. Maxima de 4,305 s, 3,106 s et 1,509 s sur trois lots de 648 CDR, puis 0,928 s sur la seconde partie du scénario fractionné | Sous 5 s après préchauffage, marge minimale de 0,695 s |
| S3 · Reprise | Aucune alerte prématurée sur la première partie, compteur de 510 puis 511 après reprise et ajout d’un appel | État restauré. Traitement interne de reprise de 6,816 s |

La mesure S2 va de la première commande de tâche à la fin du dernier DAG, en tenant compte de leur chevauchement. Le chronométrage des trois commandes Airflow avec leur démarrage atteint 266,967 s, soit 33,033 s de marge. La génération préalable dans Kafka et la relecture indépendante des résultats sont hors chronométrage. Le producteur S1 tournait simultanément pendant une partie de la mesure.

## Prédictions rejouées sans réentraînement

| Population et modèle | Test | Accuracy | Précision des départs | Rappel | AUC |
| --- | ---: | ---: | ---: | ---: | ---: |
| IBM · Random Forest Spark | 1 329 | 78,71 % | 54,88 % | 77,13 % | 0,8545 |
| UCI · Random Forest Spark | 622 | 96,14 % | 82,42 % | 90,36 % | 0,9856 |
| UCI · ExtraTrees | 622 | 96,14 % | 84,71 % | 86,75 % | 0,9872 |

Le [notebook](../notebooks/churn_prediction_mllib.ipynb) a rechargé les modèles locaux et vérifié les trois matrices. IBM dépasse l’AUC de 0,80 demandée au §7.2. Pour la classe résiliation, sa précision manque la cible de 75 % du §4.5. Les deux modèles UCI dépassent les trois seuils sur une autre population. Le DAG utilisait v1 au moment de cette campagne. Voir la [configuration S3 actualisée](sprint3-validation.md). Identifier la version des scores avant de les afficher dans Superset.

## Écarts et limites à suivre

- Le poste disposait de 16,18 Go libres pour 50 demandés. Python 3.13.5 sur le poste, Python 3.7.7 dans les deux conteneurs Spark pour une cible de 3.9 ou plus. Prévoir une migration compatible avec la version PySpark.
- Disponibilité observée de 99,66 % sur 595 sondes avec cinq interruptions de collecte de plus de 90 s. La disponibilité sur toute la durée du projet reste à établir.
- Les fenêtres actuelles sont fixes. Le CDC mentionne des fenêtres glissantes. Le premier traitement interne à froid a pris 9,493 s. Le chronomètre du préchauffage côté consommateur démarre après ce traitement et ne mesure donc pas la latence à froid de bout en bout. La charge continue reste à tester.
- Aucun arrêt volontaire de DataNode ou de broker sur le cluster partagé pendant cette campagne. Les tests de panne précédents restent documentés dans le [bilan S1](sprint1-validation.md).
- Dépôt maintenu public selon la décision du porteur du projet. L’accès de l’encadrant et la validation L1 restent à confirmer.

## Preuves locales

- S1 · `logs/sprint1/validation-s4.log`, `logs/sprint1/s1-20261223105640-*.log` et `logs/sprint1/cdc-s4.log`.
- S2 · `logs/sprint2/validation-s4.log`, audit `s2_69d5be04af1c`.
- S3 · `logs/sprint3/stream-s4.log`, `logs/sprint3/restart-s4.log` et `logs/sprint3/ml-s4.log`, audit `s3audit6ba1846743`.
- Tests · `logs/sprint3/tests-s4.log`, `reports/coverage-s1-s3.json`. Flake8 réussi sur les producteurs, jobs Spark, DAGs, tests et scripts de rejeu ML.
