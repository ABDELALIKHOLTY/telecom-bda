# Sprint 3 — Streaming et prédiction des résiliations

[Chapitre Word sur la prédiction](../docs/Rapport_S3.docx) · [Diaporama commenté](../docs/Soutenance_S3.pptx) · [Guide oral et questions du jury](../docs/Guide_Soutenance_S3.md)

## Modèle retenu pour Airflow · 23 décembre 2026

Le [DAG hebdomadaire](../airflow/dags/dag_weekly_client_ml.py) exécute maintenant la **Random Forest Spark MLlib Iranian Churn** `uci_iran_rf_s3_v1` (120 arbres, profondeur maximale 12). IBM Telco reste la référence du CDC.

### Pourquoi changer de données ?

Sur les 7 043 clients IBM, aucune des 11 configurations évaluées en validation croisée n’a atteint simultanément 75 % de précision et 70 % de rappel. Sur le test, la forêt IBM au seuil de 0,31 atteint 54,88 % de précision, 77,13 % de rappel et une AUC de 0,8545. Les informations contractuelles et tarifaires ne décrivent ni la fréquence des appels ni les réclamations.

Nous avons donc étudié [Iranian Churn](uci-validation.md). Les usages des neuf premiers mois permettent de prédire le départ au douzième mois. Les populations diffèrent, sans identifiant commun. Cet essai ne démontre pas que les mêmes gains seraient obtenus chez IBM.

| Modèle sur les 622 cas UCI réservés | Précision | Rappel | AUC | Départs détectés sur 83 | Fausses alertes |
|---|---:|---:|---:|---:|---:|
| Random Forest MLlib | 82,42 % | 90,36 % | 0,9856 | 75 | 16 |
| ExtraTrees | 84,71 % | 86,75 % | 0,9872 | 72 | 13 |

Nous retenons MLlib pour son intégration Spark et son rappel. Sur ce lot, trois départs supplémentaires sont détectés au prix de trois fausses alertes supplémentaires. Cette comparaison après évaluation justifie le choix opérationnel. Une nouvelle période indépendante reste nécessaire pour confirmer les performances.

### Recette Airflow et Hive du 23 décembre

Les tâches `run_job_churn_scoring` et `verify_weekly_hive_tables` ont réussi séparément avec `airflow tasks test` pour le 21 décembre. Journaux locaux dans `logs/sprint3/airflow-iran.log` et `logs/sprint3/verify-iran.log`. La suite automatisée compte 104 tests réussis et 88 % de couverture globale, dont 84 % sur le [job UCI](../spark-jobs/batch/job_uci_scoring.py).

Après apprentissage sur 2 528 lignes, le job reçoit uniquement les dix variables et un identifiant technique par ligne. La comparaison des sorties Hive aux étiquettes conservées à part donne 598 bonnes décisions sur 622 (96,14 %), avec un F1 de 86,21 %.

| Réalité | Prédit 0 | Prédit 1 |
|---|---:|---:|
| Reste | 523 | 16 |
| Résilie | 8 | 75 |

Pour la démonstration, exécuter dans Hive ou Superset la requête suivante.

```sql
SELECT model_version, risk_segment, predicted_churn, COUNT(*) AS clients
FROM telecom_bda.uci_churn_predictions
GROUP BY model_version, risk_segment, predicted_churn;
```

Résultat attendu pour le seuil strict de 0,45 et la priorité haute à partir de 0,70.

| Segment | Prédiction | Clients |
|---|---:|---:|
| LOW | 0 | 531 |
| MEDIUM | 1 | 30 |
| HIGH | 1 | 61 |

### Reproduire sur un nouveau cluster

Créer les tables avec [le script Hive](../sql/hive/01_create_database_tables.sql). Installer les dépendances de `requirements-uci.txt` avec `python -m pip install -r requirements-uci.txt`. Le dépôt inclut la forêt entraînée `models/uci_iran_rf_spark.zip`. Lancer `python scripts/deploy_uci_airflow.py --check-only` depuis la racine. Cette commande télécharge [Iranian Churn](https://doi.org/10.24432/C5JW3Z) si le CSV local manque, reconstitue le lot sans réentraînement et vérifie les empreintes du modèle, du CSV et des 622 entrées. Hors ligne, placer le fichier original Customer Churn.csv dans `data/uci/uci563.csv` sans le modifier. Avec Docker et HDFS démarrés, lancer une seule fois `python scripts/deploy_uci_airflow.py`. Le modèle va dans `/data/models/uci_iran_rf_s3_v1` et le lot dans `/data/ml/uci_iran_holdout_v1.csv`. Les résultats Parquet vont dans `/data/processed/cdr_aggregated/uci_churn_predictions`. La table IBM `churn_predictions` reste séparée.

**Limite de la démonstration.** Chaque semaine, Airflow recalcule les mêmes 622 cas historiques. Pour passer à de nouveaux abonnés, fournir les dix variables sur une période comparable, remplacer les identifiants techniques et adapter les contrôles de taille du lot dans Spark et Airflow.

### Autres contrôles du sprint

- [Streaming v3](streaming-v3.md) · essai complémentaire `s3auditd56301aeed` sur quatre types d’alerte. Maxima à chaud de 4,188 s, 2,434 s, 2,537 s et 2,158 s. Démarrage complet en 31,811 s. Reprise à 511 après ajout d’un appel, avec 7,950 s de traitement interne. Journaux locaux `logs/sprint3/recette-l5.log` et `logs/sprint3/recette-reprise.log`.
- Le notebook, les rapports PDF et les modèles locaux restent nécessaires à la remise. La charge continue et le tableau de bord restent à vérifier.

---

**Bilan du 22 décembre 2026** · Branche locale `feature/sprint3-validation`, issue de `develop` au commit `0e3802b`. Le flux détecte les quatre anomalies à chaud et conserve son état après redémarrage. Le modèle dépasse les seuils pondérés. La précision sur les résiliations et la latence à froid restent à améliorer.

## L5 · Détection réseau

**Mise à jour du 23 décembre** · Voir la [version v3 et les mesures après migration](streaming-v3.md). La description qui suit documente la v2 historique.

```mermaid
flowchart LR
    C[Kafka cdr-events] --> P[Décodage et horodatage]
    P --> S[État Spark par fenêtre et clé]
    S --> K[Kafka network-alerts]
    S --> H[Parquet par micro-lot]
    S --> D[Checkpoint HDFS v2]
```

La requête Spark conserve dans une fenêtre horaire les sous-groupes d’une minute et de cinq minutes. Les fenêtres sont fixes. Le filigrane de 10 secondes permet d’expirer l’état horaire. Le mode update émet les résultats modifiés sans attendre la clôture. La publication Kafka repose sur une clé stable par type, zone, cellule, période et, pour les durées anormales, appel. Elle peut réémettre une mise à jour. Les consommateurs doivent traiter les doublons par clé. Les données Parquet sont remplacées par numéro de lot en cas de rejeu. Conserver le checkpoint v2 avec ses sorties.

| Contrôle | Résultat |
|---|---|
| Surcharge au-delà de 500 par minute | 300 puis 210 appels, alerte à 510 |
| Plus de 15 % d’échecs sur cinq minutes | 8 sur 20, soit 40 % |
| Plus de 1 048 576 Mo sur une heure | 1 092 500 Mo en deux lots |
| Durée excessive | 3 appels de 12 500 s signalés par scénario |
| Reprise après arrêt | 510 puis un appel, compteur restauré à 511 |

Le minimum de 10 appels, la conversion binaire du téraoctet et le seuil de durée de 10 800 s sont des choix de configuration. Le CDC BF4 précise la sortie network-alerts. Le §4.4 évoque aussi sa consommation, réalisée ici par le vérificateur Kafka. L’affichage BI reste à intégrer au Sprint 4.

**Mesure** · Après un lot de préchauffage, délai entre le début d’envoi du lot et la dernière des six alertes Kafka sur trois essais de 648 CDR, puis la dernière des trois alertes du scénario fractionné. Les maxima sont 4,116 s, 2,680 s, 2,047 s et 2,111 s. Marge minimale de 0,884 s. Le temps interne du premier traitement incluant HDFS atteint 10,972 s. Ces essais espacés ne garantissent ni le seuil à froid ni la tenue d’une charge continue. Le champ processing_latency_ms exclut les écritures et ne mesure pas ce délai réseau.

## L6 · Modèle MLlib

Le [rapport PDF](../docs/L6_Sprint3.pdf), le [notebook exécuté](../notebooks/churn_prediction_mllib.ipynb) et le [rapport MLlib](s3-metrics.json) présentent les résultats. Le pipeline ajuste séparément chaque pli et compare cinq configurations sur les mêmes observations. Les probabilités hors pli déterminent les seuils. Le test historique a été utilisé dans une version antérieure et ne constitue pas un nouvel échantillon indépendant.

| Indicateur | Ancien seuil | Nouveau seuil |
|---|---:|---:|
| AUC-ROC de test | 0,8545 | 0,8545 |
| Précision pondérée | 79,95 % | 82,36 % |
| Rappel pondéré | 81,19 % | 78,71 % |
| Précision des résiliations | 66,53 % | 54,88 % |
| Rappel des résiliations | 47,87 % | 77,13 % |
| Départs détectés sur 328 | 157 | 253 |
| Faux positifs | 79 | 208 |

Le seuil de 0,31 favorise le rappel. Un conseiller doit vérifier les cas avant d’engager des dépenses. Pour améliorer la précision, il faudrait des données réelles reliées aux abonnements, notamment appels mensuels, DATA et réclamations. Les identifiants du jeu Telco ne permettent pas de les joindre honnêtement aux CDR synthétiques.

Le [comparateur CatBoost](s3-catboost.json) atteint une AUC moyenne de 0,8452 sur les mêmes cinq plis, contre 0,8399 pour Random Forest. Son F1 churn de 0,6330 reste sous celui de la forêt (0,6349). Il ne remplace pas MLlib. Les écarts sont faibles. Aucun de ces résultats ne justifie de déclarer les deux seuils de classe positive simultanément atteints.

## Reproduction

Depuis la racine de cette branche, avec Kafka et les services Docker S2 actifs, utiliser PowerShell. Les scripts créent des topics isolés et des fichiers HDFS sous /tmp. Le contrôle de reprise est à exécuter une fois après le premier test.

```powershell
python -m pytest tests -q --cov=producers --cov=airflow/dags --cov=spark-jobs/batch --cov=spark-jobs/ml --cov=spark-jobs/streaming --cov-report=term-missing
python scripts/audit_sprint3.py
python scripts/check_s3_restart.py ID_AFFICHE_PAR_AUDIT
```

L’entraînement requiert le CSV dans /data/ml/churn_dataset. Le nom de sortie doit être neuf. Aucun modèle existant n’est écrasé.

```powershell
$id = [guid]::NewGuid().ToString('N')
$dir = "/tmp/s3-$id"
$model = "hdfs://namenode:9000/data/models/churn_model_$id"
docker exec spark-master mkdir -p "$dir/ml" "$dir/batch"
docker cp spark-jobs/ml/. "spark-master:$dir/ml"
docker cp spark-jobs/batch/batch_utils.py "spark-master:$dir/batch/"
docker cp spark-jobs/batch/job_churn_scoring.py "spark-master:$dir/batch/"
docker cp tests/integration/validate_churn_model_unseen.py "spark-master:$dir/check.py"
docker exec -e "S3_FOLD_EXPORT=$dir/folds.json" spark-master /spark/bin/spark-submit --master spark://spark-master:7077 --total-executor-cores 2 --executor-memory 1g "$dir/ml/train_churn_model.py" --model-path $model --report-path "$dir/metrics.json"
docker cp "spark-master:$dir/metrics.json" "reports/metrics-$id.json"
docker cp "spark-master:$dir/folds.json" "reports/folds-$id.json"
docker exec -e "CHURN_MODEL_PATH=$model" -e "SPARK_JOBS_DIR=$dir" spark-master /spark/bin/spark-submit --master 'local[2]' "$dir/check.py"
docker exec -e "CHURN_MODEL_PATH=$model" spark-master /spark/bin/spark-submit --master 'local[2]' "$dir/batch/job_churn_scoring.py" --no-hive --output-path "hdfs://namenode:9000$dir/scores"
```

Pour la comparaison facultative, installer CatBoost 1.2.10, pandas et scikit-learn puis exécuter `python scripts/compare_catboost.py CHEMIN_CSV CHEMIN_FOLDS_JSON`. Les identifiants de plis restent locaux. Le [notebook](../notebooks/churn_prediction_mllib.ipynb) lit les rapports versionnés et accepte `TELCO_CSV` pour le CSV IBM.

### Rejouer les prédictions dans le notebook

Utiliser le noyau Jupyter du projet avec Matplotlib et les dépendances de `requirements-uci.txt`. Le mode `REJOUER = False` permet de lire les rapports sans Docker. Pour le mode complet, démarrer le service `spark-master` et exécuter toutes les cellules. Le calcul utilise Spark en mode local dans ce conteneur et ne modifie aucun modèle HDFS.

| Fichier local sous `models/` | Population et moteur | Règle pour prédire 1 |
| --- | --- | --- |
| `ibm_telco_rf_spark.zip` | IBM Telco · Random Forest MLlib | score > 0,31 |
| `uci_iran_rf_spark.zip` | UCI Iranian Churn · Random Forest MLlib | score > 0,45 |
| `uci_iran_extra_trees_sklearn.joblib` | UCI Iranian Churn · ExtraTrees scikit-learn | score ≥ 0,47 |

Conserver les archives Spark avec leur dossier racine contenant `metadata/` et `stages/`. Les noms de fichiers locaux sont indépendants des chemins HDFS. Seul un fichier Joblib de confiance doit être chargé.

Pour IBM, utiliser l’export des plis correspondant exactement à la forêt sauvegardée. La copie locale de référence est `data/ibm/train_folds.json`. Pour UCI, conserver `data/uci/uci-folds.csv` associé aux deux modèles. Ces fichiers et les modèles restent hors Git. Le notebook vérifie la séparation des partitions et recalcule les trois matrices de confusion. Les données de test ont déjà été évaluées au cours du projet.

**Preuves** · [Mesures et couverture](s3-benchmark.json). 80 tests réussis, 89 % sur 18 modules, 95 à 100 % sur les trois modules ML et streaming. Le modèle HDFS churn_model_s3_cv_2212 a passé les six profils de contrôle et produit 5 174 scores Parquet isolés. L’archive locale models/ibm_telco_rf_spark.zip reste hors Git. À cette date, le DAG utilisait encore v1. La configuration actuelle est décrite en début de rapport.

**Références** · [État et watermark Spark](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html), [choix du seuil en validation](https://scikit-learn.org/stable/modules/classification_threshold.html), [variables catégorielles CatBoost](https://catboost.ai/docs/en/features/categorical-features).

[Annexe de décision sur les seuils et les 11 configurations](s3-seuils.md)

[Extension UCI sur une autre population](uci-validation.md) · [Support L6](../docs/L6_UCI.pdf)
