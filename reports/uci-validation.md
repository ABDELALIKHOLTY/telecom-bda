# Extension L6 · Résiliation avec historique d’usage

[Support de soutenance](../docs/L6_UCI.pdf) · [Résultats locaux](uci-results.json) · [Spark MLlib](uci-spark.json) · [Étude par groupes de variables](uci-blocks.json)

## Ce que montre la comparaison

Le §5.1 recommande IBM Telco. Ce travail conserve cette référence et ajoute une étude sur une autre population. Les résultats UCI ne doivent pas être attribués à IBM. Les données de deux opérateurs sans identifiant commun ne sont pas fusionnées.

| Modèle UCI | Seuil | Précision churn | Rappel churn | AUC de test | Départs manqués | Fausses alertes |
|---|---:|---:|---:|---:|---:|---:|
| Spark MLlib Random Forest | 0,45 | 82,42 % | 90,36 % | 0,9856 | 8 | 16 |
| ExtraTrees | 0,47 | 84,71 % | 86,75 % | 0,9872 | 11 | 13 |

Les deux obtiennent 598 décisions correctes sur 622. Pour prioriser la détection, présenter Spark MLlib. Pour limiter le nombre de contacts inutiles, présenter ExtraTrees. L’écart tient à trois clients dans chaque catégorie d’erreur. Il ne suffit pas à conclure à une supériorité générale.

Sur les cinq plis, la forêt Spark atteint 84,54 % de précision et 79,61 % de rappel en réunissant les prédictions hors pli. ExtraTrees atteint 88,80 % et 84,71 %. Les deux dépassent déjà les seuils sur les données de développement.

## Protocole

Source [Iranian Churn, UCI Machine Learning Repository, 2020](https://doi.org/10.24432/C5JW3Z), [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Les variables couvrent les neuf premiers mois et la cible est observée au douzième mois. Le script normalise les en-têtes, exclut Status et Customer Value par prudence et retire Age Group redondant avec Age. Les dix variables conservées figurent dans uci-results.json.

Les 3 150 observations représentent 2 826 combinaisons distinctes des dix variables. Les profils identiques ne traversent pas les partitions. Le premier pli stratifié et groupé de graine 42 fixe les 622 observations de test dont 83 départs. Les 2 528 observations de développement passent par cinq plis groupés de graine 43. Cette séparation réduit les fuites par doublons sans prouver que les clients sont tous distincts. Aucune date individuelle ne permet de simuler une véritable validation sur une période ultérieure.

La comparaison locale évalue régression logistique, forêt, ExtraTrees, gradient boosting, voisins, SVM et moyenne de trois modèles. Les seuils de 0,10 à 0,90 par pas de 0,01 maximisent la plus petite marge aux objectifs de précision et de rappel. Les modèles atteignant une AUC de 0,80 sont prioritaires. ExtraTrees utilise 350 arbres et 80 % des variables par division. Le comparateur Spark, ajouté après le premier essai local, utilise les mêmes partitions, 120 arbres, profondeur 12, 64 intervalles et 70 % des variables. Les paramètres Spark sont fixés avant son essai. Les probabilités égales au seuil sont positives dans le script local, négatives dans Spark.

L’étude cumulative garde le même ExtraTrees, les mêmes plis et le même réglage des arbres. Les AUC hors pli passent de 0,7724 avec ancienneté, âge, tarif et charges à 0,9601 avec les usages, 0,9651 avec les échecs d’appels et 0,9868 avec les réclamations. L’effet est prédictif et dépend de l’ordre d’ajout. UCI ne contient pas le volume de données mobiles. Les modèles UCI ne sont pas compatibles avec les entrées du scoring IBM.

## Reproduction

Installer les dépendances facultatives de requirements-uci.txt dans un environnement Python 3.13 en plus de requirements.txt. Depuis la branche S3 et avec le cluster actif, exécuter sous PowerShell

```powershell
python scripts/uci_churn.py
python scripts/uci_blocks.py
$dir = '/tmp/uci-' + [guid]::NewGuid().ToString('N')
docker cp data/uci/uci-folds.csv "namenode:$dir.csv"
docker exec namenode hdfs dfs -mkdir -p $dir
docker exec namenode hdfs dfs -put "$dir.csv" "$dir/folds.csv"
docker cp scripts/uci_spark.py "spark-master:$dir.py"
docker exec spark-master /spark/bin/spark-submit --master spark://spark-master:7077 --total-executor-cores 2 --executor-memory 1g "$dir.py" "hdfs://namenode:9000$dir/folds.csv" "hdfs://namenode:9000$dir" "$dir.json"
docker cp "spark-master:$dir.json" reports/uci-spark.json
python -m pytest tests -q --cov=producers --cov=airflow/dags --cov=spark-jobs/batch --cov=spark-jobs/ml --cov=spark-jobs/streaming --cov=scripts.churn_thresholds --cov=scripts.uci_churn --cov=scripts.uci_blocks --cov=scripts.uci_spark
```

Les données et les modèles autres que la forêt Spark UCI restent locaux. ExtraTrees est sauvegardé dans `models/uci_iran_extra_trees_sklearn.joblib`. La copie locale de la forêt Spark se trouve dans `models/uci_iran_rf_spark.zip`. La forêt Spark de cet essai est sous hdfs://namenode:9000/tmp/uci-c20f8f3099/model. Les scripts UCI atteignent respectivement 90 %, 89 % et 98 % de couverture des lignes. Les 90 tests ont réussi avec les dépendances UCI installées.

## Intégration après expérimentation

Le [déploiement Airflow](sprint3-validation.md) utilise la forêt Spark sauvegardée dans HDFS sous `/data/models/uci_iran_rf_s3_v1`. Airflow exécute la forêt MLlib iranienne sur 622 cas historiques réservés. Le lot est fixe et les étiquettes sont retirées avant prédiction. Pour une campagne réelle, il faudra alimenter le traitement avec les usages récents des abonnés et mesurer leurs départs ultérieurs.
