# Les modèles UCI généralisent-ils ?

Les deux modèles réussissent mieux sur leurs données d’apprentissage. L’écart d’exactitude reste modéré, mais les écarts de précision et de rappel sur les départs justifient une surveillance. Le risque de surapprentissage reste plausible. Cette étude ne valide pas un autre opérateur.

| Modèle et échantillon | Exactitude | AUC | Précision churn | Rappel churn |
|---|---:|---:|---:|---:|
| Spark, apprentissage | 98,66 % | 0,9988 | 92,95 % | 99,27 % |
| Spark, test initial | 96,14 % | 0,9856 | 82,42 % | 90,36 % |
| Spark, cinq plis par usage | 93,78 % | 0,9738 | 85,34 % | 72,93 % |
| ExtraTrees, apprentissage | 98,85 % | 0,9995 | 94,23 % | 99,03 % |
| ExtraTrees, test initial | 96,14 % | 0,9872 | 84,71 % | 86,75 % |
| ExtraTrees, cinq plis par usage | 95,27 % | 0,9856 | 84,60 % | 85,45 % |

Les modèles sauvegardés sont rechargés, sans changement de seuil. Les matrices de confusion sur les 622 profils exclus de l’apprentissage initial sont reproduites. Ces résultats avaient déjà été consultés. Aucune observation ne présente les dix mêmes variables dans les deux partitions.

Pour renforcer la séparation, les profils ont été regroupés par tranches de 600 secondes, 10 appels, 20 SMS et 5 numéros distincts, soit 1 071 groupes. Les 144 profils du test initial dont le groupe était absent des 2 528 observations d’apprentissage comprennent seulement 13 résiliations. Chaque modèle détecte 11 départs, manque 2 départs et produit une fausse alerte. Cette petite taille limite la portée des résultats.

Pour le second contrôle, chaque modèle est réentraîné cinq fois avec ses réglages fixes. Les groupes entiers sont exclus à tour de rôle. Chaque prédiction porte sur une observation exclue de l’ajustement correspondant. Les hyperparamètres et seuils avaient été choisis précédemment sur ce jeu UCI. Les scores regroupés sont donc un test de robustesse interne. Les groupes induisent des proportions de départs variables. Sur le pli de 801 lignes dont 195 départs, Spark manque 62 résiliations (rappel 68,21 %) et ExtraTrees produit 62 fausses alertes (précision 72,57 %). Chacun respecte les trois seuils sur quatre plis sur cinq.

## Six exemples synthétiques jamais présents dans les 3 150 lignes

Les scores sont ceux des modèles sauvegardés. Dans chaque paire, seule la présence d’une réclamation change. Les valeurs ne représentent pas des probabilités individuelles calibrées.

| Usage | Réclamation | Score Spark | Score ExtraTrees |
|---|---|---:|---:|
| 126 appels, 160 SMS | Non | 0 % | 0 % |
| 126 appels, 160 SMS | Oui | 2,50 % | 4,57 % |
| 18 appels, 3 SMS | Non | 10,23 % | 6,00 % |
| 18 appels, 3 SMS | Oui | 99,17 % | 98,57 % |
| 54 appels, 23 SMS | Non | 3,68 % | 2,29 % |
| 54 appels, 23 SMS | Oui | 85,00 % | 84,29 % |

La sensibilité à la réclamation est forte pour les deux dernières paires. Ces exemples sans issue observée illustrent le comportement des modèles. Ils sont exclus des métriques. Pour valider en conditions réelles, figer les modèles et évaluer les départs futurs sur une cohorte indépendante.

## Preuves et reproduction

[Résultats Spark](audit-spark-summary.json) · [Résultats ExtraTrees](audit-extra-summary.json) · [Protocole initial](uci-validation.md)

Après le protocole initial, reprendre le chemin HDFS du modèle dans $dir. Les fichiers individuels restent hors Git.

```powershell
python scripts/prepare_generalization.py
$id = '/tmp/audit-' + [guid]::NewGuid().ToString('N')
docker cp data/uci/audit-input.csv "namenode:$id.csv"
docker exec namenode hdfs dfs -put "$id.csv" "$id.csv"
docker cp scripts/spark_generalization.py "spark-master:$id.py"
docker exec spark-master /spark/bin/spark-submit --master spark://spark-master:7077 --total-executor-cores 2 --executor-memory 1g "$id.py" "hdfs://namenode:9000$id.csv" "hdfs://namenode:9000$dir/model" "$id.json"
docker cp "spark-master:$id.json" reports/audit-spark.json
python scripts/audit_generalization.py
python -m pytest tests/test_generalization.py -q
```
