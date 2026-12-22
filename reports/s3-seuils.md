# Sprint 3 · Pourquoi la précision churn atteint 54,88 %

[Courbe et comparaison des modèles](../docs/L6_Seuils.pdf) · [Résultats Spark](s3-operating-points.json) · [Comparateurs](s3-frontier.json)

## Verdict

Aucune des 11 configurations ne satisfait simultanément les deux objectifs de la classe positive sur les cinq plis. HistGB 7 atteint 58,83 % de précision avec au moins 70 % de rappel. Ce gain de 1,04 point sur la forêt MLlib reste à confirmer. La moyenne de quatre modèles atteint la meilleure AUC regroupée (0,8465). Ce résultat ne prouve pas que les seuils sont impossibles à atteindre avec d’autres données ou méthodes.

Les 75 % de précision et 70 % de rappel sont examinés ici pour la classe résiliation. Le §4.5 ne précise pas le type de moyenne. L’AUC de 0,8545 et les métriques pondérées (82,36 % et 78,71 %) de la forêt restent celles du rapport principal. Les résultats ci-dessous concernent les départs uniquement.

## Origine des erreurs

Le modèle MLlib utilise 80 arbres de profondeur maximale 6 avec la graine 42. Le prétraitement ajuste l’imputation, l’encodage et la mise à l’échelle sur chaque pli d’apprentissage. Le seuil 0,31 privilégie la sensibilité une fois les critères pondérés remplis. Ce seuil de décision est indépendant des étiquettes commerciales LOW, MEDIUM et HIGH. Le seuil modifie les décisions, sans améliorer le classement des clients par risque.

Sur les 1 329 profils du test historique, 328 ont résilié. Avec le seuil 0,31, 253 des 461 alertes correspondent à une résiliation. La précision vaut 253 / 461 = 54,88 %. Pour garder 253 détections tout en atteignant 75 %, il faudrait au plus 84 fausses alertes, soit 124 de moins que les 208 observées.

| Tranche de score | Profils | Résiliations | Clients restés |
|---|---:|---:|---:|
| Jusqu’à 0,31 inclus | 868 | 75 | 793 |
| Au-dessus de 0,31 et jusqu’à 0,50 | 225 | 96 | 129 |
| Au-dessus de 0,50 | 236 | 157 | 79 |

Les 129 erreurs supplémentaires sur la tranche intermédiaire expliquent la chute de précision quand on abaisse le seuil. Parmi les contrats mensuels, on trouve simultanément 207 des 208 faux positifs et 252 des 253 vrais positifs. Le contrat seul distingue mal ces deux populations. La comparaison est descriptive, sans conclusion causale.

## Méthode

Les 7 043 identifiants sont uniques. Onze montants TotalCharges sont vides. La séparation Spark est reproduite avec les 5 714 identifiants d’entraînement et leurs cinq plis strictement vérifiés. Les prédictions de validation de chaque client proviennent d’un modèle ajusté sans ce client. Pour Spark, 5 552 scores distincts ont été examinés en conservant ensemble les ex æquo. Le premier objectif maximise la précision sous contrainte de rappel de 70 %. Le second maximise le rappel sous contrainte de précision de 75 %. La règle de balayage est score supérieur ou égal au seuil exact, avec valeurs non arrondies dans le JSON. Les seuils historiques 0,31 et 0,50 utilisent la comparaison stricte de la forêt.

Les maxima sont exploratoires, calculés sur les prédictions hors pli regroupées. L’AUC regroupée peut différer de la moyenne des cinq AUC. Les candidats externes n’ont pas utilisé le test. Le test historique a déjà été consulté lors de travaux antérieurs. Toute modification opérationnelle demande une confirmation sur une nouvelle cohorte.

## Réglages comparés

- Régression logistique, C de 0,1, sans puis avec pondération des classes.
- Forêts scikit-learn de 180 arbres avec profondeur maximale 6, puis profondeur 12 avec au moins 8 observations par feuille.
- Gradient boosting sur histogrammes avec 7 ou 15 feuilles, 110 ou 140 itérations et pénalité L2 de 2 ou 5.
- CatBoost de profondeur 5, 200 itérations, taux 0,05 sur le fichier brut puis enrichi. Une troisième variante emploie une profondeur de 4, 250 itérations et un taux de 0,04.
- Moyenne simple des probabilités CatBoost enrichi, HistGB 7, logistique et forêt 6. Les variables dérivées décrivent la dépense moyenne, l’écart avec le tarif actuel, le début du contrat et les interactions fibre, assistance et contrat.

| Configuration | Précision max. si rappel ≥ 70 % | Rappel max. si précision ≥ 75 % |
|---|---:|---:|
| HistGB 7 | 58,83% | 26,87% |
| CatBoost base | 58,35% | 27,00% |
| RF 6 | 58,32% | 27,58% |
| Blend | 58,23% | 29,27% |
| CatBoost enriched | 58,14% | 28,62% |
| CatBoost 4 | 57,95% | 27,90% |
| RF 12 | 57,94% | 26,74% |
| Spark RF | 57,79% | 26,35% |
| LR balanced | 57,55% | 29,40% |
| LR | 57,51% | 29,20% |
| HistGB 15 | 56,68% | 25,89% |

## Décision recommandée

Pour une équipe cherchant davantage de précision sans passer sous 70 % de rappel, expérimenter le seuil 0,34395451769567315. Sur le test historique de la forêt, il conserve 242 détections sur 328 et donne 177 faux positifs. Il évite 31 fausses alertes mais manque 11 départs de plus que 0,31. Le seuil visant 75 % de précision est adapté à une liste prioritaire restreinte, avec seulement 105 départs détectés sur 328. Aucun seuil ni modèle du cluster n’a été remplacé.

Pour progresser, collecter les réclamations, incidents, variations de consommation et appels avant la date de prédiction, avec un identifiant client commun et une date de départ ultérieure. Le CSV actuel ne permet pas de relier les CDR synthétiques aux profils. Réserver une période ultérieure pour une évaluation temporelle. Ne pas utiliser des informations disponibles après la résiliation.

## Reproduction locale

Reprendre la procédure de [validation S3](sprint3-validation.md) pour obtenir les plis et le modèle. Placer audit_forest.py à côté de train_churn_model.py dans le dossier temporaire Spark. Les fichiers intermédiaires contiennent des scores individuels ou des identifiants et restent hors Git. Les comparaisons locales utilisent pandas, NumPy, scikit-learn 1.6.1, CatBoost 1.2.10 et matplotlib.

```powershell
docker cp scripts/audit_forest.py "spark-master:$dir/ml/"
docker exec spark-master /spark/bin/spark-submit --master spark://spark-master:7077 --total-executor-cores 2 --executor-memory 1g "$dir/ml/audit_forest.py" $model "$dir/folds.json" "$dir/rf.json"
docker cp "spark-master:$dir/rf.json" reports/rf.json
docker cp "spark-master:$dir/rf.json.test" reports/rf-test.json
python scripts/churn_thresholds.py reports/rf.json reports/rf-test.json reports/s3-operating-points.json
python scripts/churn_frontier.py $env:TELCO_CSV "reports/folds-$id.json" reports/s3-frontier.json
python scripts/render_thresholds.py reports/rf.json
```
