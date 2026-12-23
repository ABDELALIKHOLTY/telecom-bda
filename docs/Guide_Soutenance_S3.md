# Sprint 3 · Présenter la prédiction des résiliations

[Chapitre Word](Rapport_S3.docx) · [Diaporama avec notes](Soutenance_S3.pptx)

Prévoir environ 8 minutes. Garder ouverts le [notebook IBM exécuté](../notebooks/churn_prediction_mllib.ipynb), les [courbes de seuil](L6_Seuils.pdf) et le [contrôle de généralisation](../reports/uci-generalization.md). Les résultats enregistrés permettent une démonstration sans relancer Spark.

## 1. Pourquoi prédire les résiliations ? · 30 s

Nous cherchons à repérer les clients qui vont partir. Une équipe de fidélisation doit pouvoir compter sur les alertes et repérer suffisamment de départs. Ce sont deux questions différentes, que nous avons mesurées séparément.

**À montrer** — Montrer les trois objectifs et préciser la classe positive.

## 2. Le protocole demandé par le CDC · 50 s

Nous avons suivi le CDC sur IBM avec les quatre familles demandées et une variante pondérée. Les chiffres de cette diapositive servent au choix du modèle. Nous n’avons pas utilisé les scores de test pour choisir le gagnant dans cette version du protocole.

**À montrer** — Ouvrir le notebook et montrer la préparation dans les plis puis la sélection.

## 3. Que valent les alertes IBM ? · 55 s

Sur 461 clients que nous contacterions, 253 partiraient réellement. Le modèle retrouve plus de trois départs sur quatre, mais 208 appels commerciaux risquent d’être inutiles. Cette limite a motivé la suite de notre travail.

**À montrer** — Pointer les 208 fausses alertes. Calculer 253 / 461 devant le jury.

## 4. Changer le modèle suffit-il ? · 50 s

Avant de changer de données, nous avons essayé plusieurs familles, profondeurs, pondérations et seuils. Le meilleur résultat reste à 58,83 % de précision quand le rappel doit atteindre 70 %. Nous avons ensuite vérifié si des mesures d’usage apportaient une information supplémentaire.

**À montrer** — Afficher le graphique de L6_Seuils.pdf. Distinguer le choix par F1 et la recherche sous contrainte.

## 5. Comment tester le rôle des usages ? · 45 s

Nous avons choisi UCI pour son historique d’usage. Garder les profils identiques dans un même groupe évite de retrouver une copie exacte en test. Le choix du modèle repose sur les deux objectifs métier.

**À montrer** — Expliquer pourquoi les identifiants des deux sources ne permettent aucune jointure.

## 6. Qu’apportent les données d’usage ? · 45 s

Voici notre expérience centrale. Sur les mêmes clients et avec le même modèle, nous ajoutons progressivement les informations disponibles. Le classement progresse surtout avec les usages. Ce résultat justifie de collecter ces variables dans notre projet.

**À montrer** — Suivre les barres de haut en bas. Le gain se mesure uniquement au sein de la population UCI.

## 7. Quel modèle choisir pour la campagne ? · 50 s

Je présenterais Spark pour sa détection de 75 départs sur 83. ExtraTrees est aussi pertinent si nous voulons éviter les contacts inutiles. L’exactitude de 96,14 % est identique, bien que les erreurs diffèrent.

**À montrer** — Demander quelle erreur coûte le plus cher à l’opérateur.

## 8. Que veut dire prédire 0 ou 1 ? · 45 s

Je cache la colonne Réel et je demande ce que signifie le 1 de Spark pour le client C. Je révèle ensuite les réponses. Le cas E montre que deux modèles peuvent être d’accord et se tromper ensemble.

**À montrer** — Masquer la dernière colonne avec la main ou un cache puis révéler C, D et E.

## 9. Les résultats se généralisent-ils ? · 50 s

Le contrôle réduit le risque que les scores viennent de profils mémorisés. Une baisse apparaît sur certains groupes. Nous ne pouvons pas exclure tout surapprentissage. La prochaine preuve serait un test sur une période future chez l’opérateur.

**À montrer** — Afficher les résultats par pli et terminer sur les données à collecter.

## 10. Quel modèle Airflow utilise-t-il ? · 55 s

Nous avons commencé par IBM Telco, recommandé dans le CDC. Avec 54,88 % de précision, près d’une alerte sur deux était fausse. Nous avons donc cherché des données sur les appels et les réclamations. Sur Iranian Churn, nous avons choisi la forêt Spark pour détecter davantage de départs qu’ExtraTrees, en acceptant trois fausses alertes de plus. Sur 91 alertes, 75 correspondent à un départ réel. Huit départs nous échappent. Les clients sont différents de ceux d’IBM, ce qui limite la comparaison.

Montrer la [requête Hive et la matrice de confusion](../reports/sprint3-validation.md). Additionner les 30 alertes MEDIUM et les 61 HIGH.

## Questions possibles du jury

**Le CDC est-il respecté sur IBM ?**

Les quatre familles Spark ont été évaluées sur cinq plis. L’AUC et les scores pondérés passent les cibles. La précision des résiliations reste à 54,88 %. La conformité sur cette classe est donc partielle.

**Pourquoi deux valeurs de précision pour la forêt IBM en validation ?**

55,83 % correspond au seuil choisi par F1. Les 57,79 % correspondent à une autre règle qui maximise la précision en imposant au moins 70 % de rappel. Le test historique donne 54,88 %.

**Pourquoi essayer CatBoost et HistGB ?**

IBM comporte de nombreuses catégories. CatBoost permet de traiter des variables catégorielles [4]. HistGB explore des interactions non linéaires par arbres boostés. Nous avons vérifié les gains sur les mêmes plis.

**Pourquoi ne pas fusionner IBM et UCI ?**

Aucun identifiant commun ne permet de relier les personnes. UCI vérifie une hypothèse sur une autre population. Les mesures de consommation de données mobiles restent à collecter.

**Le modèle est-il en production ?**

Airflow exécute la forêt MLlib iranienne sur 622 cas historiques réservés. Le lot est fixe et les étiquettes sont retirées avant prédiction. Pour une campagne réelle, il faudra alimenter le traitement avec les usages récents des abonnés et mesurer leurs départs ultérieurs.

**Peut-on garantir ces résultats chez un autre opérateur ?**

Non. Une validation chronologique sur de nouveaux abonnés avec les mêmes variables et des résiliations observées reste nécessaire.

## Sources et pièces à ouvrir

[Protocole IBM](../reports/sprint3-validation.md) · [Métriques IBM](L6_Sprint3.pdf) · [Recherche de seuils](../reports/s3-seuils.md) · [Protocole UCI](../reports/uci-validation.md) · [Ajout des variables](../reports/uci-blocks.json) · [Test UCI](L6_UCI.pdf)

1. [IBM Telco Customer Churn · Kaggle](https://www.kaggle.com/blastchar/telco-customer-churn)

2. [Iranian Churn · UCI, 2020 · CC BY 4.0](https://doi.org/10.24432/C5JW3Z)

3. [Scikit-learn · Choix du seuil de décision](https://scikit-learn.org/stable/modules/classification_threshold.html)

4. [CatBoost · Traitement des variables catégorielles](https://catboost.ai/docs/en/features/categorical-features)
