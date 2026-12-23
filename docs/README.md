# TelecomBDA · Documentation et livrables

[Bilan des tests S1 à S3 avant le Sprint 4](../reports/validation-s1-s3.md)

| Sprint | Documents | Résultats |
| --- | --- | --- |
| 1 · Infrastructure | [Architecture](L2_Sprint1.pdf) · [UML](sprint1-uml.md) · [Exploitation](notes-infra.md) | [Bilan S1](../reports/sprint1-validation.md) |
| 2 · Batch et Airflow | [Guide du projet](../README.md) | [Bilan S2](../reports/sprint2-validation.md) |
| 3 · Streaming et ML | [Rapport Word](Rapport_S3.docx) · [Diaporama](Soutenance_S3.pptx) · [Guide oral](Guide_Soutenance_S3.md) | [Bilan S3](../reports/sprint3-validation.md) |
| 3 · Expériences | [IBM](L6_Sprint3.pdf) · [Seuils](L6_Seuils.pdf) · [UCI](L6_UCI.pdf) | [Robustesse](../reports/uci-generalization.md) |

## Où ranger les fichiers

Les chemins partent de la racine. Les captures documentaires vont dans `docs/captures/`. Le cahier des charges local est dans `docs/cdc.pdf`. Les images de travail et les copies intermédiaires restent hors du dépôt.

| Chemin | Contenu |
| --- | --- |
| `reports/` | Bilans Markdown, mesures JSON et historique de disponibilité dans `monitoring/` |
| `logs/sprint1/`, `logs/sprint2/`, `logs/sprint3/` | Journaux des validations locales par sprint. Les anciens essais transversaux sont dans `logs/historique/`. Airflow garde son répertoire de service `airflow/logs/`. |
| `data/uci/` | Source UCI, partitions et observations préparées pour les contrôles |
| `models/` | `ibm_telco_rf_spark.zip` pour IBM, `uci_iran_rf_spark.zip` et `uci_iran_extra_trees_sklearn.joblib` pour UCI |
| `scripts/`, `tests/` | Automatisation et vérifications réutilisables |

La forêt Spark UCI est incluse dans Git. Les journaux, données et autres modèles restent locaux. Après clonage, suivre le [guide de déploiement](../reports/sprint3-validation.md) ou [rejouer les expériences UCI](../reports/uci-validation.md). Créer les autres espaces Git à côté du dépôt, par exemple avec `git worktree add ../telecom-bda-experience -b experience`.

## Sprint 1 · Infrastructure

Les contrôles fonctionnels du 22 décembre 2026 ont réussi. La conformité complète reste ouverte. Pour présenter le travail, utiliser les versions ci-dessous.

## Livrables des semaines 1 à 4

| CDC §8 | Document de référence | Vérification |
|---|---|---|
| L1 · semaine 1 | `docs/cdc.pdf` (copie locale) | Le PDF est présent. L’accord de l’encadrant reste à confirmer. |
| L2 · semaine 2 | [Architecture PDF](L2_Sprint1.pdf) et [source Draw.io](L2_Sprint1.drawio) | Schéma Lambda et cinq vues UML. Les quatre premiers onglets présentent le Sprint 1. Les sept autres montrent la cible du projet. |
| L3 · semaine 4 | [Compose](../docker-compose.yml), [README](../README.md) et [guide de déploiement](notes-infra.md) | Le socle comprend 14 services. Les fichiers locaux diffèrent de la version publiée. Le dépôt public ne satisfait pas au §6.2. |

## Architecture globale

[Les sept vues modifiables du projet](architecture-telecom-bda.drawio) sont aussi les sept derniers onglets de L2. L’architecture distingue les services locaux, les objectifs de performance à vérifier et les options de déploiement. Les tableaux de bord Superset relèvent du Sprint 4. Le suivi local est actif. HBase ne fait pas partie du flux d’alertes déployé.

## Présentation de L2

- Page 1 du PDF : parcours des CDR et branches de l’architecture Lambda.
- Pages 2 à 6 : séquence, modèle de données, déploiement, cas d’utilisation et activité. Le [fichier Mermaid](sprint1-uml.md) détaille les cinq vues.
- Page 7 : résultats de l’audit. Sur 51 000 CDR, 50 452 ont été acceptés et 548 isolés. Les neuf champs correspondent aux messages Kafka.
- Pages 8 à 10 : captures [HDFS](captures/hdfs.png), [Spark](captures/spark.png) et [YARN](captures/yarn.png). Ces captures illustrent l’environnement. Les mesures du lot proviennent du [rapport de validation](../reports/sprint1-validation.md).

## Ce qui reste à vérifier

La machine hôte disposait de 18,68 Go libres lors de l’audit, pour 50 Go demandés. Dans les conteneurs Spark, Python 3.10.22 respecte le minimum 3.9 depuis la migration du 23 décembre. Le suivi comporte une interruption de collecte et ne démontre pas 99 % de disponibilité sur le projet. Les tests d’ACL HDFS ne prouvent pas l’authentification individuelle dans Hive.

## Versions antérieures à conserver séparément de la remise

- `L2_Architecture_TelecomBDA.pdf` décrit 12 conteneurs, Hive 2.3.2 et une copie en archive froide. La version courante utilise Hive 3.1.3 et deux copies à tous les niveaux.
- [Schéma Lambda initial](captures/architecture-lambda.png) présente aussi les extensions cloud et DevOps envisagées. La page 4 du PDF courant décrit le déploiement effectif.
- `.gitkeep` est un fichier de maintien du dossier dans Git.

Pour contrôler le dossier sans démarrer Docker, lancer `python -m pytest -q tests/test_sprint1_docs.py` depuis la racine du projet.
