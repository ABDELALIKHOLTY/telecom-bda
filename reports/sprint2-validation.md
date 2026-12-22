# Sprint 2 — Validation du traitement batch

Le 22 décembre 2026, la branche locale `feature/sprint2-validation` a été testée sur le cluster Docker du Sprint 1. Le périmètre couvre BF2, BF3, les §4.2, 4.3, 6.2 et 7.2, ainsi que le livrable L4. Le cluster utilise Spark 3.0.0, Hive 3.1.3 et Airflow 2.7.3.

## Flux testé

```mermaid
flowchart LR
    P[Producteur S1] --> K[Kafka]
    G[Générateur 1 M] --> K
    K --> I[Ingestion horaire]
    I --> R[HDFS Parquet par date]
    I --> X[Rejets]
    R --> H[Hive externe cdr_raw]
    R --> D[KPI par zone, heure et type]
    R --> C[Performance des cellules]
    R --> T[Top 100 hebdomadaire]
    A[Profils actifs] --> S[Scoring hebdomadaire]
    M[Modèle MLlib v1] --> S
    D --> O[Parquet et tables internes Hive]
    C --> O
    T --> O
    S --> O
```

Les copies de test des DAGs utilisent un topic Kafka, des chemins HDFS, une base Hive et une base de métadonnées Airflow propres à chaque essai. Les tâches sont déclenchées par `airflow dags test`. Les planifications sont contrôlées en tests unitaires. Les modèles et les profils existants sont lus sans entraînement. Les journaux locaux contiennent des identifiants de test et restent hors Git.

| Job | Horaire du DAG | Contrôle |
|---|---|---|
| job_cdr_ingestion | Chaque heure | Validation, partitionnement et séparation des rejets |
| job_daily_kpi | 02 h chaque jour | Volumes, durées moyennes, statuts et taux de coupure |
| job_cell_analysis | 02 h chaque jour | Charge, taux d’erreur et congestion par cellule |
| job_top_clients | Lundi à 03 h | Classement par DATA puis durée VOICE, revenu et identifiant pour départager les égalités |
| job_churn_scoring | Lundi à 03 h | Un score entre 0 et 1 par client actif |

Le fichier historique contient 7 043 profils. L'hypothèse retenue assimile `Churn=No` à un abonnement actif. Le contrôle Hive rapproche les identifiants des scores de ceux des 5 174 profils correspondants. Une source d'abonnements en production devrait fournir le statut courant. Le modèle sauvegardé et ses transformations sont requis pour le scoring. Un modèle absent, une source manquante ou aucune prédiction font échouer le job. Les trois DAGs vérifient que leurs tables de sortie sont non vides.

## Résultats et limites

- 71 tests réussis. Flake8 passe sur les producteurs, les modules batch et ML, les DAGs, les tests et les deux scripts Python d'audit S2. La couverture des lignes atteint 86 % sur 16 modules. Le minimum par module atteint 73 % pour un seuil de 70 %. Les cinq jobs atteignent respectivement 78 %, 85 %, 78 %, 73 % et 87 % dans l'ordre du tableau. Les simulations unitaires sont complétées par les exécutions Docker.
- Essai `s2_9e7939757e24` avec le producteur du Sprint 1. Les 1 500 messages valides ont été conservés et 15 messages invalides isolés. Les deux agrégats conservent les 1 500 appels. Les contrôles Hive trouvent un Top 100 complet et 5 174 prédictions. Les 12 tâches ont réussi. Aucune incohérence des compteurs ou des taux contrôlés.
- Performance de référence `d73ad326060c464a8c6fbfd0ae3a0e52` sur un million de CDR synthétiques. Lecture et cache en 10,17 s, KPI en 4,53 s, cellules en 3,73 s et Top 100 en 8,81 s. Le total mesuré par horloge monotone est de **27,248 s**, inférieur à 300 s. Avec la génération Parquet, il atteint 68,13 s. La relecture confirme un million d'appels dans chacun des deux agrégats, 15 000 couples cellule-jour et cinq Top 100. Le seuil est strict. Un échantillon plus petit ne peut pas valider le critère.
- Ce chronométrage mesure les trois calculs sur CDR avec leurs écritures Parquet dans une session Spark. Il exclut démarrage de Spark, Kafka, Hive, Airflow, scoring sur profils et relecture de contrôle. Le test d'intégration distinct ci-dessous permet de vérifier la chaîne complète.

## Intégration sur un million de CDR

L'essai `s2_e1b67e81b4da` a utilisé le générateur Spark sur 30 jours et 500 cellules pour publier les neuf champs du Sprint 1. Après l'interruption de la session hôte, le contrôle des trois partitions Kafka a trouvé 342 111, 318 950 et 338 939 messages. La reprise a démarré à l'étape 1 sans nouvelle publication. Les 12 tâches ont réussi.

| Vérification | Résultat |
|---|---|
| Ingestion Kafka et Parquet | 1 000 000 valides et 0 rejet |
| Relecture Hive et quatre requêtes HiveQL | 1 000 000 bruts, 1 000 000 côté KPI et 1 000 000 côté cellules |
| Contrôles des compteurs et des taux | 0 anomalie KPI et 0 anomalie cellule |
| Classement | Cinq semaines avec 100 clients distincts et 100 rangs de 1 à 100 |
| Scoring séparé sur le fichier client | 5 174 profils actifs et 5 174 prédictions valides |

Les horodatages UTC du journal Airflow vont de 16 h 35 min 55,796 s pour la première commande à 16 h 40 min 46,554 s pour la fin du dernier DAG. Cela donne **290,758 s**, soit 9,242 s de marge sur cinq minutes sur cet essai. Cette durée inclut les cinq jobs et les vérifications intégrées aux DAGs. Elle exclut le chargement initial de Kafka, l'initialisation de l'environnement de test et la relecture indépendante des résultats Hive. Elle ne garantit pas le même délai sous une autre charge.

Les journaux locaux sont `reports/benchmark-s2.log`, `reports/million.log`, `reports/controle-1500.log`, `reports/controle-1m.log` et `reports/s2-20261222163951.log`. Les étapes ont été exécutées séparément. Le lanceur PowerShell consolidé a été vérifié en mode `-UnitOnly`.

## Reproduction

Depuis la racine de la branche, avec Docker actif, le jeu Telco et le modèle v1 présents dans HDFS, exécuter sous PowerShell

```powershell
.\scripts\audit_sprint2.ps1 -UnitOnly
.\scripts\audit_sprint2.ps1
```

La deuxième commande enchaîne les contrôles de style, les tests avec seuil par module, le benchmark Spark, le petit lot et le million via Kafka. Elle écrit dans `reports/s2-*.log`. Pour reprendre uniquement les vérifications après les trois DAGs, utiliser `python scripts/audit_sprint2.py --million --resume ID 4` en remplaçant ID par l'identifiant de l'essai. La rétention des messages de test est de 24 h. Les tables et fichiers de test restent disponibles pour inspection et consomment de l'espace disque.

Le dépôt reste public selon le choix du propriétaire, en écart avec le §6.2. Les modifications S2 restent locales. La disponibilité historique, l'espace disque et la version Python des conteneurs restent des points de conformité transversaux du Sprint 1.
