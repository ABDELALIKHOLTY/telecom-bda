# Sprint 1 — Validation du 22 décembre 2026

Les journaux de cette section se trouvent dans `logs/sprint1/`.

Journal consolidé (local : `s1-20261222150803.log`)

L’audit fonctionnel a réussi après la migration vers Hive 3.1.3. La conformité complète au CDC reste ouverte. Les scénarios de panne décrits ci-dessous ont été exécutés séparément lors des essais précédents.

Pendant le test de panne isolé (local : `sprint1-failure.log`), Docker a confirmé l’arrêt de dn1. Le fichier est resté lisible par IP avec dfs.client.use.datanode.hostname=false. Après redémarrage, fsck indique HEALTHY et Live_repl=2. La lecture par nom a échoué lors d’un premier essai.

| Contrôle | Résultat |
|---|---|
| Tests ciblés | 30 réussis sur les trois modules du Sprint 1 |
| Couverture par instruction | 86 % au total, modules à 94 %, 91 % et 78 % |
| Branches | 53 sur 60 (88,3 %), respectivement 23/26, 3/4 et 27/30 |
| Suite du dépôt | 61 réussis sur la branche de livraison, 68 sur la copie de travail incluant le ML (local : `s1-docs-final.log`), dont quatre contrôles documentaires |
| Kafka | 51 000 CDR en 300,000 s, soit 10 199,98 CDR/min |
| Confirmations observées par minute | 10 200 sur chacune des cinq minutes |
| Facturation | 42 960 messages sur un topic distinct |
| Ingestion Spark | 50 452 valides et 548 rejets (1,075 %) |
| Parquet relu | 51 000 identifiants distincts, partitions année/mois/jour |
| Valeurs manquantes | 0 sur 51 000 pour chacun des deux MSISDN et pour call_start |
| HDFS | Deux DataNodes, lecture directe depuis chacun, réplication 2 aux trois niveaux |
| Droits sur /data/raw/cdr | Lecture des trois rôles, écriture réservée à l'ingénieur parmi ces rôles |
| YARN | Un NodeManager actif |

## Comparaison intégrale

Kafka et Parquet (local : `s1-20261222150803-compare-final.log`) · Hive 3 (local : `s1-20261222150803-hive.log`) · Couverture des branches (local : `s1-branches.log`) · Suite complète (local : `s1-tests-all.log`)

Les 51 000 CDR concordent champ par champ sur les neuf champs JSON après typage, y compris le nombre d’occurrences. Les dates des partitions correspondent à call_start. La première comparaison distribuée est restée bloquée. Le contrôle réussi utilise deux compteurs de lignes en mémoire sur le même lot borné et a été intégré au script d’audit pour les prochaines exécutions. Les contrôles de panne antérieurs n’ont pas été répétés sur le cluster partagé.

## Reproduction

Depuis la racine du dépôt avec Docker Compose en marche et les dépendances Python installées, lancer `powershell -File scripts/audit_sprint1.ps1`. Le script rétablit les comptes de test dans le NameNode. Il crée deux topics dédiés avec une rétention de données de 24 heures et un répertoire HDFS sous /tmp par exécution. Les topics et fichiers de test restent disponibles pour inspection.

Exécution complète s1-20261222150803 sur trois brokers. Voir aussi le test de panne Kafka (local : `kafka-failure.log`). Le leader kafka3 a été arrêté après 100 messages. Les 200 premiers ont été relus avant redémarrage et les 300 après resynchronisation, en ordre et sans doublon. Les neuf partitions métier ont retrouvé trois répliques synchronisées. Le contrôle de débit repose sur les confirmations observées par le producteur et sur la vérification finale des offsets. Les données et les checkpoints du flux métier ont été préservés.

## Complément de conformité

Contrôle CDC local (local : `cdc-s1.log`) · Schéma Hive 3 (local : `hive3-final.log`) · Lecture et écriture HDFS (local : `hive3-write.log`) · Extension HDFS (local : `sprint1-scale.log`)

Le contrôle du 22 décembre relevait 18,68 Go libres sur le disque hôte. Au bilan des 55 échantillons, toutes les sondes étaient simultanément au vert dans 96,36 % des cas. Une interruption de collecte dépasse 90 s. Cette proportion ne mesure pas la disponibilité métier sur le projet entier.

- Hive 3.1.3 actif, schéma PostgreSQL validé. Sept tables avec schémas et effectifs identiques avant et après migration. Lecture et écriture Parquet temporaire testées via Beeline.
- Extension HDFS vérifiée sans remplacement du NameNode sur cluster isolé.
- Réserves : dépôt public à la demande du propriétaire, disque hôte sous 50 Go libres, Python Spark 3.7.7, historique incomplet pour le taux de disponibilité. Le partage privé et la validation L1 ne sont pas démontrés. Le déploiement local utilise des ACL HDFS et un compte technique root, sans preuve d’authentification individuelle de Hive.
