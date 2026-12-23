# Sprint 1 · Déploiement et contrôle des livrables

## Dossier à présenter

| CDC | Échéance | Élément à montrer | État local |
|---|---|---|---|
| L1 · 5 % | Semaine 1 | Cahier des charges validé en PDF | Fichier local cdc.pdf. Validation par l’encadrant à confirmer. |
| L2 · 10 % | Semaine 2 | [PDF](L2_Sprint1.pdf) et [Draw.io](L2_Sprint1.drawio) avec schéma Lambda et UML | Les quatre premiers onglets couvrent le flux, le déploiement, les acteurs et la qualité du Sprint 1. Les sept vues suivantes présentent la cible élargie. |
| L3 · 15 % | Semaine 4 | [Compose](../docker-compose.yml), [README](../README.md), code et guide sur GitHub privé | Le dépôt est public. La consigne de confidentialité §6.2 reste ouverte. Les journaux et secrets restent locaux. |
| §6.2 | Transverse | Tests, couverture par module ≥ 70 %, conventions Python et documentation | 30 tests S1. Producteur CDR 94 %, alertes 91 %, ingestion 78 %. |

Le [rapport du dernier audit](../reports/sprint1-validation.md) donne les résultats des tests et les réserves du CDC. Les captures [NameNode](captures/hdfs.png), [Spark](captures/spark.png) et [YARN](captures/yarn.png) documentent le cluster. Le §8 ne demande pas un nombre de captures pour L3. Les captures des tableaux de bord relèvent de L7.

## Installation neuve sous Windows

Prérequis utilisés le 22 décembre 2026 : Docker Desktop avec conteneurs Linux, Compose, PowerShell et Python 3.13. Docker voit 4 processeurs et environ 15,6 Gio de mémoire. Exécuter depuis la racine du dépôt. Prévoir un accès aux registres Docker, à PyPI et aux dépendances Spark.

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

Renseigner les paramètres locaux de PostgreSQL, Airflow et Jupyter dans `.env`, notamment une clé Fernet valide. Garder les secrets hors de Git. Pour le seul socle S1, Compose démarre aussi les dépendances des services nommés.

```powershell
# Utiliser une valeur hexadécimale aléatoire pour HIVE3_PASSWORD dans .env.
docker compose config --quiet
docker compose up -d --wait hive-metastore-postgresql
# Sur une base NEUVE et VIDE uniquement, initialiser le schéma avant le premier lancement.
# docker compose run --rm --no-deps hive-metastore schema -initSchema
docker compose up -d --build namenode datanode datanode2 resourcemanager nodemanager zookeeper kafka kafka2 kafka3 monitoring spark-master spark-worker hive-metastore-postgresql hive-metastore hive-server
docker compose ps
docker exec namenode hdfs dfsadmin -report
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list
```

Attendre deux DataNodes actifs et trois brokers actifs. Sur une installation neuve uniquement, initialiser les répertoires et les topics. Le script HDFS supprime la partition year=__HIVE_DEFAULT_PARTITION__ si elle existe et applique des ACL. Après recréation du NameNode avec volumes conservés, rétablir uniquement les comptes avec `docker exec namenode bash /opt/scripts/roles.sh`.

```powershell
docker exec namenode bash /opt/scripts/init-dirs.sh
docker exec kafka bash /opt/scripts/init-topics.sh
```

## Démonstration

1. Ouvrir [NameNode](http://localhost:9870/dfshealth.html#tab-datanode), [YARN](http://localhost:8088/cluster/nodes) et [Spark](http://localhost:8080). Le calcul Spark utilise le mode Standalone.
2. Afficher les trois topics et les fichiers partitionnés avec `docker exec namenode hdfs dfs -ls -R /data/raw/cdr`. Sur un cluster neuf, générer et ingérer un premier lot selon le README avant l’audit.
3. Lancer les contrôles ci-dessous. Le premier audit crée deux topics et des chemins HDFS isolés, puis écrit sous reports/. Le second crée un cluster temporaire et arrête un seul de ses DataNodes. Il supprime ensuite les volumes du cluster temporaire.
4. Présenter le débit mesuré, le bilan validés/rejets et les pourcentages par colonne. Les cinq minutes de charge constituent un choix de validation du débit. Le seuil de cinq minutes pour un million de CDR concerne le batch du Sprint 2.

```powershell
python -m pytest -q tests/test_cdr_producer.py tests/test_network_alert_producer.py tests/test_job_cdr_ingestion.py --cov=producers --cov=job_cdr_ingestion --cov-report=term-missing
.\scripts\audit_sprint1.ps1
.\scripts\sprint1-failure.ps1
```

## Limites

Hive 3.1.3 est déployé. Python hôte 3.13.5, Python des conteneurs Spark 3.10.22 (Spark 3.5.5). Le disque C: présente moins de 50 Go libres (§6.1). La réplication 2 protège les blocs HDFS. Trois brokers répliquent les trois topics métier. ZooKeeper, le NameNode et l’hôte Docker restent uniques. Le test de panne a réussi par IP après un échec de résolution par nom. Les journaux locaux ne sont pas publiés automatiquement.

## Exploitation

Le socle comprend 14 services, auxquels s’ajoutent le suivi, Jupyter, les quatre services Airflow et le profil streaming optionnel. Au total, Compose déclare 21 services dont airflow-init à exécution unique. Un seul hôte simule la panne d’un processus. Un arrêt de cet hôte affecte toutes les répliques.

### Kafka

Les clients Windows utilisent 127.0.0.1 sur 29092, 29093 et 29094. Les conteneurs utilisent kafka, kafka2 et kafka3 sur le port 9092. Les topics cdr-events, billing-events et network-alerts ont chacun trois partitions, trois copies et min.insync.replicas=2. Les producteurs Python demandent acks=all et l’idempotence. Le passage à trois partitions garantit l’ordre par partition uniquement.

Pour une installation existante à un broker, vérifier les offsets et conserver les volumes. Ajouter kafka2 et kafka3 avant de recréer kafka. Utiliser kafka-reassign-partitions avec une affectation explicite sur les trois brokers pour chaque partition existante, y compris __consumer_offsets. Vérifier la fin de la réaffectation et les ISR avant de modifier le premier broker. Augmenter ensuite les partitions métier à trois et comparer les anciens offsets. Le script d’initialisation refuse une configuration existante incompatible.

```powershell
docker exec kafka kafka-topics --bootstrap-server kafka:9092 --describe --topic 'cdr-events|billing-events|network-alerts'
docker exec kafka kafka-topics --bootstrap-server kafka:9092 --describe --under-replicated-partitions
python scripts/kafka_failure.py --stop-kafka3
```

Le test interrompt réellement kafka3, puis le redémarre dans un bloc finally. Il faut le lancer en dehors des autres traitements. Il écrit 100 messages avant l’arrêt, 100 pendant et 100 après. Il vérifie la lecture ordonnée, les offsets et la resynchronisation des trois répliques. Si le processus de test est interrompu brutalement, exécuter `docker compose start kafka3`.

Le journal local de panne `logs/sprint1/kafka-failure.log` confirme les 300 messages en ordre sans perte, dont 100 écrits pendant la panne. L’audit de charge s1-20261222141014 a confirmé 51 000 CDR en 300,015 s et 51 000 identifiants distincts à la relecture.

### Disponibilité

Le service monitoring sonde toutes les minutes le nombre de DataNodes, les nœuds YARN, les workers Spark et les ports HiveServer2 et Kafka. Lire `reports/monitoring/uptime.csv`. La colonne all_up vaut 1 si toutes les sondes passent. Une panne de broker fait baisser cet indicateur même si Kafka reste utilisable. Un port ouvert ne garantit pas le succès d’une requête métier.

```powershell
$rows = Import-Csv reports/monitoring/uptime.csv
$rows | Select-Object -Last 5
100 * ($rows | Measure-Object -Property all_up -Average).Average
```

Le pourcentage ne couvre que les échantillons observés. Les périodes sans mesure doivent être signalées séparément. Pour certifier > 99 % sur toute la durée du projet, prévoir une sonde externe à Docker et une période de référence complète.


### Hive 3.1.3

Le 22 décembre 2026, le catalogue PostgreSQL de Hive 2.3.2 a été sauvegardé puis restauré dans un volume PostgreSQL 13 distinct. SchemaTool a migré le schéma 2.3.0 vers 3.1.0 et la validation a réussi. Le serveur Hive est en 3.1.3. Le port JDBC 10000 et le port Thrift 9083 restent accessibles localement. Le réseau interne telecom-bda-hive3 fournit un nom DNS compatible avec le client Thrift. Les chemins non qualifiés utilisent hdfs://namenode:9000. Hive exécute ses tâches MapReduce en mode local. Spark reste en mode Standalone.

Les sept schémas et effectifs relus par Spark coïncident avec ceux du catalogue précédent. Beeline a relu 10 225 CDR et vérifié la somme 17 dans une table Parquet temporaire. Le client Spark lit 7 044 lignes dans client_profile contre 7 043 clients attendus. Contrôler la prise en compte de l’en-tête CSV lors de la validation du Sprint 2.

Le fichier local .env contient HIVE3_PASSWORD. Conserver sa valeur avec le volume hive3_pg_data. Pour une installation neuve, créer le secret puis exécuter la commande d’initialisation commentée ci-dessus. Ne pas lancer -initSchema sur un catalogue existant. Pour contrôler le catalogue actif :

```powershell
docker compose exec -T hive-metastore bash /start.sh schema -validate
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -e 'set fs.defaultFS; show databases;'
```

Le volume historique telecom-bda_hive_pg_data, l’archive ../telecom-bda-local/sauvegardes/s1-hive-backup.dump et la configuration ../telecom-bda-local/sauvegardes/pre-hive3.yml sont conservés localement. En cas de retour arrière, suspendre les écritures, sauvegarder le catalogue récent et comparer les changements depuis la migration avant de réactiver les trois anciens services avec leur ancien volume. Les deux générations utilisent les mêmes données HDFS. Ne pas activer deux catalogues en écriture simultanément.

### Preuves complémentaires du Sprint 1

Le test isolé scripts/sprint1-failure.ps1 a vérifié la lecture pendant la panne, le retour à deux copies puis l’ajout à chaud d’un troisième DataNode avec trois répliques. Le cluster principal conserve deux DataNodes. Les résultats figurent dans logs/sprint1/sprint1-scale.log. La mesure de disponibilité commence le 22 décembre. Les interruptions de collecte interdisent de certifier un taux supérieur à 99 % sur toute la période.
