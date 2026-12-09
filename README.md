# TelecomBDA — Plateforme Big Data End-to-End

Plateforme Big Data distribuée pour l'ingestion, le stockage, la validation qualité et l'analyse de Call Detail Records (CDR) télécom selon une architecture Lambda conteneurisée .

## Stack Technique (Sprint 1)

| Couche | Technologies | Rôle |
| :--- | :--- | :--- |
| **Ingestion temps réel** | Apache Kafka, Zookeeper, Python (`kafka-python`, `Faker`) | Simulateur CDR (10 200 msg/min) vers `cdr-events` et `billing-events` |
| **Stockage distribué** | Hadoop HDFS (1 NameNode, 2 DataNodes) | Stockage Parquet partitionné, réplication = 2, ACL HDFS, rétention chaud/tiède/froid |
| **Calcul & Ressources** | Apache Spark 3.0 (Master/Worker), YARN (RM/NM) | Ingestion Kafka → HDFS avec contrôle qualité (§5.2) et quarantaine |
| **Entrepôt & Métadonnées** | Apache Hive (HiveServer2, Metastore, PostgreSQL) | Exposition SQL sur les données HDFS |
| **Qualité & Audit** | `pytest`, `pytest-cov`, `flake8`, Bash | Couverture >= 70 % (87,56 % atteints), PEP8 strict, audit A → Z |

## Architecture & Arborescence

* **Architecture Lambda :** [`docs/captures/architecture-lambda.png`](docs/captures/architecture-lambda.png)
* **Conception UML complète (5 diagrammes) :** [`docs/sprint1-uml.md`](docs/sprint1-uml.md)

```text
telecom-bda/
├── docker-compose.yml               # Orchestration des 12 services (persistance Kafka/ZK/HDFS)
├── hadoop.env                       # Configuration Hadoop (dfs.replication=2, ACL activées)
├── requirements.txt                 # Dépendances Python du projet
├── pytest.ini / .flake8             # Configuration des tests et du linting PEP8
├── docs/
│   ├── captures/architecture-lambda.png
│   ├── notes-infra.md
│   └── sprint1-uml.md               # Cas d'utilisation, Séquence, Activité, Classes, Déploiement
├── infrastructure/
│   ├── hdfs/init-dirs.sh            # Arborescence HDFS + ACL (eng_user / ana_user)
│   ├── hdfs/retention_policy.sh     # Politique chaud / tiède / froid
│   ├── kafka/init-topics.sh         # Création des 3 topics Kafka
│   └── verify_sprint1.sh            # Script d'audit complet A → Z (40 contrôles)
├── producers/
│   ├── cdr_producer.py              # Simulateur CDR & billing (>= 10 000 msg/min)
│   └── network_alert_producer.py    # Simulateur d'alertes réseau
├── spark-jobs/batch/
│   └── job_cdr_ingestion.py         # Ingestion Kafka → HDFS Parquet + quarantaine
└── tests/                           # Suite de tests unitaires pytest (28 tests)
```

## Démarrage Rapide (Sprint 1)

### 1. Lancer le cluster et l'environnement Python
```bash
docker compose up -d
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 2. Initialiser HDFS (répertoires + ACL) et les topics Kafka
```bash
docker exec namenode bash /opt/scripts/init-dirs.sh
docker exec kafka bash /opt/scripts/init-topics.sh
```

### 3. Exécuter le pipeline de bout en bout (Kafka → Spark → HDFS)
```bash
# Générer 5 secondes de trafic (850 CDR = 10 200 msg/min)
python producers/cdr_producer.py --duration 5

# Ingérer et filtrer les CDR vers /data/raw/cdr et /data/rejected/cdr
docker exec -it spark-master /spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.0.0 \
  /opt/spark-jobs/batch/job_cdr_ingestion.py --once
```

## Vérification, Qualité & Interfaces Web

### Audit complet , tests unitaires et PEP8
```bash
./infrastructure/verify_sprint1.sh
pytest -v --cov=producers --cov=job_cdr_ingestion --cov-report=term-missing --cov-fail-under=70
flake8 producers spark-jobs tests
```

### Interfaces Web du cluster
* **HDFS NameNode :** `http://localhost:9870`
* **YARN ResourceManager :** `http://localhost:8088`
* **Spark Master :** `http://localhost:8080`
* **HiveServer2 :** `http://localhost:10002`

## Choix Techniques & Écarts Maîtrisés (CDC §3.3 & §4.1)

* **Apache Hive 2.3.2 vs CDC §3.3 (`Hive 3.x`) :** `bde2020/hive:2.3.2-postgresql-metastore` a été retenu pour assurer une compatibilité binaire native avec le client Hive intégré à Apache Spark 3.0.0 et le cluster Hadoop 3.2.1 (sans conflit Thrift/Metastore), tout en s'intégrant directement à `hadoop.env`.
* **Apache Kafka (`confluentinc/cp-kafka:7.3.0`) :** Embarque Kafka 3.3 (conforme à Kafka 3.x du CDC §3.3). En environnement mono-broker Docker local, le facteur de réplication des topics est fixé à `1` avec persistance garantie par les volumes nommés (`kafka_data`, `zookeeper_data`, `zookeeper_log`).
* **Schéma Parquet `/data/raw/cdr` & alignement Sprint 2 (`call_timestamp`) :** En plus des 9 champs CDR du CDC (§4.1) et des colonnes de partitionnement (`year`, `month`, `day`), `job_cdr_ingestion.py` conserve la colonne parsée `call_timestamp` (`TIMESTAMP`) dans les fichiers Parquet. Lors de la création de la table externe Hive `cdr_raw` au Sprint 2, cette colonne devra être déclarée dans le DDL pour un alignement exact avec les fichiers Parquet.
