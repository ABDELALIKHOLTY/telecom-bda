# TelecomBDA — Plateforme Big Data End-to-End

Plateforme Big Data distribuée pour l'ingestion, le stockage, la validation qualité et l'analyse de Call Detail Records (CDR) télécom selon une architecture Lambda conteneurisée.

## Stack Technique (Sprint 1)

| Couche | Technologies | Rôle |
| :--- | :--- | :--- |
| **Ingestion temps réel** | Apache Kafka, Zookeeper, Python (`kafka-python`, `Faker`) | 3 brokers, 3 partitions par topic, 3 répliques. Simulateur CDR vers `cdr-events` et `billing-events` |
| **Stockage distribué** | Hadoop HDFS (1 NameNode, 2 DataNodes) | Stockage Parquet partitionné, réplication = 2, ACL HDFS, rétention chaud/tiède/froid |
| **Calcul & Ressources** | Apache Spark 3.5.5 (Master/Worker), YARN (RM/NM) | Ingestion Kafka → HDFS avec contrôle qualité (§5.2) et quarantaine |
| **Entrepôt & Métadonnées** | Apache Hive (HiveServer2, Metastore, PostgreSQL) | Exposition SQL sur les données HDFS |
| **Qualité & Audit** | `pytest`, `pytest-cov`, `flake8`, Bash | Couverture >= 70 % (86 % sur les trois modules S1), PEP8 strict, audit A → Z |

## Livraison du Sprint 1

[Consulter le dossier de remise et les réserves du CDC](docs/README.md)

Lancer `python scripts/check_cdc_s1.py` pour contrôler les versions déployées, le disque, les répliques Kafka et le suivi de disponibilité. Le code de sortie 1 signale un écart et 2 des preuves incomplètes. Le succès de l’audit fonctionnel ne suffit pas à certifier le CDC.

- [Architecture L2 corrigée et preuves](docs/L2_Sprint1.pdf) · [Source Draw.io](docs/L2_Sprint1.drawio)
- [Guide de déploiement et exigences du CDC](docs/notes-infra.md)
- [Captures HDFS](docs/captures/hdfs.png) · [Spark](docs/captures/spark.png) · [YARN](docs/captures/yarn.png)

## Architecture & Arborescence

* **Cible Lambda élargie, y compris extensions optionnelles hors Sprint 1** [`docs/captures/architecture-lambda.png`](docs/captures/architecture-lambda.png)
* **Conception UML complète (5 diagrammes) :** [`docs/sprint1-uml.md`](docs/sprint1-uml.md)

```text
telecom-bda/
├── docker-compose.yml               # 14 services S1, suivi et extensions (21 déclarés) (persistance Kafka/ZK/HDFS)
├── hadoop.env                       # Configuration Hadoop (dfs.replication=2, ACL activées)
├── requirements.txt                 # Dépendances Python du projet
├── pytest.ini / .flake8             # Configuration des tests et du linting PEP8
├── data/uci/                        # Données locales et partitions UCI
├── models/                          # Forêt Spark UCI incluse, autres modèles locaux
├── logs/                            # Journaux locaux par sprint
├── reports/                         # Bilans, mesures et suivi de disponibilité
├── docs/
│   ├── README.md                    # Index des livrables S1 à S3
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
└── tests/                           # Suite de tests unitaires pytest (30 tests ciblés S1)
```

## Démarrage rapide du Sprint 1

Sous Windows, suivre le [guide PowerShell](docs/notes-infra.md). Sous Bash, créer le fichier local `.env` depuis `.env.example` s’il manque et renseigner les valeurs avant de continuer. Réserver l’initialisation HDFS à une installation neuve. Le test de cinq secondes écrit sur les topics métier.

### 1. Lancer le cluster et l'environnement Python
```bash
# Définir HIVE3_PASSWORD dans .env avant de démarrer.
docker compose up -d --wait hive-metastore-postgresql
# Uniquement sur une base metastore neuve et vide :
# docker compose run --rm --no-deps hive-metastore schema -initSchema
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
# Générer 5 secondes de trafic (850 CDR visés, sans mesure sur une minute)
python producers/cdr_producer.py --duration 5

# Ingérer et filtrer les CDR vers /data/raw/cdr et /data/rejected/cdr
docker exec -it spark-master /spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-jobs/batch/job_cdr_ingestion.py --once
```

## Vérification, Qualité & Interfaces Web

### Audit et tests

Sous PowerShell, lancer `./scripts/audit_sprint1.ps1`. Le script Bash historique applique la rétention et peut déplacer des partitions.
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

* **Hive 3.1.3** — Catalogue PostgreSQL 13, tables sur HDFS et client Spark 3.5.5. Voir le [guide Hive](docs/notes-infra.md#hive-313).
* **Kafka 3.3** — Trois brokers sur les ports locaux 29092 à 29094, trois partitions et trois répliques par topic métier, deux répliques synchronisées nécessaires et producteurs Python idempotents avec `acks=all`. [Exploitation et migration Hive](docs/notes-infra.md#exploitation).
* **Schéma Parquet `/data/raw/cdr` & alignement Sprint 2 (`call_timestamp`) :** En plus des 9 champs CDR du CDC (§4.1) et des colonnes de partitionnement (`year`, `month`, `day`), `job_cdr_ingestion.py` conserve la colonne parsée `call_timestamp` (`TIMESTAMP`) dans les fichiers Parquet. La table externe Hive `cdr_raw` déclare cette colonne dans le DDL.

## Sprint 2 — Traitement batch

Le [rapport de validation](reports/sprint2-validation.md) détaille les cinq jobs, les trois DAGs Airflow, le chronométrage et les tests de bout en bout avec le producteur du Sprint 1.

## Sprint 3 — Streaming et MLlib

[Validation et reproduction](reports/sprint3-validation.md) · [Rapport L6](docs/L6_Sprint3.pdf) · [Notebook](notebooks/churn_prediction_mllib.ipynb)


### Streaming v3 et Spark 3.5.5

Le [guide de migration et de mesure](reports/streaming-v3.md) décrit le service optionnel, les fenêtres glissantes, les checkpoints et les limites du démarrage à froid.

[Scoring Airflow du Sprint 3 et comparaison IBM / Iranian Churn](reports/sprint3-validation.md)
