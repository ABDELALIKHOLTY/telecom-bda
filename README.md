# TelecomBDA - Plateforme Big Data End-to-End

Projet de Big Data - Filière ILSI 5A - ENSAM Meknès (2026/2027)
Encadrant : Pr. S. Amri

## 📋 Description du Projet
Conception et réalisation d'une plateforme de traitement de données massives pour un opérateur télécom fictif (TelecomMa). La plateforme repose sur une **Architecture Lambda** (traitement Batch et Streaming en temps réel) et est entièrement conteneurisée via Docker.

## 🛠️ Stack Technique (Sprint 1)
L'infrastructure actuelle déploie les services suivants :
- **Stockage distribué** : Apache Hadoop HDFS 3.2.1 (NameNode, DataNode)
- **Gestion des ressources** : Apache Hadoop YARN (ResourceManager, NodeManager)
- **Ingestion temps réel** : Apache Kafka 7.3.0 + Zookeeper
- **Traitement distribué** : Apache Spark 3.0.0 (Master, Worker)
- **Conteneurisation** : Docker & Docker Compose

## 📂 Arborescence du Projet
```text
telecom-bda/
├── docker-compose.yml       # Définition du cluster Docker
├── hadoop.env               # Configuration Hadoop (ex: réplication HDFS=2)
├── docs/                    # Documentation (architecture, captures)
├── infrastructure/          # Scripts d'initialisation (Kafka, Hive, HDFS)
├── producers/               # Simulateur CDR (Python)
├── spark-jobs/              # Jobs Spark (batch, streaming, ml)
├── sql/                     # Requêtes HiveQL
└── tests/                   # Tests unitaires et d'intégration
