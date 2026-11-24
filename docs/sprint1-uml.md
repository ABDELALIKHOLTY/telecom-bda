# Conception UML Complète — Sprint 1 (TelecomBDA)

Ce document regroupe les 5 vues UML correspondant à l'implémentation réelle du Sprint 1 (simulation CDR/Billing/Alertes, ingestion Kafka vers HDFS Parquet, contrôle qualité §5.2, ACL HDFS et cluster Docker 12 conteneurs).

---

## 1. Diagramme de Cas d'Utilisation

```mermaid
flowchart LR
    DE((Data Engineer<br/>eng_user))
    DA((Data Analyst<br/>ana_user))
    ADM((Administrateur<br/>root / supergroup))

    subgraph Plateforme["Système TelecomBDA — Sprint 1"]
        UC1(["Simuler le trafic CDR & Billing<br/>(>= 10 000 msg/min)"])
        UC2(["Simuler les alertes réseau"])
        UC3(["Ingérer Kafka vers HDFS Parquet"])
        UC4(["Valider la qualité des CDR (§5.2)"])
        UC5(["Isoler les anomalies en quarantaine"])
        UC6(["Consulter /data/processed"])
        UC7(["Configurer ACL HDFS & Rétention"])
        UC8(["Auditer la plateforme A à Z"])
    end

    DE --> UC1
    DE --> UC2
    DE --> UC3
    UC3 -. "<<include>>" .-> UC4
    UC4 -. "<<extend>>" .-> UC5
    DA --> UC6
    ADM --> UC7
    ADM --> UC8
```

---

## 2. Diagramme de Séquence (Pipeline Kafka → Spark → HDFS)

```mermaid
sequenceDiagram
    autonumber
    actor DE as Data Engineer
    participant Prod as cdr_producer.py
    participant Kafka as Kafka Broker (9092/29092)
    participant Spark as job_cdr_ingestion.py
    participant NN as HDFS NameNode (9000)
    participant DN as DataNode 1 & DataNode 2

    DE->>Prod: python producers/cdr_producer.py --duration 5
    loop Chaque seconde (170 msg/s = 10 200 msg/min)
        Prod->>Prod: generate_cdr(noise_rate=0.01)
        Prod->>Kafka: send("cdr-events", cdr)
        alt CDR sain et status == SUCCESS
            Prod->>Prod: generate_billing_event(cdr)
            Prod->>Kafka: send("billing-events", billing)
        end
        Prod->>Kafka: flush()
    end

    DE->>Spark: spark-submit job_cdr_ingestion.py --once
    Spark->>Kafka: readStream(topic="cdr-events", earliest)
    Kafka-->>Spark: Micro-batch JSON (850 messages)
    Spark->>Spark: from_json() + to_timestamp() + split_valid_and_rejected()

    Spark->>NN: write Parquet (/data/raw/cdr/year=YYYY/month=MM/day=DD)
    NN->>DN: Répliquer les blocs valides (facteur = 2)
    DN-->>NN: Acquittement réplication 2

    opt Lignes rejetées (> 0)
        Spark->>NN: write Parquet (/data/rejected/cdr)
        NN->>DN: Répliquer les blocs rejetés (facteur = 2)
    end

    Spark->>NN: Mettre à jour checkpoint (/tmp/checkpoints/cdr-ingestion)
    Spark-->>DE: Log "[Batch 0] valides=840 | rejetes=10"
```

---

## 3. Diagramme d'Activité (Contrôle Qualité §5.2 & Routage HDFS)

```mermaid
flowchart TD
    Start((Début)) --> Read["Lire micro-batch depuis Kafka (cdr-events)"]
    Read --> Parse["Parser JSON selon le schéma 9 champs (§4.1)<br/>et convertir call_start en timestamp"]
    Parse --> C1{"Champs obligatoires<br/>non nuls ?"}

    C1 -- Non --> Reject
    C1 -- Oui --> C2{"caller_msisdn & callee_msisdn<br/>conformes ^0[67][0-9]{8}$ ?"}

    C2 -- Non --> Reject
    C2 -- Oui --> C3{"0 <= duration_sec <= 14400<br/>et 0.0 <= data_mb <= 10000.0 ?"}

    C3 -- Non --> Reject
    C3 -- Oui --> C4{"call_type dans VOICE/DATA/SMS<br/>et status dans SUCCESS/FAILED/DROPPED ?"}

    C4 -- Non --> Reject["Router vers rejected_df"]
    C4 -- Oui --> Valid["Router vers valid_df"]

    Valid --> Part["Extraire year=YYYY / month=MM / day=DD"]
    Part --> WriteRaw["Écrire Parquet Snappy (rep=2)<br/>dans /data/raw/cdr/"]
    Reject --> WriteRej["Écrire Parquet Snappy (rep=2)<br/>dans /data/rejected/cdr/"]

    WriteRaw --> Join(( ))
    WriteRej --> Join
    Join --> Ckpt["Enregistrer l'état du checkpoint HDFS<br/>et libérer le cache (unpersist)"]
    Ckpt --> End(((Fin)))
```

---

## 4. Diagramme de Classes (Modèle de Données & Modules Sprint 1)

```mermaid
classDiagram
    class CDRRecord {
        +string call_id
        +string caller_msisdn
        +string callee_msisdn
        +string call_start
        +int duration_sec
        +string cell_id
        +string call_type
        +string status
        +float data_mb
    }

    class BillingEvent {
        +string call_id
        +string caller_msisdn
        +string call_start
        +string call_type
        +float amount_mad
    }

    class NetworkAlert {
        +string alert_id
        +string timestamp
        +string alert_type
        +string cell_id
        +string severity
        +string description
        +float metric_value
    }

    class CDRProducer {
        +string TOPIC_CDR
        +string TOPIC_BILLING
        +int DEFAULT_RATE
        +generate_msisdn() string
        +generate_cdr(inject_noise: bool) CDRRecord
        +generate_billing_event(cdr: CDRRecord) BillingEvent
        +create_producer(bootstrap_servers: string) KafkaProducer
        +parse_args() Namespace
        +main() void
    }

    class NetworkAlertProducer {
        +string TOPIC_NAME
        +tuple ALERT_TYPES
        +tuple SEVERITIES
        +create_producer(bootstrap_servers: string) KafkaProducer
        +generate_alert() NetworkAlert
        +main(max_alerts: int) void
    }

    class CDRIngestionJob {
        +string MSISDN_PATTERN
        +int MAX_DURATION_SEC
        +float MAX_DATA_MB
        +string RAW_OUTPUT_PATH
        +string REJECTED_OUTPUT_PATH
        +is_valid_cdr_record(record: dict) bool
        +get_cdr_schema() StructType
        +split_valid_and_rejected(df: DataFrame) tuple
        +process_batch(batch_df: DataFrame, batch_id: int) void
        +run_ingestion(once: bool) void
    }

    CDRProducer ..> CDRRecord : génère
    CDRProducer ..> BillingEvent : génère
    CDRRecord "1" --> "0..1" BillingEvent : déclenche si SUCCESS
    NetworkAlertProducer ..> NetworkAlert : génère
    CDRIngestionJob ..> CDRRecord : valide & stocke
```

---

## 5. Diagramme de Déploiement (Cluster Docker — 12 Conteneurs)

```mermaid
flowchart TB
    subgraph Host["Hôte Ubuntu (WSL2) — Environnement Python (venv)"]
        P1["producers/cdr_producer.py"]
        P2["producers/network_alert_producer.py"]
        Tests["tests/ (pytest + flake8)"]
        Audit["infrastructure/verify_sprint1.sh"]
    end

    subgraph DockerNet["Réseau Docker — telecom-bda (12 conteneurs)"]
        subgraph Ingestion["Couche Ingestion"]
            ZK["zookeeper (2181)<br/>Vol: zookeeper_data/log"]
            KF["kafka (9092 / 29092)<br/>Vol: kafka_data"]
            ZK <--> KF
        end

        subgraph Compute["Couche Calcul & Ressources"]
            SM["spark-master (7077 / 8080)"]
            SW["spark-worker (8081)"]
            RM["resourcemanager (8088)"]
            NM["nodemanager (8042)"]
            SM <--> SW
            RM <--> NM
        end

        subgraph Storage["Couche Stockage HDFS (rep=2, ACL)"]
            NN["namenode (9000 / 9870)"]
            DN1["datanode (9864)"]
            DN2["datanode2 (9865)"]
            NN <--> DN1
            NN <--> DN2
        end

        subgraph Warehouse["Couche Entrepôt Hive"]
            PG["hive-metastore-postgresql (5432)"]
            HM["hive-metastore (9083)"]
            HS["hive-server (10000 / 10002)"]
            PG <--> HM
            HM <--> HS
        end
    end

    P1 -- "localhost:29092" --> KF
    P2 -- "localhost:29092" --> KF
    KF -- "kafka:9092" --> SM
    SM -- "hdfs://namenode:9000" --> NN
    HS -- "HDFS warehouse" --> NN
    Audit -. "Contrôles 40/40" .-> DockerNet
```
