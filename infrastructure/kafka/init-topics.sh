#!/bin/bash

echo "Attente du démarrage de Kafka..."
sleep 10

# 1. Topic pour les CDR (Call Detail Records)
kafka-topics --create --if-not-exists \
  --topic cdr-events \
  --bootstrap-server kafka:9092 \
  --partitions 3 \
  --replication-factor 1

# 2. Topic pour les alertes réseau
kafka-topics --create --if-not-exists \
  --topic network-alerts \
  --bootstrap-server kafka:9092 \
  --partitions 2 \
  --replication-factor 1

# 3. Topic pour la facturation
kafka-topics --create --if-not-exists \
  --topic billing-events \
  --bootstrap-server kafka:9092 \
  --partitions 2 \
  --replication-factor 1

echo "Topics créés avec succès !"
kafka-topics --list --bootstrap-server kafka:9092
