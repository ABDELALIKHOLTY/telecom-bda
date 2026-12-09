#!/bin/bash
# Initialisation arborescence HDFS (§4.2), retention (BF2) et HDFS ACL (§2.4)
set -e

echo "=== 1. Creation des groupes et comptes de test ==="
groupadd -f data_engineer
groupadd -f data_scientist
groupadd -f data_analyst

id -u eng_user >/dev/null 2>&1 || useradd -M -g data_engineer eng_user
id -u sci_user >/dev/null 2>&1 || useradd -M -g data_scientist sci_user
id -u ana_user >/dev/null 2>&1 || useradd -M -g data_analyst ana_user

hdfs dfsadmin -refreshUserToGroupsMappings

echo "=== 2. Creation de l'arborescence HDFS TelecomBDA ==="
hdfs dfs -mkdir -p /data/raw/cdr
hdfs dfs -mkdir -p /data/processed/cdr_aggregated
hdfs dfs -mkdir -p /data/ml/churn_dataset
hdfs dfs -mkdir -p /data/models
hdfs dfs -mkdir -p /data/rejected/cdr
hdfs dfs -mkdir -p /data/archive/warm
hdfs dfs -mkdir -p /data/archive/cold
hdfs dfs -mkdir -p /tmp/checkpoints/cdr-ingestion
hdfs dfs -mkdir -p /tmp/hadoop-yarn/staging
hdfs dfs -mkdir -p /user/hive/warehouse

echo "=== 3. Nettoyage d'eventuelles partitions corrompues ==="
hdfs dfs -rm -r -f /data/raw/cdr/year=__HIVE_DEFAULT_PARTITION__ || true

echo "=== 4. Permissions de base ==="
hdfs dfs -chmod 755 /data
hdfs dfs -chmod 770 /data/raw /data/raw/cdr /data/processed /data/processed/cdr_aggregated /data/ml /data/ml/churn_dataset /data/models /data/rejected /data/rejected/cdr /data/archive /data/archive/warm /data/archive/cold
hdfs dfs -chmod -R 777 /tmp/checkpoints /tmp/hadoop-yarn /user/hive/warehouse

echo "=== 5. Application des HDFS ACL (1 chemin par commande) ==="
# /data/raw et /data/processed : Engineer (rwx), Scientist (r-x), Analyst (r-x)
for dir in /data/raw /data/processed; do
  hdfs dfs -setfacl -R -m group:data_engineer:rwx,group:data_scientist:r-x,group:data_analyst:r-x "$dir"
done
for dir in /data/raw /data/raw/cdr /data/processed /data/processed/cdr_aggregated; do
  hdfs dfs -setfacl -m default:group:data_engineer:rwx,default:group:data_scientist:r-x,default:group:data_analyst:r-x "$dir"
done

# /data/ml et /data/models : Scientist (rwx)
for dir in /data/ml /data/models; do
  hdfs dfs -setfacl -R -m group:data_scientist:rwx "$dir"
  hdfs dfs -setfacl -m default:group:data_scientist:rwx "$dir"
done

# /data/archive et /data/rejected : Engineer (rwx)
for dir in /data/archive /data/rejected; do
  hdfs dfs -setfacl -R -m group:data_engineer:rwx "$dir"
  hdfs dfs -setfacl -m default:group:data_engineer:rwx "$dir"
done

echo "=== 6. Verification ==="
hdfs dfs -ls /data
hdfs dfs -getfacl /data/raw
hdfs dfs -getfacl /data/ml
