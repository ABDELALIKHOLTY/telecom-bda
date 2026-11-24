#!/bin/bash
# ==============================================================================
# Audit complet A-Z du Sprint 1 - TelecomBDA (Conforme Cahier des Charges)
# ==============================================================================

GREEN="\033[0;32m"
RED="\033[0;31m"
YELLOW="\033[1;33m"
BLUE="\033[0;34m"
NC="\033[0m"

PASS=0
FAIL=0
TODO=0

ok()   { echo -e "  ${GREEN}[OK]${NC}      $1"; PASS=$((PASS + 1)); }
fail() { echo -e "  ${RED}[KO]${NC}      $1"; FAIL=$((FAIL + 1)); }
todo() { echo -e "  ${YELLOW}[A FAIRE]${NC} $1"; TODO=$((TODO + 1)); }
section() { echo -e "\n${BLUE}=== $1 ===${NC}"; }

echo -e "${BLUE}================================================================${NC}"
echo -e "${BLUE}   AUDIT COMPLET SPRINT 1 - TELECOMBDA (VERIFICATION A -> Z)    ${NC}"
echo -e "${BLUE}================================================================${NC}"

# ------------------------------------------------------------------------------
section "1. GIT & FICHIERS DU PROJET"
# ------------------------------------------------------------------------------
BRANCH=$(git branch --show-current 2>/dev/null)
if [ -n "$BRANCH" ]; then
  ok "Branche Git active : $BRANCH"
else
  fail "Depot Git non detecte dans $(pwd)"
fi

if docker compose config --quiet 2>/dev/null; then
  ok "Syntaxe docker-compose.yml valide"
else
  fail "Erreur de syntaxe dans docker-compose.yml"
fi

for f in hadoop.env infrastructure/hdfs/init-dirs.sh infrastructure/hdfs/retention_policy.sh infrastructure/kafka/init-topics.sh producers/cdr_producer.py; do
  if [ -f "$f" ]; then
    ok "Fichier present : $f"
  else
    fail "Fichier manquant : $f"
  fi
done

# ------------------------------------------------------------------------------
section "2. CLUSTER DOCKER (12 CONTENEURS)"
# ------------------------------------------------------------------------------
CONTAINERS=(
  namenode datanode datanode2
  resourcemanager nodemanager
  hive-metastore-postgresql hive-metastore hive-server
  zookeeper kafka
  spark-master spark-worker
)

UP_COUNT=0
for c in "${CONTAINERS[@]}"; do
  STATUS=$(docker inspect -f '{{.State.Status}}' "$c" 2>/dev/null || echo "missing")
  HEALTH=$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$c" 2>/dev/null || echo "none")
  if [ "$STATUS" = "running" ] && { [ "$HEALTH" = "healthy" ] || [ "$HEALTH" = "none" ]; }; then
    UP_COUNT=$((UP_COUNT + 1))
  else
    fail "Conteneur $c non pret (status=$STATUS, health=$HEALTH)"
  fi
done

if [ "$UP_COUNT" -eq 12 ]; then
  ok "12/12 conteneurs actifs et sains"
fi

# ------------------------------------------------------------------------------
section "3. HDFS : REPLICATION >= 2, ARBORESCENCE, ACL & RETENTION (BF2, §2.4, §4.2)"
# ------------------------------------------------------------------------------
LIVE_DN=$(docker exec namenode hdfs dfsadmin -report 2>/dev/null | grep -oP 'Live datanodes \(\K[0-9]+' || echo 0)
if [ "$LIVE_DN" -ge 2 ]; then
  ok "DataNodes actifs : $LIVE_DN (replication >= 2 possible)"
else
  fail "Nombre de DataNodes actifs insuffisant : $LIVE_DN (attendu >= 2)"
fi

REP_CONF=$(docker exec namenode hdfs getconf -confKey dfs.replication 2>/dev/null)
if [ "$REP_CONF" -ge 2 ] 2>/dev/null; then
  ok "Configuration dfs.replication = $REP_CONF"
else
  fail "Configuration dfs.replication = ${REP_CONF:-inconnue} (attendu >= 2)"
fi

ACL_CONF=$(docker exec namenode hdfs getconf -confKey dfs.namenode.acls.enabled 2>/dev/null)
if [ "$ACL_CONF" = "true" ]; then
  ok "Configuration dfs.namenode.acls.enabled = true"
else
  fail "HDFS ACL non actives dans namenode ($ACL_CONF)"
fi

HDFS_DIRS=(
  /data/raw/cdr
  /data/processed/cdr_aggregated
  /data/ml/churn_dataset
  /data/models
  /data/rejected/cdr
  /data/archive/warm
  /data/archive/cold
  /user/hive/warehouse
)
for d in "${HDFS_DIRS[@]}"; do
  if docker exec namenode hdfs dfs -test -d "$d" 2>/dev/null; then
    ok "Repertoire HDFS present : $d"
  else
    fail "Repertoire HDFS manquant : $d"
  fi
done

if docker exec namenode hdfs dfs -test -d /data/raw/cdr/year=__HIVE_DEFAULT_PARTITION__ 2>/dev/null; then
  fail "Partition corrompue detectee : /data/raw/cdr/year=__HIVE_DEFAULT_PARTITION__"
else
  ok "Aucune partition corrompue (__HIVE_DEFAULT_PARTITION__)"
fi

# Tests fonctionnels ACL
if docker exec namenode bash -c "HADOOP_USER_NAME=ana_user hdfs dfs -touchz /data/raw/.acl_test_deny" 2>&1 | grep -q "Permission denied"; then
  ok "ACL test 1 : ecriture de ana_user dans /data/raw bien refusee"
else
  fail "ACL test 1 : ana_user n'a pas ete bloque en ecriture sur /data/raw"
fi

if docker exec namenode bash -c "HADOOP_USER_NAME=ana_user hdfs dfs -ls /data/processed" >/dev/null 2>&1; then
  ok "ACL test 2 : lecture de ana_user dans /data/processed autorisee"
else
  fail "ACL test 2 : ana_user ne peut pas lire /data/processed"
fi

if docker exec namenode bash -c "HADOOP_USER_NAME=eng_user hdfs dfs -touchz /data/raw/.acl_test_ok && HADOOP_USER_NAME=eng_user hdfs dfs -rm -skipTrash /data/raw/.acl_test_ok" >/dev/null 2>&1; then
  ok "ACL test 3 : ecriture/suppression de eng_user dans /data/raw autorisee"
else
  fail "ACL test 3 : eng_user ne peut pas ecrire dans /data/raw"
fi

if docker exec namenode bash /opt/scripts/retention_policy.sh >/dev/null 2>&1; then
  ok "Script de retention chaud/tiede/froid execute sans erreur"
else
  fail "Echec lors de l'execution de retention_policy.sh"
fi

# ------------------------------------------------------------------------------
section "4. YARN & SPARK"
# ------------------------------------------------------------------------------
if curl -sf http://localhost:8088/ws/v1/cluster/info >/dev/null 2>&1; then
  ok "YARN ResourceManager Web UI / API accessible (port 8088)"
else
  fail "YARN ResourceManager inaccessible sur le port 8088"
fi

YARN_NODES=$(docker exec resourcemanager yarn node -list 2>/dev/null | grep -c "RUNNING" || echo 0)
if [ "$YARN_NODES" -ge 1 ]; then
  ok "YARN NodeManager actif ($YARN_NODES noeud RUNNING)"
else
  fail "Aucun NodeManager RUNNING dans YARN"
fi

SPARK_WORKERS=$(curl -sf http://localhost:8080/json/ 2>/dev/null | grep -oP '"aliveworkers"\s*:\s*\K[0-9]+' || echo 0)
if [ "$SPARK_WORKERS" -ge 1 ]; then
  ok "Spark Master (port 8080) accessible avec $SPARK_WORKERS Worker actif"
else
  fail "Spark Master inaccessible ou aucun Worker connecte"
fi

# ------------------------------------------------------------------------------
section "5. HIVE (METASTORE POSTGRESQL & HIVESERVER2)"
# ------------------------------------------------------------------------------
if docker exec hive-server beeline -u "jdbc:hive2://localhost:10000" --silent=true -e "SHOW DATABASES;" 2>/dev/null | grep -qi "default"; then
  ok "HiveServer2 / Beeline operationnel (port 10000, base default visible)"
else
  fail "Beeline n'arrive pas a se connecter a HiveServer2 (port 10000)"
fi

if curl -sf http://localhost:10002 >/dev/null 2>&1; then
  ok "HiveServer2 Web UI accessible (port 10002)"
else
  fail "HiveServer2 Web UI inaccessible (port 10002)"
fi

# ------------------------------------------------------------------------------
section "6. KAFKA (PERSISTANCE, 3 TOPICS & SIMULATEUR CDR - BF1, §4.1)"
# ------------------------------------------------------------------------------
for vol in telecom-bda_kafka_data telecom-bda_zookeeper_data telecom-bda_zookeeper_log; do
  if docker volume inspect "$vol" >/dev/null 2>&1; then
    ok "Volume persistant Docker present : $vol"
  else
    fail "Volume persistant manquant : $vol"
  fi
done

TOPICS=$(docker exec kafka kafka-topics --list --bootstrap-server kafka:9092 2>/dev/null)
for t in cdr-events billing-events network-alerts; do
  if echo "$TOPICS" | grep -qx "$t"; then
    OFFSETS=$(docker exec kafka kafka-run-class kafka.tools.GetOffsetShell --broker-list kafka:9092 --topic "$t" --time -1 2>/dev/null | awk -F: '{sum+=$3} END {print sum+0}')
    ok "Topic Kafka '$t' present ($OFFSETS messages stockes)"
  else
    fail "Topic Kafka manquant : $t"
  fi
done

PY_BIN="venv/bin/python"
[ ! -x "$PY_BIN" ] && PY_BIN="python3"

if $PY_BIN -c "
import re
from producers.cdr_producer import generate_cdr, generate_billing_event, DEFAULT_RATE
assert DEFAULT_RATE * 60 >= 10000, 'Debit < 10000 msg/min'
cdr = generate_cdr(inject_noise=False)
expected = {'call_id','caller_msisdn','callee_msisdn','call_start','duration_sec','cell_id','call_type','status','data_mb'}
assert set(cdr.keys()) == expected, 'Schema CDR incomplet'
assert re.match(r'^0[67]\d{8}$', cdr['caller_msisdn']), 'MSISDN invalide'
assert re.match(r'^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$', cdr['call_start']), 'Format date invalide'
bill = generate_billing_event(cdr)
assert 'amount_mad' in bill, 'Billing event invalide'
" 2>/dev/null; then
  ok "Simulateur cdr_producer.py conforme (debit >= 10 000/min, 9 champs, MSISDN, date, billing)"
else
  fail "Erreur de validation Python sur producers/cdr_producer.py"
fi

# ------------------------------------------------------------------------------
section "7. RESTE A FINALISER POUR CLOTURER LE SPRINT 1 (§4.3, §5.2, §6.2)"
# ------------------------------------------------------------------------------
if [ -f "spark-jobs/batch/job_cdr_ingestion.py" ]; then
  ok "Fichier spark-jobs/batch/job_cdr_ingestion.py present"
else
  todo "Fichier spark-jobs/batch/job_cdr_ingestion.py a creer ou verifier"
fi

PARQUET_COUNT=$(docker exec namenode hdfs dfs -find /data/raw/cdr -name "*.parquet" 2>/dev/null | wc -l)
if [ "$PARQUET_COUNT" -gt 0 ]; then
  ok "$PARQUET_COUNT fichier(s) Parquet deja present(s) dans /data/raw/cdr"
else
  todo "Aucun fichier Parquet dans /data/raw/cdr (lancer job_cdr_ingestion.py pour valider le flux Kafka -> HDFS)"
fi

TEST_COUNT=$(find . -maxdepth 3 -path "*/tests/test_*.py" -not -path "./venv/*" 2>/dev/null | wc -l)
if [ "$TEST_COUNT" -gt 0 ]; then
  ok "$TEST_COUNT fichier(s) de tests unitaires pytest detecte(s)"
else
  todo "Aucun test unitaire pytest detecte (couverture >= 70% exigee en §6.2)"
fi

if [ -n "$(git status --porcelain)" ]; then
  todo "Modifications locales non commitees dans Git (lancer 'git status')"
else
  ok "Arbre Git propre (toutes les modifications sont commitees)"
fi

# ------------------------------------------------------------------------------
echo -e "\n${BLUE}================================================================${NC}"
echo -e "  BILAN : ${GREEN}${PASS} OK${NC} | ${RED}${FAIL} KO${NC} | ${YELLOW}${TODO} A FAIRE${NC}"
echo -e "${BLUE}================================================================${NC}"

if [ "$FAIL" -gt 0 ]; then
  echo -e "${RED}Action requise : corriger les points [KO] avant de continuer.${NC}"
  exit 1
elif [ "$TODO" -gt 0 ]; then
  echo -e "${YELLOW}Infrastructure Sprint 1 saine ! Reste uniquement les points [A FAIRE] pour cloturer.${NC}"
  exit 0
else
  echo -e "${GREEN}SPRINT 1 VALIDE A 100% DE A A Z !${NC}"
  exit 0
fi
