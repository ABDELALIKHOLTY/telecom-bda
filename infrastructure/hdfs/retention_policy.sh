#!/bin/bash
# Politique de retention HDFS : Chaud (0-30j, rep=2) -> Tiede (31-90j, rep=2) -> Froid (>90j, rep=2)
# Conformite Cahier des Charges §2.3 (BF2)
set -eo pipefail
ROOT=/data
if [[ -n "${AUDIT_RUN:-}" ]]; then
  [[ "$AUDIT_RUN" =~ ^s1-[0-9]{14}$ ]] || exit 2
  ROOT="/tmp/$AUDIT_RUN/retention"
fi

WARM_DAYS=${1:-30}
COLD_DAYS=${2:-90}
NOW_EPOCH=$(date +%s)

echo "Politique active : Chaud <= ${WARM_DAYS}j (rep=2) | Tiede <= ${COLD_DAYS}j (rep=2) | Froid > ${COLD_DAYS}j (rep=2)"

# 1. Chaud -> Tiede
raw_dirs=$(hdfs dfs -ls -d ${ROOT}/raw/cdr/year=*/month=*/day=* 2>/dev/null | awk '{print $NF}' || true)
for dir in $raw_dirs; do
  y=$(echo "$dir" | sed -n 's/.*year=\([0-9]*\).*/\1/p')
  m=$(echo "$dir" | sed -n 's/.*month=\([0-9]*\).*/\1/p')
  d=$(echo "$dir" | sed -n 's/.*day=\([0-9]*\).*/\1/p')
  [ -z "$y" ] || [ -z "$m" ] || [ -z "$d" ] && continue

  part_epoch=$(date -d "${y}-${m}-${d}" +%s 2>/dev/null || continue)
  age_days=$(( (NOW_EPOCH - part_epoch) / 86400 ))

  if [ "$age_days" -gt "$WARM_DAYS" ]; then
    target="${ROOT}/archive/warm/year=${y}/month=${m}"
    hdfs dfs -mkdir -p "$target"
    hdfs dfs -setrep 2 "$dir"
    hdfs dfs -mv "$dir" "$target/"
    echo "[WARM] Partition ${y}-${m}-${d} (${age_days}j) deplacee vers $target"
  fi
done

# 2. Tiede -> Froid (passage en replication=2)
warm_dirs=$(hdfs dfs -ls -d ${ROOT}/archive/warm/year=*/month=*/day=* 2>/dev/null | awk '{print $NF}' || true)
for dir in $warm_dirs; do
  y=$(echo "$dir" | sed -n 's/.*year=\([0-9]*\).*/\1/p')
  m=$(echo "$dir" | sed -n 's/.*month=\([0-9]*\).*/\1/p')
  d=$(echo "$dir" | sed -n 's/.*day=\([0-9]*\).*/\1/p')
  [ -z "$y" ] || [ -z "$m" ] || [ -z "$d" ] && continue

  part_epoch=$(date -d "${y}-${m}-${d}" +%s 2>/dev/null || continue)
  age_days=$(( (NOW_EPOCH - part_epoch) / 86400 ))

  if [ "$age_days" -gt "$COLD_DAYS" ]; then
    target="${ROOT}/archive/cold/year=${y}/month=${m}"
    hdfs dfs -mkdir -p "$target"
    hdfs dfs -setrep 2 "$dir"
    hdfs dfs -mv "$dir" "$target/"
    echo "[COLD] Partition ${y}-${m}-${d} (${age_days}j) archivee avec replication=2"
  fi
done

echo "Verification de la politique de retention terminee."
