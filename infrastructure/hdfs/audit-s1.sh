#!/bin/bash
set -eo pipefail
export AUDIT_RUN=$1
[[ "$AUDIT_RUN" =~ ^s1-[0-9]{14}$ ]] || exit 2
base="/tmp/$AUDIT_RUN/retention"
hdfs dfsadmin -report | grep 'Live datanodes (2)'
hdfs fsck /data/raw/cdr -blocks -files -locations > "/tmp/$AUDIT_RUN.fsck"
grep 'is HEALTHY' "/tmp/$AUDIT_RUN.fsck"
grep -q 'parquet' "/tmp/$AUDIT_RUN.fsck"
grep -q 'Live_repl=2' "/tmp/$AUDIT_RUN.fsck"
if grep -Eq 'Live_repl=[01]([^0-9]|$)' "/tmp/$AUDIT_RUN.fsck"; then exit 1; fi
for role in eng_user sci_user ana_user; do
  HADOOP_USER_NAME=$role hdfs dfs -ls /data/raw/cdr >/dev/null
  echo "PASS read $role"
done
HADOOP_USER_NAME=eng_user hdfs dfs -test -w /data/raw/cdr
for role in sci_user ana_user; do
  if HADOOP_USER_NAME=$role hdfs dfs -test -w /data/raw/cdr; then exit 1; fi
done
echo "PASS ACL write"
partition() { date -d "$1 days ago" +year=%Y/month=%m/day=%d; }
hot=$(partition 2)
warm=$(partition 45)
cold=$(partition 100)
hdfs dfs -mkdir -p "$base/raw/cdr/"{"$hot","$warm","$cold"}
for part in "$hot" "$warm" "$cold"; do
  echo "audit" | hdfs dfs -put - "$base/raw/cdr/$part/sample"
done
bash /opt/scripts/retention_policy.sh
for part in "raw/cdr/$hot" "archive/warm/$warm" "archive/cold/$cold"; do
  test "$(hdfs dfs -stat '%r' "$base/$part/sample")" = 2
  echo "PASS $part replication=2"
done
hdfs fsck "$base" | grep 'is HEALTHY'
