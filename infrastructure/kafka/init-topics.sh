#!/bin/bash
set -euo pipefail
cluster=kafka:9092,kafka2:9092,kafka3:9092
for topic in cdr-events network-alerts billing-events; do
  kafka-topics --bootstrap-server "$cluster" --create --if-not-exists \
    --topic "$topic" --partitions 3 --replication-factor 3 \
    --config min.insync.replicas=2
  state=$(kafka-topics --bootstrap-server "$cluster" --describe --topic "$topic")
  echo "$state"
  grep -q 'PartitionCount: 3.*ReplicationFactor: 3' <<<"$state" || {
    echo "Migration requise pour $topic" >&2
    exit 1
  }
done
