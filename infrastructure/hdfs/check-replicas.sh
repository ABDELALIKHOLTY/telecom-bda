#!/bin/bash
set -eo pipefail
[[ "$1" =~ ^s1-[0-9]{14}$ ]] || exit 2
file=$(hdfs dfs -find "/tmp/$1/retention/archive/cold" -name sample)
[[ -n "$file" ]]
url="http://namenode:9870/webhdfs/v1$file?op=OPEN&user.name=root"
target=$(curl -fsS -o /dev/null -w '%{redirect_url}' "$url")
[[ "$target" == http://*:9864/* ]]
for node in datanode datanode2; do
  [[ "$(curl -fsS "http://$node:9864/${target#*:9864/}")" == audit ]]
  echo "PASS direct replica read $node"
done
