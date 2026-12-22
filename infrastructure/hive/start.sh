#!/bin/bash
set -eu
export HIVE_CONF_DIR=/opt/hive/conf
export HADOOP_CONF_DIR=$HIVE_CONF_DIR
export HADOOP_CLIENT_OPTS="-Xmx768m -Dfs.defaultFS=hdfs://namenode:9000"
if [ "$1" = hiveserver2 ]; then
  export HADOOP_CLASSPATH="$HADOOP_HOME/share/hadoop/mapreduce/*:$TEZ_HOME/*:$TEZ_HOME/lib/*:${HADOOP_CLASSPATH:-}"
  export HADOOP_CLIENT_OPTS="$HADOOP_CLIENT_OPTS -Dhive.metastore.uris=thrift://hive3-thrift:9083 -Dhive.execution.engine=mr -Dmapreduce.framework.name=local -Dhive.server2.enable.doAs=false"
else
  export HADOOP_CLIENT_OPTS="$HADOOP_CLIENT_OPTS -Djavax.jdo.option.ConnectionDriverName=org.postgresql.Driver -Djavax.jdo.option.ConnectionURL=jdbc:postgresql://${HIVE3_DB:-hive3-db}:5432/metastore -Djavax.jdo.option.ConnectionUserName=hive -Djavax.jdo.option.ConnectionPassword=$HIVE3_PASSWORD"
  if [ "$1" = schema ]; then
    shift
    exec /opt/hive/bin/schematool -dbType postgres "$@"
  fi
fi
exec /opt/hive/bin/hive --skiphadoopversion --skiphbasecp --service "$1"
