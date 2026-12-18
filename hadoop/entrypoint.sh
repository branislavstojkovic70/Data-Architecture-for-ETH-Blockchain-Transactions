#!/bin/sh
set -e

case "$1" in
  namenode)
    # Format only on first start; the name dir lives in a named volume.
    if [ ! -d /hadoop/dfs/name/current ]; then
      hdfs namenode -format -nonInteractive -clusterId etherflow
    fi
    exec hdfs namenode
    ;;
  datanode)
    exec hdfs datanode
    ;;
  *)
    exec "$@"
    ;;
esac
