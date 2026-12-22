#!/bin/bash
set -e
if [ ! -f /hdfs/name/current/VERSION ]; then
    hdfs namenode -format -nonInteractive
fi
hdfs namenode &
namenode=$!
hdfs datanode &
datanode=$!
trap 'kill "$namenode" "$datanode" 2>/dev/null || true' TERM INT EXIT
wait -n
