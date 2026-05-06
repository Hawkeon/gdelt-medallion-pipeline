#!/bin/bash

set -euo pipefail

SPARK_WORKLOAD=${1:-master}

echo "SPARK_WORKLOAD: $SPARK_WORKLOAD"

if [ "$SPARK_WORKLOAD" = "master" ]; then
  exec "$SPARK_HOME/bin/spark-class" \
    org.apache.spark.deploy.master.Master \
    --host 0.0.0.0 \
    --port 7077 \
    --webui-port 8080
elif [ "$SPARK_WORKLOAD" = "worker" ]; then
  # Strip trailing spaces from environment variables (Windows cmd adds them)
  export SPARK_WORKER_CORES=$(echo "${SPARK_WORKER_CORES:-1}" | tr -d ' ')
  export SPARK_WORKER_MEMORY=$(echo "${SPARK_WORKER_MEMORY:-1g}" | tr -d ' ')
  exec "$SPARK_HOME/bin/spark-class" \
    org.apache.spark.deploy.worker.Worker \
    spark://spark-master:7077
elif [ "$SPARK_WORKLOAD" = "history" ]; then
  exec "$SPARK_HOME/bin/spark-class" \
    org.apache.spark.deploy.history.HistoryServer
else
  echo "Unknown workload: $SPARK_WORKLOAD" >&2
  exit 1
fi



