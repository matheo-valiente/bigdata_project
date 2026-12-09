#!/bin/sh
# Step 2 - launches the Spark job bronze -> silver in the vscode-pyspark service.
# Spark runs in local[*] mode (driver + executors in the pod of the service), as in
# the Spark labs of the course. Prints the namespace and the time for the evidence.
set -eu

BUCKET="${BUCKET:-$KUBERNETES_NAMESPACE}"
SILVER="s3://$BUCKET/bigdata_project/silver"

echo "silver: $(date -u +%Y-%m-%dT%H:%M:%SZ) namespace=$KUBERNETES_NAMESPACE"
spark-submit --master 'local[*]' --driver-memory 1g src/02_silver_spark.py "$@"

# what was written, and the quality report (Spark names the file part-0000-....csv)
aws s3 ls "$SILVER/" --recursive --summarize | tail -3
QUALITY=$(aws s3 ls "$SILVER/_quality/" | awk '/\.csv$/ {print $4}')
aws s3 cp "$SILVER/_quality/$QUALITY" -
