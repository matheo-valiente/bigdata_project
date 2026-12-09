#!/bin/sh
# Runs the whole pipeline, step by step, from the root of the repo in the Onyxia
# vscode-pyspark terminal. Each step can also be run alone (see README).
# Stops at the first error (set -e). Every step overwrites its outputs, so the
# script can simply be run again after a failure.
set -eu

echo "== 0. k8s objects (configmaps + secret with the current S3 keys)"
sh src/00_k8s_setup.sh

echo "== 1. ingestion -> bronze (Kubernetes Job)"
kubectl delete job ingest-bronze --ignore-not-found
kubectl apply -f k8s/job-ingest.yaml
kubectl wait --for=condition=complete job/ingest-bronze --timeout=300s
kubectl logs job/ingest-bronze | tail -3

echo "== 2. bronze -> silver (Spark)"
sh src/02_silver.sh

echo "== 3. silver -> gold (DuckDB, Kubernetes Job)"
kubectl delete job gold-duckdb --ignore-not-found
kubectl apply -f k8s/job-gold.yaml
kubectl wait --for=condition=complete job/gold-duckdb --timeout=600s
kubectl logs job/gold-duckdb

echo "== 4. independent verification"
sh src/04_verify.sh

echo "== 6. figures of the report (report/*.png)"
python3 -c "import matplotlib" 2>/dev/null || pip install -q matplotlib
python3 src/06_charts.py

echo "== done: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
aws s3 ls "s3://${BUCKET:-$KUBERNETES_NAMESPACE}/bigdata_project/" --recursive --summarize | tail -3
