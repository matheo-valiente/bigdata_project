#!/bin/sh
# Creates (or recreates) the k8s objects used by the jobs:
#  - configmap ingest-script : the ingestion script (step 1)
#  - configmap gold-script   : the DuckDB script and its SQL (step 3)
#  - configmap s3-config     : S3 endpoint, region, bucket
#  - secret s3-credentials   : current Onyxia S3 keys (they expire, rerun this script then)
# Run from the root of the repo, in the Onyxia vscode terminal.
set -eu

BUCKET="${BUCKET:-$KUBERNETES_NAMESPACE}"
S3_ENDPOINT_URL=$(aws configure get endpoint_url --profile default || echo "https://$AWS_S3_ENDPOINT")
REGION=$(aws configure get region --profile default)

kubectl delete configmap ingest-script gold-script s3-config --ignore-not-found
kubectl delete secret s3-credentials --ignore-not-found

kubectl create configmap ingest-script --from-file=src/01_ingest.sh
kubectl create configmap gold-script --from-file=src/03_gold.py --from-file=src/03_gold.sql
kubectl create configmap s3-config \
  --from-literal=AWS_ENDPOINT_URL="$S3_ENDPOINT_URL" \
  --from-literal=AWS_DEFAULT_REGION="$REGION" \
  --from-literal=BUCKET="$BUCKET"

# never print the keys, they only go through a temp file
aws configure export-credentials --profile default --format env-no-export \
  | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > s3.env
kubectl create secret generic s3-credentials --from-env-file=s3.env
rm s3.env

kubectl get configmap ingest-script gold-script s3-config
kubectl get secret s3-credentials
