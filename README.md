# Big Data project - Home advantage and Covid closed doors

## Authors

- VALIENTE Mathéo
- (teammate)

## Prerequisites

- Onyxia service `vscode-pyspark` (namespace `user-<username>`) with `kubectl`, `aws` CLI and the S3 credentials of the
  Onyxia account (Mon compte > Connexion au stockage, profile `default`)
- Kubernetes rights to create Jobs, ConfigMaps and Secrets in the namespace (`kubectl auth can-i create jobs`)

## Dataset

- Name: openfootball / football.json, match results of the 5 big European leagues (en.1, de.1, es.1, it.1, fr.1),
  seasons 2017-18 to 2023-24 (35 JSON files, 12 708 matches)
- URL: https://github.com/openfootball/football.json (pinned commit `e6744429ee395bc86f247348c6184bb08d4eb361`)
- License: CC0 1.0 (public domain)
- Download date: 2026-11-29
- Size: 3 805 656 bytes (3.8 MB) of raw JSON

## Problem statement

Did playing behind closed doors during Covid (mid-2020 to mid-2021) remove the home advantage in the 5 big European
leagues? We compare home win rate and home/away points per match before, during and after the closed-doors period.

## S3 paths

Bucket: `user-<username>` (ours: `user-m-valiente-ece`)

| Layer | Prefix |
|---|---|
| raw | `bigdata_project/bronze/openfootball/season=<season>/<league>.json` + `_manifest.csv` |
| processed | `bigdata_project/silver/`, `bigdata_project/gold/` (to come) |

## Reproduction

All commands run from the root of the repo in the Onyxia VSCode terminal.

1. Ingestion of the raw data (Kubernetes Job)

```bash
export BUCKET="$KUBERNETES_NAMESPACE"
export S3_ENDPOINT_URL=$(aws configure get endpoint_url --profile default || echo "https://$AWS_S3_ENDPOINT")
kubectl create configmap ingest-script --from-file=src/01_ingest.sh
kubectl create configmap s3-config --from-literal=AWS_ENDPOINT_URL="$S3_ENDPOINT_URL" \
  --from-literal=AWS_DEFAULT_REGION="$(aws configure get region --profile default)" --from-literal=BUCKET="$BUCKET"
aws configure export-credentials --profile default --format env-no-export \
  | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > s3.env
kubectl create secret generic s3-credentials --from-env-file=s3.env && rm s3.env
kubectl apply -f k8s/job-ingest.yaml
kubectl wait --for=condition=complete job/ingest-bronze --timeout=300s
kubectl logs job/ingest-bronze
```

Restart: the script is idempotent (same keys are overwritten). Delete and recreate the job:
`kubectl delete job ingest-bronze && kubectl apply -f k8s/job-ingest.yaml`. If the job fails with `ExpiredToken`,
refresh the Onyxia S3 credentials and recreate the `s3-credentials` secret. If the pod is not created
(`failed quota`), stop other services of the namespace to free CPU/memory.

2. Silver and gold layers: to come
