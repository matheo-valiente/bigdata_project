# Big Data project - Home advantage and Covid closed doors

**Authors:** VALIENTE Mathéo, TEAMMATE Firstname

**Prerequisites:** an Onyxia `vscode-pyspark` service (`kubectl`, `aws` CLI) in namespace `user-<username>`, the S3
profile `default` set from Onyxia (Mon compte > Connexion au stockage), rights to create Jobs, ConfigMaps and Secrets.

**Dataset:** openfootball/football.json, 5 big European leagues (en.1, de.1, es.1, it.1, fr.1), seasons 2017-18 to
2023-24 · URL: https://github.com/openfootball/football.json (commit `e6744429`) · License: CC0 1.0 ·
Downloaded: 2026-11-29 · Size: 35 JSON files, 3 805 656 bytes (3.8 MB), 12 708 matches.

**Problem statement:** did playing behind closed doors during Covid (June 2020 to May 2021) remove the home advantage
in the 5 big European leagues? We compare the home win rate and the home/away points per match before, during and
after that period.

**S3 paths** (bucket `user-<username>`, ours `user-m-valiente-ece`):
raw `bigdata_project/bronze/openfootball/season=<season>/<league>.json` + `_manifest.csv` ·
processed `bigdata_project/silver/`, `bigdata_project/gold/` (to come).

## Reproduction

```bash
git clone https://github.com/matheo-valiente/bigdata_project.git && cd bigdata_project
# 1. ingestion (Kubernetes Job)
sh src/00_k8s_setup.sh                    # configmaps + secret with the current S3 keys
kubectl apply -f k8s/job-ingest.yaml && kubectl wait --for=condition=complete job/ingest-bronze --timeout=300s
kubectl logs job/ingest-bronze            # ends with "35 files, 3805656 bytes"
# 2. silver, 3. gold, 4. verification: to come
```

**Restart:** each step can be rerun, it overwrites the same S3 keys (job: `kubectl delete job ingest-bronze` then
apply again). `ExpiredToken`: paste the Onyxia S3 script again and rerun `src/00_k8s_setup.sh`. `failed quota`:
stop other services of the namespace.
