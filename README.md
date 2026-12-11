# Big Data project - Home advantage and Covid closed doors

**Authors:** VALIENTE Mathéo, POLETTE Augustin

**Prerequisites:** an Onyxia `vscode-pyspark` service (image `inseefrlab/onyxia-vscode-pyspark:py3.13.15-spark4.1.1`,
limits `cpu: 2000m`, `memory: 2500Mi`; it provides `spark-submit`, `kubectl`, `aws`, `python3`) in namespace
`user-<username>`, the S3 profile `default` set from Onyxia (Stockage de données > ⚙ > script « AWS CLI / shared profile »), rights to create Jobs,
ConfigMaps and Secrets. Internet access to GitHub, PyPI and the DuckDB extension repository.

**Dataset:** openfootball/football.json, 5 big European leagues (en.1, de.1, es.1, it.1, fr.1), seasons 2017-18 to
2023-24 · URL: https://github.com/openfootball/football.json (commit `e6744429`) · License: CC0 1.0 ·
Downloaded: 2026-11-29 · Size: 35 JSON files, 3 805 656 bytes (3.8 MB), 12 708 matches.

**Problem statement:** did playing behind closed doors during Covid (March 2020 to the end of the 2020-21 season) remove
the home advantage in the 5 big European leagues? We compare the home win rate and the home/away points per match
before, during and after that period, and test if the drop is statistically significant.

**S3 paths** (bucket `user-<username>`, ours `user-m-valiente-ece`, prefix `bigdata_project/`):
raw `bronze/openfootball/season=<season>/<league>.json` + `_manifest.csv` ·
processed `silver/matches/league=<l>/season=<s>/*.parquet`, `silver/rejected/`, `silver/_quality/` ·
`gold/{home_advantage_by_period,home_advantage_by_season,closed_doors_effect}.{parquet,csv}`,
`gold/_verification/verification.txt`, `gold/_benchmark/benchmark.csv`.

## Reproduction

```bash
git clone https://github.com/matheo-valiente/bigdata_project.git && cd bigdata_project
sh src/run_all.sh        # steps 0 to 4 and 6 in a row, or one by one:
sh src/00_k8s_setup.sh   # 0. configmaps (scripts) + secret with the current S3 keys
kubectl apply -f k8s/job-ingest.yaml && kubectl wait --for=condition=complete job/ingest-bronze --timeout=300s
kubectl logs job/ingest-bronze           # 1. bronze, ends with "35 files, 3805656 bytes"
sh src/02_silver.sh                      # 2. Spark: "bronze=12708 silver=12606 rejected=102 duplicates=0"
kubectl apply -f k8s/job-gold.yaml && kubectl wait --for=condition=complete job/gold-duckdb --timeout=600s
kubectl logs job/gold-duckdb             # 3. DuckDB: gold tables + the answer table
sh src/04_verify.sh                      # 4. independent check in plain Python: "7/7 checks passed"
sh src/05_benchmark.sh                   # 5. optional: measures used in the report
python3 src/06_charts.py                 # 6. figures of the report in report/ (pip install matplotlib if missing)
```

**Restart:** every step overwrites the same S3 keys, so it can be rerun alone. Jobs: `kubectl delete job ingest-bronze`
(or `gold-duckdb`) then apply again. `ExpiredToken` / `InvalidAccessKeyId`: Stockage de données > ⚙ > Renouveler les jetons, paste the AWS CLI script in the terminal, then `unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN; eval "$(aws configure export-credentials --profile default --format env)"` and rerun `src/00_k8s_setup.sh`. `failed quota`: stop the other services of the namespace. Local test without S3:
`spark-submit src/02_silver_spark.py --input <dir> --output out/silver`, then
`python src/03_gold.py --silver out/silver --gold out/gold`, `python src/04_verify.py --bronze <dir> --gold out/gold` and `python src/06_charts.py --gold out/gold`.
