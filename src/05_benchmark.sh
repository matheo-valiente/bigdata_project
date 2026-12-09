#!/bin/sh
# Step 5 - measurements for the report (alternatives and 100x scale).
# Downloads bronze and silver from S3, runs src/05_benchmark.py (with the Spark
# timing) and uploads benchmark.csv to gold/_benchmark/.
# Run from the root of the repo, in the Onyxia vscode-pyspark terminal.
set -eu

BUCKET="${BUCKET:-$KUBERNETES_NAMESPACE}"
PREFIX="${PREFIX:-bigdata_project}"
TMP="$(mktemp -d)"

echo "benchmark: $(date -u +%Y-%m-%dT%H:%M:%SZ) namespace=$KUBERNETES_NAMESPACE"
aws s3 sync --only-show-errors "s3://$BUCKET/$PREFIX/bronze/openfootball/" "$TMP/bronze/"
aws s3 sync --only-show-errors "s3://$BUCKET/$PREFIX/silver/matches/" "$TMP/silver/matches/"

python3 -c "import duckdb" 2>/dev/null || pip install --quiet duckdb==2.0.1
python3 src/05_benchmark.py --bronze "$TMP/bronze" --silver "$TMP/silver" --spark --out "$TMP/benchmark.csv"
aws s3 cp --only-show-errors "$TMP/benchmark.csv" "s3://$BUCKET/$PREFIX/gold/_benchmark/benchmark.csv"
rm -rf "$TMP"
