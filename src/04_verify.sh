#!/bin/sh
# Step 4 - independent verification.
# Downloads the raw files (bronze) and the gold CSV from S3 into a temp folder,
# then runs src/04_verify.py on them (Python standard library only).
# Run from the root of the repo, in the Onyxia vscode terminal.
set -eu

BUCKET="${BUCKET:-$KUBERNETES_NAMESPACE}"
PREFIX="${PREFIX:-bigdata_project}"
TMP="$(mktemp -d)"

echo "verify: $(date -u +%Y-%m-%dT%H:%M:%SZ) namespace=$KUBERNETES_NAMESPACE bucket=$BUCKET"
aws s3 sync --only-show-errors "s3://$BUCKET/$PREFIX/bronze/openfootball/" "$TMP/bronze/"
aws s3 sync --only-show-errors --exclude '*' --include '*.csv' "s3://$BUCKET/$PREFIX/gold/" "$TMP/gold/"

# keep the exit code of python (1 = a check failed) to return it at the end
status=0
python3 src/04_verify.py --bronze "$TMP/bronze" --gold "$TMP/gold" > "$TMP/verification.txt" 2>&1 || status=$?
cat "$TMP/verification.txt"

# the report of the checks is also stored on S3 next to the gold layer
aws s3 cp --only-show-errors "$TMP/verification.txt" "s3://$BUCKET/$PREFIX/gold/_verification/verification.txt"
rm -rf "$TMP"
exit $status
