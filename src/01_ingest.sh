#!/bin/sh
# Step 1 - ingestion of the raw data (bronze)
# Downloads the openfootball JSON files and copies them as-is to our S3 bucket.
# Launched by k8s/job-ingest.yaml. Can be rerun, files are just overwritten.
#
# env needed: BUCKET + the AWS_* variables (endpoint, region, keys, session token)
set -eu

PREFIX="${PREFIX:-bigdata_project}"
# we fix the commit of openfootball so the data doesn't change between runs
SOURCE_SHA="${SOURCE_SHA:-e6744429ee395bc86f247348c6184bb08d4eb361}"
BASE_URL="https://raw.githubusercontent.com/openfootball/football.json/${SOURCE_SHA}"
SEASONS="2017-18 2018-19 2019-20 2020-21 2021-22 2022-23 2023-24"
LEAGUES="en.1 de.1 es.1 it.1 fr.1"
DEST="s3://${BUCKET}/${PREFIX}/bronze/openfootball"
TMP="$(mktemp -d)"
NOW="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

echo "start: $NOW"
echo "source: $BASE_URL"
echo "dest: $DEST"

# manifest = list of the files with size and hash, to check the raw data later
echo "season,league,file,bytes,sha256,source_url,download_date_utc" > "$TMP/_manifest.csv"
total=0
n=0
for season in $SEASONS; do
  for league in $LEAGUES; do
    url="$BASE_URL/$season/$league.json"
    f="$TMP/${season}_${league}.json"
    curl -fsSL --retry 3 -o "$f" "$url"
    size=$(wc -c < "$f" | tr -d ' ')
    sha=$(sha256sum "$f" | cut -d ' ' -f 1)
    aws s3 cp --only-show-errors "$f" "$DEST/season=$season/$league.json"
    echo "$season,$league,$league.json,$size,$sha,$url,$NOW" >> "$TMP/_manifest.csv"
    total=$((total + size))
    n=$((n + 1))
    echo "ok season=$season/$league.json ($size bytes)"
  done
done
aws s3 cp --only-show-errors "$TMP/_manifest.csv" "$DEST/_manifest.csv"

echo "$n files, $total bytes"
# the project asks for 1 to 5 MB of raw data
if [ "$total" -lt 1000000 ] || [ "$total" -gt 5000000 ]; then
  echo "ERROR: raw data is $total bytes, not between 1 and 5 MB" >&2
  exit 1
fi

aws s3 ls "$DEST/" --recursive --summarize
rm -rf "$TMP"
echo "end: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
