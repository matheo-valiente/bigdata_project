"""Step 3 - silver -> gold with DuckDB.

Runs src/03_gold.sql on the silver Parquet files and exports each gold table to
S3, in Parquet (for the next tools) and in CSV (easy to read and to check).

  python src/03_gold.py                                   # on Onyxia, S3 bucket
  python src/03_gold.py --silver ./out/silver --gold ./out/gold   # local test

Launched in Kubernetes by k8s/job-gold.yaml. Idempotent: files are overwritten.
"""
import argparse
import os
import time

import duckdb

PREFIX = "bigdata_project"
TABLES = ["home_advantage_by_period", "home_advantage_by_season", "closed_doors_effect"]


def parse_args():
    bucket = os.environ.get("BUCKET") or os.environ.get("KUBERNETES_NAMESPACE", "")
    p = argparse.ArgumentParser()
    p.add_argument("--silver", default=f"s3://{bucket}/{PREFIX}/silver")
    p.add_argument("--gold", default=f"s3://{bucket}/{PREFIX}/gold")
    p.add_argument("--sql", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "03_gold.sql"))
    return p.parse_args()


def connect():
    con = duckdb.connect()  # in-memory database: gold is stored on S3, not here
    # Note: every execute() is followed by fetchall(). DuckDB 2 refuses a new query
    # while the result of the previous one was not read (1.x accepted it).
    # S3 secret built from the environment. In the Job, the variables come from the
    # configmap s3-config and the secret s3-credentials. In the vscode service,
    # Onyxia sets the same AWS_* variables (and AWS_S3_ENDPOINT for the host).
    endpoint = os.environ.get("AWS_ENDPOINT_URL") or os.environ.get("AWS_S3_ENDPOINT")
    if endpoint and os.environ.get("AWS_ACCESS_KEY_ID"):
        endpoint = endpoint.replace("https://", "").replace("http://", "")
        con.execute("INSTALL httpfs; LOAD httpfs;").fetchall()

        def q(value):  # SQL string literal, a quote inside is doubled
            return "'" + value.replace("'", "''") + "'"

        con.execute(f"""
            CREATE OR REPLACE SECRET s3_project (
                TYPE s3,
                KEY_ID {q(os.environ['AWS_ACCESS_KEY_ID'])},
                SECRET {q(os.environ['AWS_SECRET_ACCESS_KEY'])},
                SESSION_TOKEN {q(os.environ.get('AWS_SESSION_TOKEN', ''))},
                ENDPOINT {q(endpoint)},
                REGION {q(os.environ.get('AWS_DEFAULT_REGION', 'us-east-1'))},
                URL_STYLE 'path'
            )""").fetchall()
    return con


def main():
    args = parse_args()
    t0 = time.time()
    con = connect()
    print(f"[gold] duckdb {duckdb.__version__}")
    print(f"[gold] silver {args.silver}")
    print(f"[gold] gold   {args.gold}")

    # The silver layer is partitioned: .../matches/league=en.1/season=2019-20/part-*.parquet
    # hive_partitioning puts league and season back as columns. We force them to
    # VARCHAR so DuckDB never tries to guess another type for "2019-20".
    con.execute(f"""
        CREATE OR REPLACE VIEW silver_matches AS
        SELECT * FROM read_parquet('{args.silver}/matches/*/*/*.parquet',
                                   hive_partitioning = true,
                                   hive_types = {{'league': VARCHAR, 'season': VARCHAR}})
    """).fetchall()
    n = con.execute("SELECT count(*) FROM silver_matches").fetchall()[0][0]
    print(f"[gold] {n} silver matches")

    with open(args.sql, encoding="utf-8") as f:
        con.execute(f.read()).fetchall()

    if not args.gold.startswith("s3://"):
        os.makedirs(args.gold, exist_ok=True)
    for t in TABLES:
        # one file per table and per format: gold tables are small (< 100 rows)
        con.execute(f"COPY {t} TO '{args.gold}/{t}.parquet' (FORMAT parquet)").fetchall()
        con.execute(f"COPY {t} TO '{args.gold}/{t}.csv' (FORMAT csv, HEADER true)").fetchall()
        rows = con.execute(f"SELECT count(*) FROM {t}").fetchall()[0][0]
        print(f"[gold] wrote {t}: {rows} rows")

    # print the answer in the log (execution trace)
    print(con.sql("SELECT league, period, n_matches, home_win_rate, away_win_rate, ppm_gap "
                  "FROM home_advantage_by_period WHERE league = 'ALL'"))
    print(con.sql("SELECT league, home_win_rate_pre, home_win_rate_closed, home_win_rate_post, "
                  "diff_closed_minus_pre, z_score, significant_5pct FROM closed_doors_effect"))
    print(f"[gold] duration {time.time() - t0:.1f}s")


if __name__ == "__main__":
    main()
