"""Step 5 - measurements used to justify the technical choices (report section 2).

  M1  storage size: raw JSON (bronze) vs Parquet (silver)
  M2  build the silver layer with DuckDB SQL instead of Spark (wall time)
  M3  build the silver layer with Spark (spark-submit, wall time, JVM start included)
  M4  same gold aggregation read from raw JSON vs from silver Parquet (DuckDB)
  M5  the gold aggregation on a dataset 1x, 10x, 100x larger (rows copied in DuckDB)

  python src/05_benchmark.py --bronze <dir> --silver <dir> [--spark] [--out benchmark.csv]
src/05_benchmark.sh downloads the inputs from S3, runs this script and uploads the CSV.
Each timing is the median of several runs, to smooth the noise of a shared cluster.
"""
import argparse
import csv
import os
import statistics
import subprocess
import sys
import tempfile
import time

import duckdb

HERE = os.path.dirname(os.path.abspath(__file__))
rows = []  # (measure, variant, value, unit)


def record(measure, variant, value, unit):
    rows.append((measure, variant, round(value, 4), unit))
    print(f"{measure:3} {variant:42} {value:12.4f} {unit}")


def median_time(fn, runs):
    times = []
    for _ in range(runs):
        t = time.perf_counter()
        fn()
        times.append(time.perf_counter() - t)
    return statistics.median(times)


def dir_size(path, ext):
    return sum(os.path.getsize(os.path.join(d, f))
               for d, _, files in os.walk(path, followlinks=True) for f in files if f.endswith(ext))


# DuckDB version of the core of src/02_silver_spark.py (read, explode, filter, aliases)
SILVER_DUCKDB = """
WITH raw AS (
    SELECT regexp_extract(filename, 'season=([0-9-]+)', 1) AS season,
           regexp_extract(filename, '([a-z]{{2}}\\.1)\\.json$', 1) AS league,
           unnest(matches) AS m
    FROM read_json('{bronze}/season=*/*.json', filename = true, format = 'auto',
                   columns = {{name: 'VARCHAR', matches: 'STRUCT("round" VARCHAR, "date" VARCHAR,
                       "time" VARCHAR, team1 VARCHAR, team2 VARCHAR,
                       score STRUCT(ht INTEGER[], ft INTEGER[]), status VARCHAR)[]'}})
),
a AS (SELECT * FROM read_csv('{aliases}', header = true))
SELECT r.league, r.season, CAST(m.date AS DATE) AS match_date,
       coalesce(a1.canonical, m.team1) AS home_team, coalesce(a2.canonical, m.team2) AS away_team,
       m.score.ft[1] AS ft_home, m.score.ft[2] AS ft_away
FROM raw r
LEFT JOIN a a1 ON a1.league = r.league AND a1.alias = m.team1
LEFT JOIN a a2 ON a2.league = r.league AND a2.alias = m.team2
WHERE coalesce(m.status, 'played') NOT IN ('cancelled', 'awarded') AND m.score.ft IS NOT NULL
"""

# the core aggregation of src/03_gold.sql
GOLD_AGG = """
SELECT league,
       CASE WHEN match_date < DATE '2020-03-08' THEN 'pre'
            WHEN match_date <= DATE '2021-06-30' THEN 'closed' ELSE 'post' END AS period,
       count(*) AS n, avg((ft_home > ft_away)::INT) AS home_win_rate
FROM {source}
GROUP BY ALL
"""


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bronze", required=True)
    p.add_argument("--silver", required=True)
    p.add_argument("--aliases", default=os.path.join(HERE, "ref", "team_aliases.csv"))
    p.add_argument("--spark", action="store_true", help="also time spark-submit (M3)")
    p.add_argument("--runs", type=int, default=5)
    p.add_argument("--out", default="benchmark.csv")
    a = p.parse_args()
    con = duckdb.connect()
    # The pod is limited to 2 CPU / 2.5 GiB, but DuckDB sees all the cores and RAM of the
    # node. Without a limit, DuckDB + the Spark JVM of M3 go over 2.5 GiB and the pod
    # kills Spark (SIGKILL). We give DuckDB the share of the pod it really has.
    con.execute("SET threads = 2")
    con.execute("SET memory_limit = '512MB'")
    print(f"duckdb {duckdb.__version__}, python {sys.version.split()[0]}, cpus {os.cpu_count()}")

    # M1 storage
    json_b = dir_size(a.bronze, ".json")
    pq_b = dir_size(os.path.join(a.silver, "matches"), ".parquet")
    record("M1", "bronze JSON size", json_b / 1e6, "MB")
    record("M1", "silver Parquet size (snappy, more columns)", pq_b / 1e6, "MB")

    # M2 silver with DuckDB
    q = SILVER_DUCKDB.format(bronze=a.bronze, aliases=a.aliases)
    n = con.execute(f"SELECT count(*) FROM ({q})").fetchall()[0][0]
    t = median_time(lambda: con.execute(f"CREATE OR REPLACE TABLE s AS {q}").fetchall(), a.runs)
    record("M2", f"silver with DuckDB ({n} rows)", t, "s")

    # M3 silver with Spark: full spark-submit, as it is run in the pipeline
    if a.spark:
        with tempfile.TemporaryDirectory() as tmp:
            def run():
                subprocess.run(
                    ["spark-submit", "--master", "local[*]", "--driver-memory", "1g", os.path.join(HERE, "02_silver_spark.py"),
                     "--input", a.bronze, "--output", tmp, "--aliases", a.aliases],
                    check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            t = median_time(run, max(1, a.runs // 2))
        record("M3", "silver with Spark local[*] (spark-submit)", t, "s")

    # M4 gold aggregation, JSON vs Parquet
    silver_pq = (f"read_parquet('{a.silver}/matches/*/*/*.parquet', hive_partitioning = true, "
                 f"hive_types = {{'league': VARCHAR, 'season': VARCHAR}})")
    t_json = median_time(lambda: con.execute(GOLD_AGG.format(source=f"({q})")).fetchall(), a.runs)
    t_pq = median_time(lambda: con.execute(GOLD_AGG.format(source=silver_pq)).fetchall(), a.runs)
    record("M4", "gold aggregation from raw JSON", t_json, "s")
    record("M4", "gold aggregation from silver Parquet", t_pq, "s")

    # M5 scale: copy the silver rows k times (cross join with range(k))
    con.execute(f"CREATE OR REPLACE TABLE base AS SELECT * FROM {silver_pq}").fetchall()
    for k in (1, 10, 100):
        con.execute(f"CREATE OR REPLACE TABLE big AS SELECT base.* FROM base, range({k})").fetchall()
        nb = con.execute("SELECT count(*) FROM big").fetchall()[0][0]
        t = median_time(lambda: con.execute(GOLD_AGG.format(source="big")).fetchall(), a.runs)
        record("M5", f"gold aggregation x{k} ({nb} rows)", t, "s")

    with open(a.out, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["measure", "variant", "value", "unit"])
        w.writerows(rows)
    print(f"written {a.out}")


if __name__ == "__main__":
    main()
