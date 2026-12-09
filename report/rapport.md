# Did closed doors remove home advantage? The 5 big European football leagues, 2017-2024

**Authors:** VALIENTE Mathéo, POLETTE Augustin. ECE, Big Data course (Onyxia).
**Repository:** https://github.com/matheo-valiente/bigdata_project

## 1. Problem statement and dataset

### Question and justification
Home advantage is one of the most stable facts in football: the home team wins more often than the away
team. It is usually explained by the crowd, travel, familiarity with the stadium, or the crowd's influence
on the referee. From March 2020 to the end of the 2020-21 season, almost every game in the big leagues was
played **without fans**. This is a natural experiment: one factor (the crowd) disappears while the others
stay. Our question is: **did playing behind closed doors remove, or significantly reduce, home advantage in
the Premier League, LaLiga, Bundesliga, Serie A and Ligue 1?**

We measure the home win rate and the points-per-match gap (home minus away) over three periods: before
(until 7 March 2020), closed doors (8 March 2020 to 30 June 2021) and after (2021-22 to 2023-24). We then
test whether the drop is statistically significant with a two-proportion z-test. The result can be checked
against published league tables, which makes it verifiable.

### Dataset
- **Source:** openfootball/football.json on GitHub, pinned at commit `e6744429` so that the data never
  changes between runs. **License: CC0 1.0** (public domain). Downloaded on 29 November 2026.
- **Scope:** 5 leagues (`en.1`, `es.1`, `de.1`, `it.1`, `fr.1`) × 7 seasons (2017-18 to 2023-24).
- **Size:** 35 JSON files, **3.8 MB** (3,805,656 bytes), **12,708 matches**, within the required 1-5 MB.
- **Schema:** one file per league and season, `{"name": "English Premier League 2020/21", "matches": [...]}`.
  Each match:

| Field | Type | Example | Note |
|---|---|---|---|
| `round` | string | `"Matchday 1"` | matchday |
| `date` | ISO string | `"2020-09-12"` | used to assign the Covid period |
| `time` | string | `"12:30"` | often missing |
| `team1` / `team2` | string | `"Fulham FC"` / `"Arsenal FC"` | home / away team |
| `score.ht` | [int, int] | `[0, 1]` | half-time score, sometimes missing |
| `score.ft` | [int, int] | `[0, 3]` | full-time score |
| `status` | string | `"cancelled"`, `"awarded"` | absent for a normal match |

Example of an anomaly in the source: `{"round": "Matchday 28", "date": "2020-03-07", "team1": "RC Strasbourg",
"team2": "Paris Saint-Germain", "score": {}, "status": "cancelled"}`, a match cancelled when Ligue 1 stopped.


## 2. Processing workflow and technical choices

```text
 openfootball (GitHub, pinned commit)
        │  curl, sha256
        ▼
 [1] INGEST   K8s Job (amazon/aws-cli)          ──► S3 bronze/   35 raw JSON + _manifest.csv
        │
        ▼
 [2] SILVER   PySpark local[*] (vscode pod)     ──► S3 silver/matches/league=*/season=*/*.parquet
              flatten, aliases, quality rules       silver/rejected/, silver/_quality/
        │
        ▼
 [3] GOLD     K8s Job (python + DuckDB, SQL)    ──► S3 gold/  by period, by season, z-test (Parquet + CSV)
        │
        ├──► [4] VERIFY  plain Python, reads bronze again, no Spark/DuckDB ──► gold/_verification/
        ├──► [5] BENCHMARK  measures below                                 ──► gold/_benchmark/
        └──► [6] CHARTS  matplotlib                                         ──► report/*.png
```

Bucket `user-m-valiente-ece`, prefix `bigdata_project/`. Every step overwrites the same S3 keys, so it can
be rerun alone (idempotent).

**Medallion layers.** Bronze keeps the files exactly as downloaded (with a size + sha256 manifest), so any
later step can be replayed and checked. Silver is the cleaned, typed table: one row per match. Gold holds only
the small tables that answer the question.

**Kubernetes Jobs** for ingestion and gold: each step runs in its own pod with CPU and memory limits
(ingest 500m / 256Mi, gold 1 CPU / 1Gi), its logs are kept by Kubernetes as an execution trace, and the S3
keys come from a Kubernetes Secret instead of being written in the code.

**Spark for silver, DuckDB for gold.** Silver is the heavy step (parse nested JSON, join the alias table,
deduplicate with a window function, write a partitioned dataset): we used Spark because this code would run
unchanged on a cluster of executors. Gold is a few aggregations on 12,606 rows: DuckDB runs them in SQL in a
single small pod.

**Parquet partitioned by league and season** instead of JSON: columnar, compressed and typed. A query on one
league only reads that league's folders.

### Alternatives and our measurements (`src/05_benchmark.py`, median of several runs)

| Measure | Option A | Option B | Result |
|---|---|---|---|
| M1 storage size | raw JSON: 3.81 MB | silver Parquet: 0.56 MB | Parquet **6.8× smaller** |
| M2/M3 build silver | DuckDB SQL: 0.02 s | Spark `spark-submit`: 20.6 s | DuckDB ~1000× faster on 3.8 MB |
| M4 gold query | from raw JSON: 14.4 ms | from Parquet: 4.5 ms | Parquet **3× faster** |
| M5 gold query, scale | ×1 (12.6 k rows): 1.7 ms | ×100 (1.26 M rows): 10.6 ms | see section 5 |

- **DuckDB instead of Spark for silver** would be much faster here (M2/M3): most of Spark's 20 s is the JVM
  start and the job planning, not the work. We kept Spark because it is the only option of the two that
  scales out on several machines (section 5); on 3.8 MB, DuckDB is the better tool, and we use it for gold.
- **Trino** (distributed SQL): needs a coordinator and workers running all the time; for 12,606 rows the
  cost of the cluster is far above the work. **Apache Hop**: a visual tool, harder to version and review in
  Git than a SQL file. **Iceberg + Polaris**: table format and catalog useful for concurrent writers and
  schema evolution; we have one writer and one batch, so plain Parquet is enough. All three were rejected
  as too heavy for this volume; they become relevant at a larger scale (section 5).