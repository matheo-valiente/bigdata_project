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

### Alternatives and our measurements (`src/05_benchmark.py` on Onyxia, 11 Dec 2026, median of several runs, evidence 07)

| Measure | Option A | Option B | Result |
|---|---|---|---|
| M1 storage size | raw JSON: 3.81 MB | silver Parquet: 0.56 MB | Parquet **6.8× smaller** |
| M2/M3 build silver | DuckDB SQL: 0.05 s | Spark `spark-submit`: 56.2 s | DuckDB ~1,000× faster on 3.8 MB |
| M4 gold query | from raw JSON: 35.4 ms | from Parquet: 13.6 ms | Parquet **2.6× faster** |
| M5 gold query, scale | ×1 (12.6 k rows): 2.3 ms | ×100 (1.26 M rows): 33.1 ms | see section 5 |

- **DuckDB instead of Spark for silver** would be much faster here (M2/M3): most of Spark's 56 s is the JVM
  start and the job planning, not the work. We kept Spark because it is the only option of the two that
  scales out on several machines (section 5); on 3.8 MB, DuckDB is the better tool, and we use it for gold.
- **Trino** (distributed SQL): needs a coordinator and workers running all the time; for 12,606 rows the
  cost of the cluster is far above the work. **Apache Hop**: a visual tool, harder to version and review in
  Git than a SQL file. **Iceberg + Polaris**: table format and catalog useful for concurrent writers and
  schema evolution; we have one writer and one batch, so plain Parquet is enough. All three were rejected
  as too heavy for this volume; they become relevant at a larger scale (section 5).

## 3. Data quality issues and processing

All rules are applied in `src/02_silver_spark.py`; the counts are written to `silver/_quality/` and every
removed row is kept with its reason in `silver/rejected/` (evidence 03).

| Rule | Real example | Rows | Processing |
|---|---|---|---|
| R1 club written in two ways | `"Juventus"` / `"Juventus FC"`, `"Bayern München"` / `"FC Bayern München"` | 3,880 | renamed to one canonical name (`src/ref/team_aliases.csv`, 41 clubs) |
| R2 cancelled match, no score | `RC Strasbourg – Paris SG`, 2020-03-07, `"score": {}`, `"status": "cancelled"` | 101 | rejected (Ligue 1 2019-20 stopped) |
| R3 match awarded, not played | `Hellas Verona – AS Roma`, 2020-09-19, `ft [3, 0]`, `"status": "awarded"` | 1 | rejected: 3-0 on paper, the real game ended 0-0 |
| R10 half-time score missing | 43 matches in LaLiga 2021-22 alone, all 0-0 at full time | 843 | half time set to 0-0 + flag `ht_imputed` |
| R9 same fixture twice | none found | 0 | window function on (league, season, home, away) |

Without R1, a club would appear as two teams and the schedule check C5 would fail; without R2/R3, 102 fake
results would enter the "closed doors" period. After cleaning: 12,708 → **12,606 matches**. Check C5 confirms
that 34/35 league-seasons are a complete double round robin; the only exception is Ligue 1 2019-20 (279/380).


## 4. Results and limitations

| Period | Matches | Home win | Away win | Points gap home − away |
|---|---|---|---|---|
| Before (to 7 Mar 2020) | 5,014 | **45.0 %** | 30.0 % | 0.45 |
| Closed doors | 2,188 | **40.0 %** | 34.8 % | 0.16 |
| After (2021-22 to 2023-24) | 5,404 | **43.9 %** | 30.6 % | 0.40 |

**Answer: closed doors did not remove home advantage, but cut it sharply.** The home win rate lost 5 points
(z = −3.93, p < 0.001) and the points gap fell by about two thirds, then came back almost fully with the
fans. By league, the drop is significant in the **Premier League** (46.2 % → 38.4 %, z = −2.71; the points
gap even turns negative, −0.04: away teams did better) and **Ligue 1** (45.3 % → 37.6 %, z = −2.59). It is not
significant in LaLiga (−5.0 pts, z = −1.82) and Bundesliga (−4.5 pts, z = −1.48), and almost zero in Serie A
(−0.7 pt).

<p><img src="fig_a_home_win_rate_by_season.png" width="49%"> <img src="fig_b_home_win_rate_by_period.png" width="49%"></p>

**Verification** (`src/04_verify.py`, evidence 05): plain Python reads the raw JSON again, without Spark,
DuckDB nor silver, and recomputes the 18 league × period rows: all counts equal, largest gap on rates
0.00005 (rounding). External check: our 2020-21 Premier League totals (144 home wins, 83 draws, 153 away
wins) equal the published season statistics. **7/7 checks passed.**

**Limitations.** (1) The periods are defined by dates: a few games had a small crowd during "closed doors"
(Ligue 1 and Bundesliga in autumn 2020, Premier League in December 2020), which can only make the measured
effect smaller. (2) There is no attendance column, so we cannot measure the effect of the crowd size.
(3) The crowd is not the only change in 2020-21: compressed calendar, five substitutes, VAR. (4) Per league,
~400 closed-doors games give a wide confidence interval: "not significant" does not mean "no effect".


## 5. What if the dataset were 100 times larger?

×100 means ~380 MB of JSON and 1.26 M matches (e.g. all leagues and seasons). Measure M5: the gold query on
1.26 M rows takes 33.1 ms vs 2.3 ms on 12.6 k rows in DuckDB, so **gold would not change**: aggregates stay
small and one DuckDB pod (1 CPU, 1 Gi) is enough. What would change:
- **Ingestion**: thousands of files, so parallel downloads (`s5cmd`, several Jobs) instead of a shell loop.
- **Silver**: the step that matters. Spark keeps the same code but runs with several executors on Kubernetes
  (`--master k8s://`), more shuffle partitions (8 → ~200) and the same `league/season` partitioning, which
  lets each run rewrite only the new seasons (incremental) instead of everything.
- **Storage**: Parquet stays ~7× smaller than JSON (M1), so ~55 MB instead of 380 MB. With several writers or
  daily updates, an **Iceberg** table (Polaris catalog) would give atomic commits and schema evolution.
- **Querying**: a team exploring the data interactively would justify **Trino** on top of Iceberg.
At ×100 the tools we rejected in section 2 become the right ones; at 3.8 MB they only add cost.


## 6. Evidence (`evidence/`, namespace `user-m-valiente-ece`, date and time visible)

| File | Shows |
|---|---|
| `01_ingestion_job_trace.png` | logs of the Kubernetes Job `ingest-bronze`: 35 files, 3,805,656 bytes |
| `02_s3_raw_bronze.png` | S3 bucket, raw data under `bigdata_project/bronze/` |
| `03_spark_silver.png` | `spark-submit` trace: bronze 12,708, silver 12,606, quality table |
| `04_gold_job.png` | `kubectl get job` + logs of `gold-duckdb`: gold tables and answer table |
| `05_verification.png` | independent verification, 7/7 checks passed |
| `06_s3_bucket.png` | S3 bucket with bronze, silver and gold (`aws s3 ls --recursive --summarize`) |
| `07_benchmark.png` | benchmark run (M1 to M5) and `benchmark.csv` written to S3 |
