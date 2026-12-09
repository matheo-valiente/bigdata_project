"""Step 2 - bronze -> silver with PySpark.

Reads the raw openfootball JSON files of the bronze layer, flattens them to one row
per match, applies the data quality rules and writes:
  silver/matches/          clean matches, Parquet, partitioned by league and season
  silver/rejected/         rows removed by a quality rule, with the reason
  silver/_quality/         one small CSV: rule, action, number of rows affected

Run it on Onyxia from the vscode-pyspark terminal (see README):
  spark-submit --master 'local[*]' src/02_silver_spark.py
It can also run on local files for a test:
  spark-submit src/02_silver_spark.py --input ./bronze --output ./out/silver
The run is idempotent: every output is written with mode "overwrite".
"""
import argparse
import csv
import os
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

PREFIX = "bigdata_project"

# Explicit schema of a bronze file. We don't use inferSchema: it needs an extra pass
# over the data and the type it guesses can change from one file to another.
# A file is {"name": "...", "matches": [ {...}, {...} ]}.
MATCH = T.StructType([
    T.StructField("round", T.StringType()),
    T.StructField("date", T.StringType()),
    T.StructField("time", T.StringType()),
    T.StructField("team1", T.StringType()),
    T.StructField("team2", T.StringType()),
    T.StructField("score", T.StructType([
        T.StructField("ht", T.ArrayType(T.IntegerType())),  # half time [home, away]
        T.StructField("ft", T.ArrayType(T.IntegerType())),  # full time [home, away]
    ])),
    T.StructField("status", T.StringType()),  # only present for cancelled/awarded games
])
FILE_SCHEMA = T.StructType([
    T.StructField("name", T.StringType()),
    T.StructField("matches", T.ArrayType(MATCH)),
])


def parse_args():
    bucket = os.environ.get("BUCKET") or os.environ.get("KUBERNETES_NAMESPACE", "")
    p = argparse.ArgumentParser()
    p.add_argument("--input", default=f"s3a://{bucket}/{PREFIX}/bronze/openfootball")
    p.add_argument("--output", default=f"s3a://{bucket}/{PREFIX}/silver")
    p.add_argument("--aliases", default=os.path.join(os.path.dirname(__file__), "ref", "team_aliases.csv"))
    return p.parse_args()


def build_spark():
    b = (
        SparkSession.builder.appName("bigdata-project-silver")
        # season=2017-18 is a folder name: keep it as a string, don't let Spark guess a type
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        # 12k rows: the default of 200 shuffle partitions would only create tiny tasks
        .config("spark.sql.shuffle.partitions", "8")
    )
    # S3 configuration, same as the Spark lab. Onyxia gives temporary STS keys, so the
    # TemporaryAWSCredentialsProvider is needed to send the session token too.
    endpoint = os.environ.get("AWS_ENDPOINT_URL") or (
        "https://" + os.environ["AWS_S3_ENDPOINT"] if os.environ.get("AWS_S3_ENDPOINT") else None
    )
    if endpoint:
        b = (
            b.config("spark.hadoop.fs.s3a.endpoint", endpoint)
            .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
            .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
            .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main():
    args = parse_args()
    t0 = time.time()
    spark = build_spark()
    print(f"[silver] spark {spark.version}, master {spark.sparkContext.master}")
    print(f"[silver] input  {args.input}")
    print(f"[silver] output {args.output}")

    # ---- 1. read bronze -------------------------------------------------------------
    # multiLine: each file is one JSON document, not one JSON object per line.
    # The folder season=2017-18 becomes a column "season" (partition discovery), the
    # league code (en.1, de.1...) is taken from the file name with _metadata.file_path.
    raw = (
        spark.read.schema(FILE_SCHEMA).option("multiLine", "true")
        # only the .json files: _manifest.csv sits in the same prefix
        .option("pathGlobFilter", "*.json").option("recursiveFileLookup", "true")
        .json(args.input)
        .withColumn("league", F.regexp_extract("_metadata.file_path", r"/([a-z]{2}\.1)\.json$", 1))
        .withColumn("season", F.regexp_extract("_metadata.file_path", r"season=([0-9]{4}-[0-9]{2})", 1))
    )
    n_files = raw.count()

    # explode: 1 row per file -> 1 row per match
    m = (
        raw.select("league", "season", F.col("name").alias("league_name"),
                   F.explode("matches").alias("m"))
        .select("league", "season", "league_name", "m.*")
    )
    n_bronze = m.count()
    print(f"[silver] {n_files} files, {n_bronze} matches read")

    quality = []  # (rule, action, rows affected)

    # ---- 2. team names: one canonical name per club --------------------------------
    # The source writes the same club in two ways depending on the season
    # ("Juventus" / "Juventus FC"). The mapping is a small reviewed CSV (src/ref),
    # joined as a broadcast: it is tiny, so it is copied to each task, no shuffle.
    with open(args.aliases, encoding="utf-8") as f:
        alias_rows = [(r["league"], r["alias"], r["canonical"]) for r in csv.DictReader(f)]
    aliases = F.broadcast(spark.createDataFrame(alias_rows, "league string, alias string, canonical string"))

    def canon(df, col):
        a = aliases.withColumnRenamed("alias", col).withColumnRenamed("canonical", f"{col}_canon")
        return (df.join(a, ["league", col], "left")
                .withColumn(f"{col}_raw", F.col(col))
                .withColumn(col, F.coalesce(f"{col}_canon", col))
                .drop(f"{col}_canon"))

    m = canon(canon(m, "team1"), "team2")
    n_alias = m.filter((F.col("team1") != F.col("team1_raw")) | (F.col("team2") != F.col("team2_raw"))).count()
    quality.append(("R1_team_alias", "renamed to canonical name", n_alias))

    # ---- 3. typed columns -------------------------------------------------------------
    m = m.select(
        "league", "league_name", "season",
        F.to_date("date").alias("match_date"),
        F.col("time").alias("kickoff_time"),
        "round",
        F.col("team1").alias("home_team"), F.col("team2").alias("away_team"),
        F.col("team1_raw").alias("home_team_raw"), F.col("team2_raw").alias("away_team_raw"),
        F.col("score.ht")[0].alias("ht_home"), F.col("score.ht")[1].alias("ht_away"),
        F.col("score.ft")[0].alias("ft_home"), F.col("score.ft")[1].alias("ft_away"),
        F.coalesce("status", F.lit("played")).alias("status"),
    )

    # ---- 4. rejection rules --------------------------------------------------------------
    # Every rule gives a reason; a row is rejected with the first reason that applies.
    season_start = F.to_date(F.concat(F.substring("season", 1, 4), F.lit("-07-01")))
    reason = (
        F.when(F.col("status") == "cancelled", "R2_cancelled_no_score")
        # awarded = result given by the league (3-0), not played on the pitch
        .when(F.col("status") == "awarded", "R3_awarded_not_played")
        .when(F.col("ft_home").isNull() | F.col("ft_away").isNull(), "R4_missing_score")
        .when((F.col("ft_home") < 0) | (F.col("ft_away") < 0), "R5_negative_score")
        .when(F.col("home_team") == F.col("away_team"), "R6_same_team")
        .when(F.col("match_date").isNull()
              | (F.col("match_date") < season_start)
              | (F.col("match_date") > F.add_months(season_start, 14)), "R7_date_outside_season")
        .when((F.col("ht_home") > F.col("ft_home")) | (F.col("ht_away") > F.col("ft_away")), "R8_ht_greater_than_ft")
    )
    m = m.withColumn("reject_reason", reason)
    rejected = m.filter(F.col("reject_reason").isNotNull())
    for row in rejected.groupBy("reject_reason").count().collect():
        quality.append((row["reject_reason"], "row rejected", row["count"]))

    clean = m.filter(F.col("reject_reason").isNull()).drop("reject_reason")

    # ---- 5. duplicates -------------------------------------------------------------------
    # In a league season, a pair (home, away) is played once. Same pattern as the Spark
    # lab: row_number() over a window, keep the last one by date. Replaying the bronze
    # layer twice would not create duplicates in silver.
    w = Window.partitionBy("league", "season", "home_team", "away_team").orderBy(F.col("match_date").desc())
    clean = clean.withColumn("_rn", F.row_number().over(w))
    quality.append(("R9_duplicate_fixture", "row removed", clean.filter("_rn > 1").count()))
    clean = clean.filter("_rn = 1").drop("_rn")

    # ---- 6. half-time score missing ----------------------------------------------------
    # The source omits "ht" for some games. All of them end 0-0, so the half time can
    # only be 0-0: we fill it and keep a flag to know it was imputed.
    missing_ht = F.col("ht_home").isNull()
    quality.append(("R10_missing_ht_score", "imputed 0-0 (full time is 0-0)",
                    clean.filter(missing_ht & (F.col("ft_home") == 0) & (F.col("ft_away") == 0)).count()))
    quality.append(("R11_missing_ht_score_not_0_0", "left NULL",
                    clean.filter(missing_ht & ~((F.col("ft_home") == 0) & (F.col("ft_away") == 0))).count()))
    zero_zero = (F.col("ft_home") == 0) & (F.col("ft_away") == 0)
    clean = (
        clean.withColumn("ht_imputed", missing_ht & zero_zero)
        .withColumn("ht_home", F.when(missing_ht & zero_zero, 0).otherwise(F.col("ht_home")))
        .withColumn("ht_away", F.when(missing_ht & zero_zero, 0).otherwise(F.col("ht_away")))
    )

    # ---- 7. derived columns --------------------------------------------------------------
    # result H/D/A and the points of each side (3 for a win, 1 for a draw).
    # match_id is a stable hash, the same for every run.
    clean = (
        clean.withColumn("result", F.when(F.col("ft_home") > F.col("ft_away"), "H")
                         .when(F.col("ft_home") < F.col("ft_away"), "A").otherwise("D"))
        .withColumn("home_points", F.when(F.col("result") == "H", 3).when(F.col("result") == "D", 1).otherwise(0))
        .withColumn("away_points", F.when(F.col("result") == "A", 3).when(F.col("result") == "D", 1).otherwise(0))
        .withColumn("match_id", F.substring(F.sha2(F.concat_ws(
            "|", "league", "season", "home_team", "away_team"), 256), 1, 16))
    )

    # ---- 8. write --------------------------------------------------------------------------
    # partitionBy(league, season): a query on one league reads only its folders.
    # repartition first so that each (league, season) folder holds a single file
    # (35 small files) instead of 8 tiny part-files per folder.
    clean = clean.repartition("league", "season")
    clean.write.mode("overwrite").partitionBy("league", "season").parquet(f"{args.output}/matches")
    rejected.write.mode("overwrite").parquet(f"{args.output}/rejected")

    n_clean = spark.read.parquet(f"{args.output}/matches").count()
    n_rej = rejected.count()
    quality.append(("TOTAL_bronze", "matches read", n_bronze))
    quality.append(("TOTAL_silver", "matches kept", n_clean))
    q = spark.createDataFrame(quality, "rule string, action string, rows_affected long")
    q.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{args.output}/_quality")
    q.show(truncate=False)

    # every bronze row ends up in silver or in rejected, nothing is lost silently
    n_dups = dict((r[0], r[2]) for r in quality)["R9_duplicate_fixture"]
    assert n_clean + n_rej + n_dups == n_bronze, (n_clean, n_rej, n_dups, n_bronze)
    print(f"[silver] OK bronze={n_bronze} silver={n_clean} rejected={n_rej} duplicates={n_dups}")
    print(f"[silver] duration {time.time() - t0:.1f}s")
    spark.stop()


if __name__ == "__main__":
    main()
