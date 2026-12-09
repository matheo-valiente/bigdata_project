-- Step 3 - silver -> gold with DuckDB.
-- Run by src/03_gold.py, which first creates the view silver_matches on the
-- Parquet files of the silver layer. Each table below is then exported to S3.

-- ---------------------------------------------------------------------------
-- 1. Each match gets its Covid period.
--    closed_doors: from the first games played without fans in Europe (Serie A,
--    8 March 2020) to the end of the 2020-21 season. In this window almost every
--    game had no fans; a few had a capped crowd (Ligue 1 and Bundesliga in
--    Sept-Oct 2020, some Premier League games in Dec 2020): see the report.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TABLE matches AS
SELECT
    *,
    CASE
        WHEN match_date < DATE '2020-03-08' THEN '1_pre_covid'
        WHEN match_date <= DATE '2021-06-30' THEN '2_closed_doors'
        ELSE '3_post_covid'
    END AS period
FROM silver_matches;

-- ---------------------------------------------------------------------------
-- 2. Home advantage by league and period.
--    GROUPING SETS computes the per-league rows AND the 5 leagues together
--    ("ALL") in a single pass over the data.
--    ppm = points per match; ppm_gap = home ppm - away ppm (0 = no advantage)
--    ci95: normal approximation of the 95% confidence interval of a proportion.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TABLE home_advantage_by_period AS
WITH agg AS (
    SELECT
        coalesce(league, 'ALL') AS league,
        period,
        count(*)                                   AS n_matches,
        count(*) FILTER (WHERE result = 'H')       AS home_wins,
        count(*) FILTER (WHERE result = 'D')       AS draws,
        count(*) FILTER (WHERE result = 'A')       AS away_wins,
        avg(home_points)                           AS home_ppm,
        avg(away_points)                           AS away_ppm,
        avg(ft_home)                               AS home_goals_pm,
        avg(ft_away)                               AS away_goals_pm
    FROM matches
    GROUP BY GROUPING SETS ((league, period), (period))
)
SELECT
    league, period, n_matches, home_wins, draws, away_wins,
    round(home_wins / n_matches, 4)                                    AS home_win_rate,
    round(draws / n_matches, 4)                                        AS draw_rate,
    round(away_wins / n_matches, 4)                                    AS away_win_rate,
    round(home_wins / n_matches
          - 1.96 * sqrt((home_wins / n_matches) * (1 - home_wins / n_matches) / n_matches), 4) AS home_win_rate_ci95_low,
    round(home_wins / n_matches
          + 1.96 * sqrt((home_wins / n_matches) * (1 - home_wins / n_matches) / n_matches), 4) AS home_win_rate_ci95_high,
    round(home_ppm, 4)                    AS home_ppm,
    round(away_ppm, 4)                    AS away_ppm,
    round(home_ppm - away_ppm, 4)         AS ppm_gap,
    round(home_goals_pm, 4)               AS home_goals_pm,
    round(away_goals_pm, 4)               AS away_goals_pm,
    round(home_goals_pm - away_goals_pm, 4) AS goal_gap
FROM agg
ORDER BY league, period;

-- ---------------------------------------------------------------------------
-- 3. Same measures by league and season, to draw the trend over 7 seasons.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TABLE home_advantage_by_season AS
SELECT
    coalesce(league, 'ALL') AS league,
    season,
    count(*)                                                    AS n_matches,
    round(count(*) FILTER (WHERE result = 'H') / count(*), 4)   AS home_win_rate,
    round(count(*) FILTER (WHERE result = 'A') / count(*), 4)   AS away_win_rate,
    round(avg(home_points) - avg(away_points), 4)               AS ppm_gap,
    round(avg(ft_home) - avg(ft_away), 4)                       AS goal_gap
FROM matches
GROUP BY GROUPING SETS ((league, season), (season))
ORDER BY league, season;

-- ---------------------------------------------------------------------------
-- 4. The answer to the question: did the home win rate drop when stadiums were
--    closed? Two-proportion z-test between pre_covid and closed_doors.
--    |z| > 1.96  <=>  the difference is significant at the 5% level.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TABLE closed_doors_effect AS
WITH p AS (
    SELECT
        league,
        any_value(n_matches)     FILTER (WHERE period = '1_pre_covid')    AS n_pre,
        any_value(home_wins)     FILTER (WHERE period = '1_pre_covid')    AS w_pre,
        any_value(n_matches)     FILTER (WHERE period = '2_closed_doors') AS n_closed,
        any_value(home_wins)     FILTER (WHERE period = '2_closed_doors') AS w_closed,
        any_value(home_win_rate) FILTER (WHERE period = '3_post_covid')   AS hwr_post,
        any_value(ppm_gap)       FILTER (WHERE period = '1_pre_covid')    AS ppm_gap_pre,
        any_value(ppm_gap)       FILTER (WHERE period = '2_closed_doors') AS ppm_gap_closed,
        any_value(ppm_gap)       FILTER (WHERE period = '3_post_covid')   AS ppm_gap_post
    FROM home_advantage_by_period
    GROUP BY league
),
z AS (
    SELECT
        *,
        w_pre / n_pre              AS hwr_pre,
        w_closed / n_closed        AS hwr_closed,
        (w_pre + w_closed) / (n_pre + n_closed) AS p_pool
    FROM p
)
SELECT
    league,
    n_pre, n_closed,
    round(hwr_pre, 4)                       AS home_win_rate_pre,
    round(hwr_closed, 4)                    AS home_win_rate_closed,
    round(hwr_post, 4)                      AS home_win_rate_post,
    round(hwr_closed - hwr_pre, 4)          AS diff_closed_minus_pre,
    round((hwr_closed - hwr_pre)
          / sqrt(p_pool * (1 - p_pool) * (1 / n_pre + 1 / n_closed)), 3) AS z_score,
    abs((hwr_closed - hwr_pre)
        / sqrt(p_pool * (1 - p_pool) * (1 / n_pre + 1 / n_closed))) > 1.96 AS significant_5pct,
    ppm_gap_pre, ppm_gap_closed, ppm_gap_post
FROM z
ORDER BY league;
