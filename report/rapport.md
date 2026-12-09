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