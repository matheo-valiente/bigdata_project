"""Step 4 - independent verification of the results.

This script does NOT use Spark, DuckDB, nor the silver layer. It reads the raw JSON
files again with the Python standard library only, recomputes the results with its
own code, and compares them with the gold CSV produced by the pipeline.

Checks:
  C1  every bronze file has the size and sha256 written in _manifest.csv
  C2  number of matches and of rejected matches (cancelled / awarded)
  C3  home wins, draws, away wins and points per match by league and period:
      recomputed value == gold value (counts exact, rates within 0.0001)
  C4  the 2020-21 Premier League numbers match an external published source
      (src/ref/external_reference.csv), not computed by us at all
  C5  schedule completeness: in each league x season, every team meets every other
      team once at home and once away (double round robin), with team names made
      canonical by src/ref/team_aliases.csv. Only Ligue 1 2019-20 may be incomplete
      (season stopped by Covid, 101 matches cancelled).

  python src/04_verify.py --bronze <dir with season=*/*.json> --gold <dir with gold CSV>
Use src/04_verify.sh to download both from S3 first. Exit code 1 if a check fails.
"""
import argparse
import csv
import glob
import hashlib
import json
import os
import sys
from collections import Counter, defaultdict
from datetime import date

HERE = os.path.dirname(os.path.abspath(__file__))


def teams_expected(league, season):
    """Number of clubs in the league that season (Ligue 1 went from 20 to 18 in 2023-24)."""
    if league == "de.1" or (league == "fr.1" and season >= "2023-24"):
        return 18
    return 20


# (league, season) allowed to have an incomplete schedule, and why
EXPECTED_INCOMPLETE = {("fr.1", "2019-20"): "season stopped in March 2020 (Covid)"}
results = []  # (check, detail, ok)


def check(name, detail, ok):
    results.append((name, detail, ok))
    print(f"{'PASS' if ok else 'FAIL'}  {name:4} {detail}")


def period_of(d):
    # same definition as src/03_gold.sql, written again on purpose
    if d < date(2020, 3, 8):
        return "1_pre_covid"
    if d <= date(2021, 6, 30):
        return "2_closed_doors"
    return "3_post_covid"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bronze", required=True)
    p.add_argument("--gold", required=True)
    args = p.parse_args()

    # canonical club names, read from the same reviewed CSV as the silver step
    with open(os.path.join(HERE, "ref", "team_aliases.csv"), encoding="utf-8") as f:
        aliases = {(r["league"], r["alias"]): r["canonical"] for r in csv.DictReader(f)}

    # ---- C1: raw files are exactly the ones downloaded at ingestion ----------------
    manifest = os.path.join(args.bronze, "_manifest.csv")
    if os.path.exists(manifest):
        bad = 0
        with open(manifest, encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        for r in rows:
            path = os.path.join(args.bronze, f"season={r['season']}", r["file"])
            with open(path, "rb") as fh:
                data = fh.read()
            if len(data) != int(r["bytes"]) or hashlib.sha256(data).hexdigest() != r["sha256"]:
                bad += 1
        total = sum(int(r["bytes"]) for r in rows)
        check("C1", f"{len(rows)} files, {total} bytes, {bad} different from the manifest",
              bad == 0 and 1_000_000 <= total <= 5_000_000)
    else:
        check("C1", "no _manifest.csv found", False)

    # ---- recompute everything from the raw JSON ----------------------------------------
    # stats[(league, period)] = [matches, home wins, draws, away wins, home pts, away pts]
    stats = defaultdict(lambda: [0, 0, 0, 0, 0, 0])
    by_season = defaultdict(lambda: [0, 0, 0])  # (league, season) -> [H, D, A]
    fixtures = defaultdict(Counter)  # (league, season) -> {(home, away): times played}
    n_read = n_rejected = 0
    for path in sorted(glob.glob(os.path.join(args.bronze, "season=*", "*.json"))):
        season = os.path.basename(os.path.dirname(path)).split("=")[1]
        league = os.path.basename(path)[: -len(".json")]
        with open(path, encoding="utf-8") as f:
            for m in json.load(f)["matches"]:
                n_read += 1
                # The schedule holds every match except the cancelled ones. An "awarded"
                # match (Verona-Roma 2020-21) was played, so it stays in the schedule even
                # if its result is not used for the rates.
                if m.get("status") != "cancelled":
                    home = aliases.get((league, m["team1"]), m["team1"])
                    away = aliases.get((league, m["team2"]), m["team2"])
                    fixtures[(league, season)][(home, away)] += 1
                ft = (m.get("score") or {}).get("ft")
                if m.get("status") in ("cancelled", "awarded") or not ft:
                    n_rejected += 1
                    continue
                h, a = ft
                if h > a:
                    res, hp, ap = 1, 3, 0
                elif h == a:
                    res, hp, ap = 2, 1, 1
                else:
                    res, hp, ap = 3, 0, 3
                for key in ((league, period_of(date.fromisoformat(m["date"]))),
                            ("ALL", period_of(date.fromisoformat(m["date"])))):
                    s = stats[key]
                    s[0] += 1
                    s[res] += 1
                    s[4] += hp
                    s[5] += ap
                by_season[(league, season)][res - 1] += 1

    # ---- C2: counts --------------------------------------------------------------------
    kept = sum(v[0] for k, v in stats.items() if k[0] != "ALL")
    check("C2", f"{n_read} matches read, {n_rejected} rejected, {kept} kept",
          n_read == kept + n_rejected)

    # ---- C3: compare with gold -----------------------------------------------------------
    with open(os.path.join(args.gold, "home_advantage_by_period.csv"), encoding="utf-8") as f:
        gold = {(r["league"], r["period"]): r for r in csv.DictReader(f)}
    check("C3a", f"{len(gold)} gold rows, {len(stats)} recomputed rows", set(gold) == set(stats))
    worst = 0.0
    mismatches = []
    for key, (n, hw, d, aw, hp, ap) in sorted(stats.items()):
        g = gold.get(key)
        if g is None:
            mismatches.append(key)
            continue
        if (int(g["n_matches"]), int(g["home_wins"]), int(g["draws"]), int(g["away_wins"])) != (n, hw, d, aw):
            mismatches.append(key)
        for col, mine in (("home_win_rate", hw / n), ("away_win_rate", aw / n),
                          ("home_ppm", hp / n), ("away_ppm", ap / n), ("ppm_gap", (hp - ap) / n)):
            worst = max(worst, abs(float(g[col]) - mine))
    check("C3b", f"counts by league x period equal for {len(stats) - len(mismatches)}/{len(stats)} rows",
          not mismatches)
    check("C3c", f"largest difference on rates and points per match = {worst:.6f}", worst < 1e-4)

    # print the main answer, recomputed independently
    print("\nrecomputed from raw JSON (ALL leagues):")
    for per in ("1_pre_covid", "2_closed_doors", "3_post_covid"):
        n, hw, d, aw, hp, ap = stats[("ALL", per)]
        print(f"  {per:15} n={n:5}  home win {hw / n:.4f}  away win {aw / n:.4f}  ppm gap {(hp - ap) / n:.4f}")
    print()

    # ---- C4: external source -------------------------------------------------------------
    with open(os.path.join(HERE, "ref", "external_reference.csv"), encoding="utf-8") as f:
        for r in csv.DictReader(f):
            mine = by_season[(r["league"], r["season"])]
            ref = [int(r["home_wins"]), int(r["draws"]), int(r["away_wins"])]
            check("C4", f"{r['league']} {r['season']} H/D/A ours={mine} published={ref} ({r['source'].split()[0]})",
                  mine == ref)

    # ---- C5: schedule completeness ----------------------------------------------------------
    # With n teams, a double round robin has n * (n - 1) matches: each ordered pair
    # (home, away) exactly once. A wrong alias would show up as an extra team (two
    # names for one club) or as a pair played twice (two clubs under one name).
    print()
    incomplete = {}
    for (league, season), pairs in sorted(fixtures.items()):
        teams = {t for pair in pairs for t in pair}
        n = len(teams)
        missing = sorted((h, a) for h in teams for a in teams if h != a and (h, a) not in pairs)
        twice = sorted(pair for pair, k in pairs.items() if k > 1)
        if n != teams_expected(league, season) or missing or twice:
            incomplete[(league, season)] = (n, len(missing), len(twice))
            why = EXPECTED_INCOMPLETE.get((league, season), "NOT EXPECTED")
            print(f"      C5   {league} {season}: {n} teams, {sum(pairs.values())}/{n * (n - 1)} matches, "
                  f"{len(missing)} missing, {len(twice)} played twice -> {why}")
            for h, a in (missing + twice)[:3]:
                print(f"             e.g. {h} - {a}")
    complete = len(fixtures) - len(incomplete)
    check("C5", f"schedule complete for {complete}/{len(fixtures)} league x season, "
                f"incomplete: {sorted(incomplete) or 'none'} (expected {sorted(EXPECTED_INCOMPLETE)})",
          set(incomplete) == set(EXPECTED_INCOMPLETE))

    failed = [r for r in results if not r[2]]
    print(f"\n{len(results) - len(failed)}/{len(results)} checks passed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
