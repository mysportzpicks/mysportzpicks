# MySportzPicks static JSON

Tier 1 public data store for [MySportzPicks](https://mysportzpicks.com). The site reads these files first, then falls back to the live API.

## 3-tier architecture

1. **Tier 1 — GitHub static JSON (this repo).** Hourly snapshots under `data/`, served from GitHub and jsDelivr. The frontend parses each file with the same envelope as `sports-api.php`.
2. **Tier 2 — PowWeb MySQL via `/db-hub/sports-api.php`.** Read-only public GET API backed by the site database. Used when a Tier 1 file is missing or stale.
3. **Tier 3 — external APIs.** ESPN and other upstream sources are contacted only by server-side sync jobs, plus 15–20s live-games-only polling. The browser does not call Tier 3 directly.

## `data/` layout

```
data/
  meta.json              # schema, timestamps, row counts, file manifest
  leagues.json           # action=leagues
  counts.json            # action=counts
  predictors.json        # action=predictors
  news_ticker.json       # 12 deduped headlines from NFL/NBA/NHL
  <league>/
    schedule.json
    teams.json
    player_stats.json    # season scope, omitted when count is 0
    injuries.json        # omitted when count is 0
    betting_lines.json   # omitted when count is 0
    players.json         # omitted when count is 0
    news.json            # nfl, nba, nhl
```

`meta.json` uses schema `mysportzpicks-static-v1` and lists every exported file with `path`, `bytes`, `changed`, and `sha256`.

## Sync

`scripts/export_static_json.py` pulls the public read-only GET endpoints and writes JSON atomically. Unchanged files are left alone (timestamp fields are ignored when comparing).

```bash
python3 scripts/export_static_json.py --out data --workers 3
```

GitHub Actions runs the same command every hour at `:15` (`.github/workflows/sync-static-json.yml`) and commits `data/` when anything changed.

CDN example:

```
https://cdn.jsdelivr.net/gh/mysportzpicks/mysportzpicks@main/data/meta.json
```
