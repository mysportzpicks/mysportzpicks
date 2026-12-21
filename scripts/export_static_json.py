#!/usr/bin/env python3
"""Export MySportzPicks Tier 2 sports-api.php snapshots to Tier 1 static JSON."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

API_BASE = "https://mysportzpicks.com/db-hub/sports-api.php"
USER_AGENT = "curl/8.5.0"
ACCEPT = "application/json"
TIMEOUT_SECONDS = 40
MAX_RETRIES = 4
LIST_LIMIT = 2000
PREDICTORS_LIMIT = 5000
NEWS_LEAGUES = ("nfl", "nba", "nhl")
NEWS_TICKER_QUOTAS = (("nfl", 5), ("nba", 4), ("nhl", 3))
VOLATILE_KEYS = frozenset({"exported_at", "exported_at_et", "generated_at"})
SCHEMA = "mysportzpicks-static-v1"
ET = ZoneInfo("America/New_York")


class ExportError(Exception):
    """Raised when a sports-api.php request cannot be completed."""


class ApiClient:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.requests = 0

    def get(self, params: dict[str, Any]) -> dict[str, Any]:
        query = urllib.parse.urlencode(
            {key: value for key, value in params.items() if value is not None}
        )
        url = f"{API_BASE}?{query}"
        last_error: Exception | None = None

        for attempt in range(MAX_RETRIES + 1):
            if attempt:
                time.sleep(attempt)
            try:
                payload = self._get_once(url)
                with self._lock:
                    self.requests += 1
                return payload
            except Exception as exc:  # noqa: BLE001 - retry all fetch failures
                last_error = exc
                with self._lock:
                    self.requests += 1

        raise ExportError(f"GET {url} failed after {MAX_RETRIES} retries: {last_error}")

    def _get_once(self, url: str) -> dict[str, Any]:
        request = urllib.request.Request(
            url,
            headers={
                "User-Agent": USER_AGENT,
                "Accept": ACCEPT,
            },
            method="GET",
        )
        try:
            with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
                raw = response.read()
                status = getattr(response, "status", 200)
        except urllib.error.HTTPError as exc:
            body = exc.read()[:300].decode("utf-8", "replace")
            raise ExportError(f"HTTP {exc.code} for {url}: {body}") from exc
        except urllib.error.URLError as exc:
            raise ExportError(f"Network error for {url}: {exc.reason}") from exc

        if status != 200:
            raise ExportError(f"HTTP {status} for {url}")

        try:
            payload = json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError as exc:
            snippet = raw[:200].decode("utf-8", "replace")
            raise ExportError(f"Non-JSON response for {url}: {snippet}") from exc

        if not isinstance(payload, dict):
            raise ExportError(f"Unexpected JSON type for {url}: {type(payload).__name__}")
        if payload.get("ok") is False:
            raise ExportError(f"API error for {url}: {payload}")
        return payload


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Export sports-api.php snapshots to static JSON files."
    )
    parser.add_argument("--out", default="data", help="Output directory (default: data)")
    parser.add_argument(
        "--workers",
        type=int,
        default=3,
        help="League fetch concurrency (default: 3)",
    )
    parser.add_argument(
        "--no-players",
        action="store_true",
        help="Skip per-league players.json exports",
    )
    return parser.parse_args(argv)


def fetch_paginated(
    client: ApiClient, params: dict[str, Any], limit: int
) -> dict[str, Any]:
    offset = 0
    merged: dict[str, Any] | None = None
    rows: list[Any] = []

    while True:
        page_params = dict(params)
        page_params["limit"] = limit
        page_params["offset"] = offset
        page = client.get(page_params)
        chunk = page.get("data")
        if not isinstance(chunk, list):
            return page
        if merged is None:
            merged = dict(page)
        rows.extend(chunk)
        if len(chunk) < limit:
            break
        offset += limit
        if offset > 1_000_000:
            raise ExportError(f"Pagination overflow for {params}")

    assert merged is not None
    merged["data"] = rows
    merged["count"] = len(rows)
    return merged


def strip_volatile(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            key: strip_volatile(item)
            for key, item in value.items()
            if key not in VOLATILE_KEYS
        }
    if isinstance(value, list):
        return [strip_volatile(item) for item in value]
    return value


def canonical_bytes(payload: Any) -> bytes:
    return json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def encode_json(payload: Any, *, pretty: bool = False) -> bytes:
    if pretty:
        text = json.dumps(payload, ensure_ascii=False, indent=2)
    else:
        text = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    return (text + "\n").encode("utf-8")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def atomic_write(path: str, data: bytes) -> None:
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".tmp-", suffix=".json", dir=directory)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
    except Exception:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


def load_existing(path: str) -> Any | None:
    if not os.path.isfile(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as handle:
            return json.load(handle)
    except (OSError, json.JSONDecodeError):
        return None


def write_json_if_changed(
    path: str, payload: Any, *, pretty: bool = False
) -> dict[str, Any]:
    encoded = encode_json(payload, pretty=pretty)
    existing = load_existing(path)
    changed = True
    if existing is not None and canonical_bytes(strip_volatile(existing)) == canonical_bytes(
        strip_volatile(payload)
    ):
        changed = False
        with open(path, "rb") as handle:
            encoded = handle.read()
    else:
        atomic_write(path, encoded)

    rel_path = path.replace("\\", "/")
    return {
        "path": rel_path,
        "bytes": len(encoded),
        "changed": changed,
        "sha256": sha256_bytes(encoded),
    }


def league_count(counts_payload: dict[str, Any], league: str, resource: str) -> int:
    by_league = counts_payload.get("by_league") or {}
    league_counts = by_league.get(league) or {}
    if resource in league_counts:
        try:
            return int(league_counts[resource])
        except (TypeError, ValueError):
            return 0
    flat = counts_payload.get("counts") or {}
    key = f"{league}_{resource}"
    try:
        return int(flat.get(key, 0))
    except (TypeError, ValueError):
        return 0


def export_league(
    client: ApiClient,
    out_dir: str,
    league: str,
    counts_payload: dict[str, Any],
    include_players: bool,
) -> tuple[list[dict[str, Any]], dict[str, int], dict[str, Any] | None, list[str]]:
    files: list[dict[str, Any]] = []
    summary: dict[str, int] = {}
    news_payload: dict[str, Any] | None = None
    problems: list[str] = []
    league_dir = os.path.join(out_dir, league)

    resources: list[tuple[str, dict[str, Any], bool]] = [
        ("schedule", {"league": league, "resource": "schedule"}, True),
        ("teams", {"league": league, "resource": "teams"}, True),
    ]
    if league_count(counts_payload, league, "player_stats") > 0:
        resources.append(
            (
                "player_stats",
                {"league": league, "resource": "player_stats", "scope": "season"},
                True,
            )
        )
    if league_count(counts_payload, league, "injuries") > 0:
        resources.append(
            ("injuries", {"league": league, "resource": "injuries"}, True)
        )
    if league_count(counts_payload, league, "betting_lines") > 0:
        resources.append(
            ("betting_lines", {"league": league, "resource": "betting_lines"}, True)
        )
    if include_players and league_count(counts_payload, league, "players") > 0:
        resources.append(("players", {"league": league, "resource": "players"}, True))
    if league in NEWS_LEAGUES:
        resources.append(("news", {"league": league, "resource": "news"}, True))

    for resource, params, paginate in resources:
        rel_path = f"{league}/{resource}.json"
        abs_path = os.path.join(out_dir, rel_path)
        try:
            payload = (
                fetch_paginated(client, params, LIST_LIMIT)
                if paginate
                else client.get(params)
            )
            entry = write_json_if_changed(abs_path, payload)
            entry["path"] = manifest_path(out_dir, league, f"{resource}.json")
            files.append(entry)
            data = payload.get("data")
            summary[resource] = len(data) if isinstance(data, list) else int(payload.get("count") or 0)
            if resource == "news":
                news_payload = payload
        except Exception as exc:  # noqa: BLE001 - continue other resources
            problems.append(f"{league}/{resource}: {exc}")

    os.makedirs(league_dir, exist_ok=True)
    return files, summary, news_payload, problems


def build_news_ticker(news_by_league: dict[str, dict[str, Any]]) -> dict[str, Any]:
    items: list[dict[str, str]] = []
    seen: set[str] = set()

    for league, quota in NEWS_TICKER_QUOTAS:
        taken = 0
        payload = news_by_league.get(league) or {}
        rows = payload.get("data") if isinstance(payload.get("data"), list) else []
        for row in rows:
            if not isinstance(row, dict):
                continue
            title = str(row.get("headline") or "").strip()
            if not title:
                continue
            link = str(row.get("article_url") or "").strip() or "#"
            dedupe_key = f"{title}\n{link}"
            if title in seen or dedupe_key in seen:
                continue
            seen.add(title)
            seen.add(dedupe_key)
            items.append({"title": title, "link": link})
            taken += 1
            if taken >= quota or len(items) >= 12:
                break
        if len(items) >= 12:
            break

    return {"status": "ok", "items": items[:12]}


def manifest_path(out_dir: str, *parts: str) -> str:
    root = os.path.basename(os.path.abspath(out_dir))
    return "/".join((root, *parts))


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.workers < 1:
        print("--workers must be >= 1", file=sys.stderr)
        return 2

    out_dir = args.out
    os.makedirs(out_dir, exist_ok=True)

    client = ApiClient()
    problems: list[str] = []
    files: list[dict[str, Any]] = []
    league_summaries: dict[str, dict[str, int]] = {}
    news_by_league: dict[str, dict[str, Any]] = {}

    try:
        leagues_payload = client.get({"action": "leagues"})
        entry = write_json_if_changed(os.path.join(out_dir, "leagues.json"), leagues_payload)
        entry["path"] = manifest_path(out_dir, "leagues.json")
        files.append(entry)
    except Exception as exc:  # noqa: BLE001
        print(f"Failed to fetch leagues: {exc}", file=sys.stderr)
        return 1

    try:
        counts_payload = client.get({"action": "counts"})
        entry = write_json_if_changed(os.path.join(out_dir, "counts.json"), counts_payload)
        entry["path"] = manifest_path(out_dir, "counts.json")
        files.append(entry)
    except Exception as exc:  # noqa: BLE001
        print(f"Failed to fetch counts: {exc}", file=sys.stderr)
        return 1

    try:
        predictors_payload = fetch_paginated(
            client, {"action": "predictors"}, PREDICTORS_LIMIT
        )
        entry = write_json_if_changed(
            os.path.join(out_dir, "predictors.json"), predictors_payload
        )
        entry["path"] = manifest_path(out_dir, "predictors.json")
        files.append(entry)
    except Exception as exc:  # noqa: BLE001
        problems.append(f"predictors: {exc}")

    initialized = counts_payload.get("initialized_leagues") or []
    if not isinstance(initialized, list) or not initialized:
        print("counts.initialized_leagues is missing or empty", file=sys.stderr)
        return 1

    workers = min(args.workers, len(initialized))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {
            pool.submit(
                export_league,
                client,
                out_dir,
                str(league),
                counts_payload,
                not args.no_players,
            ): str(league)
            for league in initialized
        }
        for future in as_completed(futures):
            league = futures[future]
            try:
                league_files, summary, news_payload, league_problems = future.result()
            except Exception as exc:  # noqa: BLE001
                problems.append(f"{league}: {exc}")
                continue
            files.extend(league_files)
            league_summaries[league] = summary
            problems.extend(league_problems)
            if news_payload is not None:
                news_by_league[league] = news_payload

    ticker = build_news_ticker(news_by_league)
    entry = write_json_if_changed(os.path.join(out_dir, "news_ticker.json"), ticker)
    entry["path"] = manifest_path(out_dir, "news_ticker.json")
    files.append(entry)

    files.sort(key=lambda item: item["path"])
    now_utc = datetime.now(timezone.utc).replace(microsecond=0)
    now_et = now_utc.astimezone(ET)
    meta = {
        "schema": SCHEMA,
        "generated_at": now_utc.isoformat().replace("+00:00", "Z"),
        "generated_at_et": now_et.isoformat(),
        "leagues": {league: league_summaries[league] for league in sorted(league_summaries)},
        "files": files,
        "api_requests": client.requests,
        "problems": problems,
    }
    meta_entry = write_json_if_changed(
        os.path.join(out_dir, "meta.json"), meta, pretty=True
    )
    changed_files = sum(1 for item in files if item["changed"]) + int(meta_entry["changed"])
    print(
        f"Wrote {len(files) + 1} JSON files under {out_dir}/ "
        f"({changed_files} changed, {client.requests} API requests, "
        f"{len(problems)} problems)"
    )
    if problems:
        for problem in problems:
            print(f"PROBLEM: {problem}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
