"""Command-line entry point.

    pm-pipeline ingest polymarket-markets                  # all open markets
    pm-pipeline ingest polymarket-markets --max-pages 2    # quick sample
    pm-pipeline ingest polymarket-markets --closed --end-date-min 2026-11-23
    pm-pipeline ingest polymarket-refetch --open-run-id 20261201T111800Z
    pm-pipeline ingest polymarket-price-history --marts-schema marts
    pm-pipeline profile data/raw                           # fields, types, formats
    pm-pipeline check databricks                           # connection test
    pm-pipeline load databricks                            # PUT into volume + COPY INTO
    pm-pipeline backup seal --out backup/raw.tar.gpg       # encrypt data/raw (ADR 0008)
    pm-pipeline backup open --bundle F --dest DIR          # decrypt and unpack a backup
    pm-pipeline backup waiting --branch main < artifacts   # copies not loaded yet (ADR 0010)

Logs go to stderr. One JSON summary line goes to stdout, so the scheduler can
keep a run log (pages, records, retries, duration). README metrics come from
those logs, never from guesses.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from collections.abc import Iterable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx

from pm_pipeline.backup import (
    PASSPHRASE_ENV,
    BackupError,
    SealResult,
    open_backup,
    seal,
    waiting,
)
from pm_pipeline.config import Settings
from pm_pipeline.http import HttpClient
from pm_pipeline.landing import LandingResult, land_jsonl_gz, new_run_id
from pm_pipeline.profile import find_files, profile_file
from pm_pipeline.sources.polymarket import (
    PageStats,
    is_settled,
    iter_markets,
    iter_markets_by_id,
)

log = logging.getLogger("pm_pipeline")

# What `check databricks` exits with when the workspace is paused (ADR 0010). It's
# the "try again later" code of the old Unix mailers (EX_TEMPFAIL in sysexits.h),
# so a workflow can tell a pause (75) from a broken connection (1).
EXIT_ASLEEP = 75


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="pm-pipeline")
    commands = parser.add_subparsers(dest="command", required=True)

    ingest = commands.add_parser("ingest", help="Fetch raw data and land it as JSONL.gz")
    datasets = ingest.add_subparsers(dest="dataset", required=True)

    markets = datasets.add_parser("polymarket-markets", help="Polymarket Gamma market listings")
    markets.add_argument(
        "--closed", action="store_true", help="Closed (resolved) markets instead of open ones"
    )
    markets.add_argument(
        "--end-date-min",
        help="Only markets *scheduled* to end on/after this date (YYYY-MM-DD). "
        "Markets can close early, so this is not a close-date filter.",
    )
    markets.add_argument("--volume-min", type=float, help="Only markets with volume >= this")
    markets.add_argument("--page-size", type=int, default=100)
    markets.add_argument("--max-pages", type=int, help="Stop after N pages (sampling/safety)")

    refetch = datasets.add_parser(
        "polymarket-refetch",
        help="Fetch by id the markets that left the open set, to capture how they resolved",
    )
    refetch.add_argument(
        "--open-run-id",
        required=True,
        help="run_id of today's full open-market snapshot, already loaded into the warehouse",
    )
    refetch.add_argument(
        "--max-age-days",
        type=int,
        default=30,
        help="Stop refetching a market this many days after it was last seen open",
    )

    history = datasets.add_parser(
        "polymarket-price-history",
        help="Fetch the price history (Data API v2) of resolved markets that don't have it yet",
    )
    history.add_argument(
        "--marts-schema",
        default="marts",
        help="Schema holding dim_markets: marts in prod, ci_marts for branch runs",
    )
    history.add_argument(
        "--max-markets",
        type=int,
        default=20_000,
        help="Cap per run (newest closes first); the rest is picked up by the next run",
    )
    history.add_argument(
        "--part-size",
        type=int,
        default=2_000,
        help="Markets per landed file, so a long run is saved as it goes",
    )
    history.add_argument(
        "--time-budget-minutes",
        type=float,
        default=None,
        help="Start no new part after this long; the next run picks up the rest",
    )
    history.add_argument(
        "--workers",
        type=int,
        default=4,
        help="Requests in flight at once (the client's pacing still spaces them)",
    )

    profile = commands.add_parser(
        "profile", help="Print field coverage, types and formats of landed files"
    )
    profile.add_argument(
        "paths", nargs="+", type=Path, help="Files or folders (searched recursively)"
    )

    check = commands.add_parser("check", help="Test the warehouse connection")
    check_targets = check.add_subparsers(dest="target", required=True)
    check_targets.add_parser("databricks", help="Connect and show the default catalog/schema")
    v2_check = check_targets.add_parser(
        "price-history-v2",
        help="Compare Data API v2 price history with the stored CLOB history (ADR 0009)",
    )
    v2_check.add_argument("--sample", type=int, default=300, help="Tokens to compare")

    load = commands.add_parser("load", help="Load landed files into the warehouse")
    targets = load.add_subparsers(dest="target", required=True)
    targets.add_parser(
        "databricks", help="PUT files into a Unity Catalog volume, then COPY INTO the raw table"
    )

    backup = commands.add_parser(
        "backup",
        help="Encrypt or decrypt a backup of the raw files (passphrase from "
        "RAW_BACKUP_PASSPHRASE; ADR 0008)",
    )
    actions = backup.add_subparsers(dest="action", required=True)
    seal_cmd = actions.add_parser("seal", help="Pack and encrypt everything under RAW_DIR")
    seal_cmd.add_argument("--out", type=Path, required=True, help="Where to write the sealed file")
    open_cmd = actions.add_parser("open", help="Decrypt a sealed file and unpack it")
    open_cmd.add_argument("--bundle", type=Path, required=True, help="The sealed file")
    open_cmd.add_argument("--dest", type=Path, required=True, help="Folder to unpack into")
    waiting_cmd = actions.add_parser(
        "waiting",
        help="Read GitHub's list of artifacts from stdin (one JSON object a line) and "
        "print the names of the copies that aren't loaded yet, oldest first",
    )
    waiting_cmd.add_argument("--branch", required=True, help="Only copies made on this branch")
    return parser


def open_databricks(settings: Settings) -> Any:
    host = settings.databricks_host
    http_path = settings.databricks_http_path
    token = settings.databricks_token
    if not (host and http_path and token):
        missing = [
            name
            for name, value in (
                ("DATABRICKS_HOST", host),
                ("DATABRICKS_HTTP_PATH", http_path),
                ("DATABRICKS_TOKEN", token),
            )
            if not value
        ]
        raise SystemExit(f"Missing environment variables: {', '.join(missing)}")

    # Imported here so ingest-only runs skip the connector.
    from pm_pipeline.load import config_warnings, connect, wake_warehouse

    for warning in config_warnings(host, http_path, token):
        log.warning(warning)
    try:
        warehouse = wake_warehouse(host, http_path, token)
        log.info("SQL warehouse is %s (waited %.1fs)", warehouse.state, warehouse.waited_s)
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code not in (401, 403):
            raise
        # A token whose scope leaves out the warehouses API can still run queries.
        log.warning(
            "Couldn't check the warehouse through its API (HTTP %d); connecting directly",
            exc.response.status_code,
        )
    settings.raw_dir.mkdir(parents=True, exist_ok=True)
    return connect(host, http_path, token, staging_dir=settings.raw_dir)


def check_databricks(settings: Settings) -> dict[str, Any]:
    from pm_pipeline.load import Warehouse, check_connection

    started = time.monotonic()
    with open_databricks(settings) as connection:
        info = check_connection(Warehouse(connection))
    return {
        "target": "databricks",
        "connected": True,
        **info,
        "duration_s": round(time.monotonic() - started, 2),
    }


def check_price_history_v2(args: argparse.Namespace, settings: Settings) -> dict[str, Any]:
    """Fetch a sample of stored tokens from the Data API and compare (ADR 0009)."""
    from pm_pipeline.load import Warehouse
    from pm_pipeline.price_history_check import compare, parse_stored, stored_sample_statement
    from pm_pipeline.sources.data_api import HistoryStats, fetch_token_history

    started = time.monotonic()
    with open_databricks(settings) as connection:
        result = Warehouse(connection).query(
            stored_sample_statement(settings.databricks_catalog, args.sample)
        )
    stored = parse_stored(result.rows)
    stats = HistoryStats()
    with HttpClient(
        settings.polymarket_data_url,
        timeout_s=settings.http_timeout_s,
        max_attempts=settings.http_max_attempts,
        min_interval_s=settings.data_api_min_interval_s,
        user_agent=settings.user_agent,
    ) as client:
        fetched = {token: fetch_token_history(client, token, stats) for token in stored}
        requests, retries = client.request_count, client.retry_count
    return {
        "check": "price-history-v2",
        **compare(stored, fetched),
        "exact_points_dropped": stats.exact_points_dropped,
        "other_widths_dropped": stats.other_widths_dropped,
        "not_found": stats.not_found,
        "http_requests": requests,
        "http_retries": retries,
        "duration_s": round(time.monotonic() - started, 2),
    }


def load_databricks(settings: Settings) -> dict[str, Any]:
    from pm_pipeline.load import Warehouse, load_raw_files

    started = time.monotonic()
    with open_databricks(settings) as connection:
        result = load_raw_files(
            Warehouse(connection), settings.raw_dir, settings.databricks_catalog
        )
    return {
        "target": "databricks",
        "catalog": settings.databricks_catalog,
        "files_found": result.files_found,
        "files_uploaded": result.files_uploaded,
        "files_skipped": result.files_skipped,
        "rows_inserted": result.rows_inserted,
        "rows_inserted_by_table": result.rows_inserted_by_table,
        "duration_s": round(time.monotonic() - started, 2),
    }


def ingest_polymarket_markets(args: argparse.Namespace, settings: Settings) -> dict[str, Any]:
    filters: dict[str, Any] = {}
    if args.end_date_min:
        filters["end_date_min"] = args.end_date_min
    if args.volume_min is not None:
        filters["volume_num_min"] = args.volume_min

    started = time.monotonic()
    ingested_at = datetime.now(UTC)
    run_id = new_run_id(ingested_at)
    endpoint = "markets_closed" if args.closed else "markets_open"
    stats = PageStats()

    with http_client(settings) as client:
        result = land_jsonl_gz(
            iter_markets(
                client,
                closed=args.closed,
                page_size=args.page_size,
                max_pages=args.max_pages,
                filters=filters,
                stats=stats,
            ),
            raw_dir=settings.raw_dir,
            source="polymarket",
            endpoint=endpoint,
            run_id=run_id,
            ingested_at=ingested_at,
            request_params={"closed": args.closed, "max_pages": args.max_pages, **filters},
        )
        return {
            "source": "polymarket",
            "endpoint": endpoint,
            "run_id": run_id,
            "pages": stats.pages,
            "records": result.records,
            "http_requests": client.request_count,
            "http_retries": client.retry_count,
            "duration_s": round(time.monotonic() - started, 2),
            "path": str(result.path),
        }


def http_client(settings: Settings) -> HttpClient:
    return HttpClient(
        settings.polymarket_gamma_url,
        timeout_s=settings.http_timeout_s,
        max_attempts=settings.http_max_attempts,
        min_interval_s=settings.http_min_interval_s,
        user_agent=settings.user_agent,
    )


def ingest_polymarket_refetch(args: argparse.Namespace, settings: Settings) -> dict[str, Any]:
    from pm_pipeline.load import Warehouse
    from pm_pipeline.refetch import BY_ID_ENDPOINT, find_pending_markets

    started = time.monotonic()
    with open_databricks(settings) as connection:
        pending = find_pending_markets(
            Warehouse(connection),
            settings.databricks_catalog,
            open_run_id=args.open_run_id,
            max_age_days=args.max_age_days,
        )
    ingested_at = datetime.now(UTC)
    run_id = new_run_id(ingested_at)
    summary: dict[str, Any] = {
        "source": "polymarket",
        "endpoint": BY_ID_ENDPOINT,
        "run_id": run_id,
        "open_run_id": pending.open_run.run_id,
        "volume_min": pending.open_run.volume_min,
        "pending": len(pending.ids),
    }
    if not pending.ids:
        log.info("No markets left the open set since the last capture")
        return {
            **summary,
            "records": 0,
            "http_requests": 0,
            "duration_s": round(time.monotonic() - started, 2),
            "path": None,
        }

    stats = PageStats()
    missing: list[int] = []
    counts = {"closed": 0, "settled": 0}

    def tally(markets: Iterator[dict[str, Any]]) -> Iterator[dict[str, Any]]:
        for market in markets:
            counts["closed"] += market.get("closed") is True
            counts["settled"] += is_settled(market)
            yield market

    with http_client(settings) as client:
        result = land_jsonl_gz(
            tally(iter_markets_by_id(client, pending.ids, stats=stats, missing=missing)),
            raw_dir=settings.raw_dir,
            source="polymarket",
            endpoint=BY_ID_ENDPOINT,
            run_id=run_id,
            ingested_at=ingested_at,
            request_params={
                "closed": "any",
                "open_run_id": pending.open_run.run_id,
                "volume_min": pending.open_run.volume_min,
                "max_age_days": args.max_age_days,
                "ids_requested": len(pending.ids),
            },
        )
        if missing:
            log.warning("%d ids not returned by the API, first few: %s", len(missing), missing[:10])
        return {
            **summary,
            "records": result.records,
            "closed": counts["closed"],
            "settled": counts["settled"],
            "missing": len(missing),
            "http_requests": client.request_count,
            "http_retries": client.retry_count,
            "duration_s": round(time.monotonic() - started, 2),
            "path": str(result.path),
        }


def ingest_polymarket_price_history(args: argparse.Namespace, settings: Settings) -> dict[str, Any]:
    from pm_pipeline.load import Warehouse, setup_statements
    from pm_pipeline.price_history import (
        PRICE_HISTORY_ENDPOINT,
        fetch_in_parts,
        find_pending_tokens,
    )
    from pm_pipeline.sources.data_api import (
        BUCKET_SECONDS,
        PRICES_HISTORY_PATH,
        HistoryStats,
        iter_price_histories,
    )

    started = time.monotonic()
    with open_databricks(settings) as connection:
        warehouse = Warehouse(connection)
        for statement in setup_statements(settings.databricks_catalog):
            warehouse.query(statement)  # the price-history table may not exist yet
        pending = find_pending_tokens(
            warehouse,
            settings.databricks_catalog,
            marts_schema=args.marts_schema,
            max_markets=args.max_markets,
        )
    ingested_at = datetime.now(UTC)
    run_id = new_run_id(ingested_at)
    summary: dict[str, Any] = {
        "source": "polymarket",
        "endpoint": PRICE_HISTORY_ENDPOINT,
        "run_id": run_id,
        "pending": len(pending.markets),
    }
    if not pending.markets:
        log.info("Every decisively resolved market already has its price history")
        return {**summary, "records": 0, "http_requests": 0, "parts": 0, "paths": []}

    stats = HistoryStats()
    budget_s = None if args.time_budget_minutes is None else args.time_budget_minutes * 60
    with HttpClient(
        settings.polymarket_data_url,
        timeout_s=settings.http_timeout_s,
        max_attempts=settings.http_max_attempts,
        min_interval_s=settings.data_api_min_interval_s,
        user_agent=settings.user_agent,
    ) as client:

        def land(records: Iterable[dict[str, Any]], part: int) -> LandingResult:
            result = land_jsonl_gz(
                records,
                raw_dir=settings.raw_dir,
                source="polymarket",
                endpoint=PRICE_HISTORY_ENDPOINT,
                run_id=run_id,
                ingested_at=ingested_at,
                request_params={
                    "api": f"data-api{PRICES_HISTORY_PATH}",
                    "interval": "max",
                    "bucket_seconds": BUCKET_SECONDS,
                    "marts_schema": args.marts_schema,
                },
                part=part,
            )
            log.info("Landed part %d: %d markets -> %s", part, result.records, result.path)
            return result

        outcome = fetch_in_parts(
            pending.markets,
            fetch=lambda chunk: iter_price_histories(
                client, chunk, stats=stats, workers=args.workers
            ),
            land=land,
            part_size=args.part_size,
            time_budget_s=budget_s,
        )
        if outcome.stopped_early:
            log.info(
                "Time budget spent; %d markets left for the next run",
                len(pending.markets) - outcome.markets_done,
            )
        return {
            **summary,
            "records": sum(part.records for part in outcome.parts),
            "with_points": stats.with_points,
            "points": stats.points,
            "exact_points_dropped": stats.exact_points_dropped,
            "other_widths_dropped": stats.other_widths_dropped,
            "not_found": stats.not_found,
            "left_for_next_run": len(pending.markets) - outcome.markets_done,
            "http_requests": client.request_count,
            "http_retries": client.retry_count,
            "duration_s": round(time.monotonic() - started, 2),
            "parts": len(outcome.parts),
            "paths": [str(part.path) for part in outcome.parts],
        }


def seal_summary(result: SealResult | None) -> dict[str, Any]:
    if result is None:
        return {"backup": "seal", "files": 0, "path": None}
    return {
        "backup": "seal",
        "files": result.files,
        "bytes_in": result.bytes_in,
        "bytes_out": result.bytes_out,
        "path": str(result.path),
    }


def main(argv: list[str] | None = None) -> int:
    settings = Settings.from_env()
    logging.basicConfig(
        level=settings.log_level,
        stream=sys.stderr,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "ingest" and args.dataset == "polymarket-markets":
        if args.closed and not args.end_date_min and args.max_pages is None:
            # Every closed market ever is a huge pull; make the window explicit.
            parser.error("--closed needs --end-date-min or --max-pages")
        summary = ingest_polymarket_markets(args, settings)
        log.info("Landed %s records in %s", summary["records"], summary["path"])
        print(json.dumps(summary))
        return 0
    if args.command == "ingest" and args.dataset == "polymarket-refetch":
        summary = ingest_polymarket_refetch(args, settings)
        log.info("Refetched %s of %s pending markets", summary["records"], summary["pending"])
        print(json.dumps(summary))
        return 0
    if args.command == "ingest" and args.dataset == "polymarket-price-history":
        summary = ingest_polymarket_price_history(args, settings)
        log.info("Fetched price history for %s markets", summary["records"])
        print(json.dumps(summary))
        return 0
    if args.command == "profile":
        files = find_files(args.paths)
        if not files:
            parser.error("no .jsonl.gz files found")
        for path in files:
            print("\n".join(profile_file(path).lines()))
        return 0
    if args.command == "check" and args.target == "databricks":
        from pm_pipeline.load import WarehouseAsleepError

        try:
            print(json.dumps(check_databricks(settings)))
        except WarehouseAsleepError as exc:
            log.warning("%s", exc)
            return EXIT_ASLEEP
        return 0
    if args.command == "check" and args.target == "price-history-v2":
        print(json.dumps(check_price_history_v2(args, settings)))
        return 0
    if args.command == "load" and args.target == "databricks":
        summary = load_databricks(settings)
        log.info("Loaded %s new rows", summary["rows_inserted"])
        print(json.dumps(summary))
        return 0
    if args.command == "backup" and args.action == "waiting":
        artifacts = (json.loads(line) for line in sys.stdin if line.strip())
        for name in waiting(artifacts, args.branch):
            print(name)
        return 0
    if args.command == "backup":
        # Read here, not in Settings, so the passphrase can't end up in a printed repr.
        passphrase = os.environ.get(PASSPHRASE_ENV, "")
        if not passphrase:
            parser.error(f"{PASSPHRASE_ENV} is not set")
        try:
            summary = (
                seal_summary(seal(settings.raw_dir, args.out, passphrase))
                if args.action == "seal"
                else {
                    "backup": "open",
                    "files": len(open_backup(args.bundle, args.dest, passphrase)),
                    "dest": str(args.dest),
                }
            )
        except BackupError as exc:
            log.error("%s", exc)
            return 1
        print(json.dumps(summary))
        return 0
    parser.error("unknown command")
    return 2  # pragma: no cover
