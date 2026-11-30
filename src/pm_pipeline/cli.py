"""Command-line entry point.

    pm-pipeline ingest polymarket-markets                  # all open markets
    pm-pipeline ingest polymarket-markets --max-pages 2    # quick sample
    pm-pipeline ingest polymarket-markets --closed --end-date-min 2026-11-23
    pm-pipeline profile data/raw                           # fields, types, formats

Logs go to stderr. One JSON summary line goes to stdout, so the scheduler can
keep a run log (pages, records, retries, duration). README metrics come from
those logs, never from guesses.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pm_pipeline.config import Settings
from pm_pipeline.http import HttpClient
from pm_pipeline.landing import land_jsonl_gz, new_run_id
from pm_pipeline.profile import find_files, profile_file
from pm_pipeline.sources.polymarket import PageStats, iter_markets

log = logging.getLogger("pm_pipeline")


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

    profile = commands.add_parser(
        "profile", help="Print field coverage, types and formats of landed files"
    )
    profile.add_argument(
        "paths", nargs="+", type=Path, help="Files or folders (searched recursively)"
    )
    return parser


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

    with HttpClient(
        settings.polymarket_gamma_url,
        timeout_s=settings.http_timeout_s,
        max_attempts=settings.http_max_attempts,
        min_interval_s=settings.http_min_interval_s,
        user_agent=settings.user_agent,
    ) as client:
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
    if args.command == "profile":
        files = find_files(args.paths)
        if not files:
            parser.error("no .jsonl.gz files found")
        for path in files:
            print("\n".join(profile_file(path).lines()))
        return 0
    parser.error("unknown command")
    return 2  # pragma: no cover
