"""Which markets get a price-history fetch, and the CLI step end to end. No network."""

from __future__ import annotations

import argparse
import dataclasses
import gzip
import json
from pathlib import Path

import httpx
import pytest

from pm_pipeline import cli
from pm_pipeline.config import Settings
from pm_pipeline.http import HttpClient
from pm_pipeline.landing import LandingResult
from pm_pipeline.load import RAW_TABLES, Warehouse, feeds
from pm_pipeline.price_history import (
    EMPTY_IS_FINAL_AFTER_HOURS,
    MIN_HOURS_OPEN,
    fetch_in_parts,
    find_pending_tokens,
    pending_statement,
)
from tests.fakes import FakeConnection

PENDING = "\nwith fetches as ("  # prefix the fake warehouse answers on
OUTCOME_ASSET_ID = "21271000291843361249209065706097167029083067325856089903026951915683588703117"


def test_statement_reads_dim_markets_and_skips_markets_already_fetched():
    sql = pending_statement("workspace", "ci_marts", 500)
    assert "from workspace.ci_marts.dim_markets as dim_markets" in sql
    assert "from workspace.raw.polymarket_price_history" in sql
    assert "left anti join done" in sql
    assert "resolution_type = 'decisive'" in sql
    assert sql.rstrip().endswith("limit 500")


def test_an_empty_answer_soon_after_the_close_is_asked_again():
    sql = pending_statement("workspace", "marts", 500)
    # done = has points, or was fetched at least a day after the close
    assert "get_json_object(payload, '$.history[0]') is not null as has_points" in sql
    assert "where fetches.has_points" in sql
    assert f"closed_markets.closed_at + interval {EMPTY_IS_FINAL_AFTER_HOURS} hours" in sql
    assert EMPTY_IS_FINAL_AFTER_HOURS == 24


def test_markets_open_for_less_than_a_day_are_skipped():
    sql = pending_statement("workspace", "marts", 500)
    assert f"dim_markets.starts_at + interval {MIN_HOURS_OPEN} hours" in sql
    assert MIN_HOURS_OPEN == 24  # the shortest forecast horizon (ADR 0007)


@pytest.mark.parametrize("schema", ["marts; drop table x", "ci-marts"])
def test_schema_names_are_validated(schema):
    with pytest.raises(ValueError):
        pending_statement("workspace", schema, 10)


@pytest.mark.parametrize("cap", [0, 500_001])
def test_the_cap_is_bounded(cap):
    with pytest.raises(ValueError, match="max_markets"):
        pending_statement("workspace", "marts", cap)


def test_ids_from_the_warehouse_are_checked():
    connection = FakeConnection([(PENDING, (["market_id", "token"], [["12", "not-a-token"]]))])
    with pytest.raises(ValueError, match="Unexpected token id"):
        find_pending_tokens(Warehouse(connection), "workspace", marts_schema="marts", max_markets=5)


def test_price_history_step_lands_one_record_per_market(tmp_path, monkeypatch):
    connection = FakeConnection(
        [(PENDING, (["market_id", "token"], [["12", OUTCOME_ASSET_ID], ["34", "777"]]))]
    )

    histories = {
        OUTCOME_ASSET_ID: [
            {"timestamp": 1_764_000_000, "price": 0.61, "resolution_seconds": 43_200},
            {"timestamp": 1_764_010_000, "price": 1.0, "resolution_seconds": 0},  # settlement
        ],
        "777": [],
    }

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v2/prices-history"
        points = histories[request.url.params["token_id"]]
        return httpx.Response(200, json={"data": points, "pagination": {"has_more": False}})

    monkeypatch.setattr(cli, "open_databricks", lambda settings: connection)
    monkeypatch.setattr(
        cli,
        "HttpClient",
        lambda base_url, **kwargs: HttpClient(
            base_url, transport=httpx.MockTransport(handler), min_interval_s=0, sleep=lambda _: None
        ),
    )
    settings = dataclasses.replace(Settings.from_env(), raw_dir=tmp_path)
    args = argparse.Namespace(
        marts_schema="marts", max_markets=100, part_size=1, time_budget_minutes=None, workers=2
    )

    summary = cli.ingest_polymarket_price_history(args, settings)

    assert summary["endpoint"] == "prices_history"
    assert (summary["pending"], summary["records"], summary["with_points"]) == (2, 2, 1)
    assert summary["exact_points_dropped"] == 1
    assert (summary["parts"], summary["left_for_next_run"]) == (2, 0)
    assert any(s.startswith("CREATE TABLE IF NOT EXISTS") for s in connection.executed)
    payloads = []
    for path in summary["paths"]:
        with gzip.open(path, "rt") as fh:
            payloads += [json.loads(line)["payload"] for line in fh]
    assert [(p["market_id"], len(p["history"])) for p in payloads] == [("12", 1), ("34", 0)]
    first = Path(summary["paths"][0])
    assert first.name == f"run_id={summary['run_id']}-part0001.jsonl.gz"
    assert feeds(RAW_TABLES[1], first, tmp_path)  # the loader picks parts up too


def test_nothing_pending_means_no_request_and_no_file(tmp_path, monkeypatch):
    connection = FakeConnection([(PENDING, (["market_id", "token"], []))])
    monkeypatch.setattr(cli, "open_databricks", lambda settings: connection)
    settings = dataclasses.replace(Settings.from_env(), raw_dir=tmp_path)

    summary = cli.ingest_polymarket_price_history(
        argparse.Namespace(
            marts_schema="marts",
            max_markets=100,
            part_size=2_000,
            time_budget_minutes=None,
            workers=4,
        ),
        settings,
    )

    assert (summary["pending"], summary["records"], summary["paths"]) == (0, 0, [])
    assert not list(tmp_path.rglob("*.jsonl.gz"))


# --- Fetching in parts, with a time budget ----------------------------------------


def fake_land(landed):
    def land(records, part):
        rows = list(records)
        landed.append((part, rows))
        return LandingResult(Path(f"part{part:04d}.jsonl.gz"), len(rows))

    return land


def fake_fetch(chunk):
    return ({"market_id": market_id} for market_id, _ in chunk)


MARKETS = [(str(n), f"{n}00") for n in range(1, 8)]  # 7 markets


def test_markets_are_fetched_in_numbered_parts():
    landed = []

    outcome = fetch_in_parts(MARKETS, fetch=fake_fetch, land=fake_land(landed), part_size=3)

    assert [part for part, _ in landed] == [1, 2, 3]
    assert [len(rows) for _, rows in landed] == [3, 3, 1]
    assert (outcome.markets_done, outcome.stopped_early) == (7, False)
    assert [result.records for result in outcome.parts] == [3, 3, 1]


def test_no_new_part_starts_once_the_time_budget_is_spent():
    landed = []
    ticks = iter([0.0, 30.0, 61.0])  # start, before part 2, before part 3

    outcome = fetch_in_parts(
        MARKETS,
        fetch=fake_fetch,
        land=fake_land(landed),
        part_size=3,
        time_budget_s=60,
        clock=lambda: next(ticks),
    )

    assert [part for part, _ in landed] == [1, 2]
    assert (outcome.markets_done, outcome.stopped_early) == (6, True)


def test_the_first_part_always_runs_even_with_no_budget_left():
    landed = []

    outcome = fetch_in_parts(
        MARKETS, fetch=fake_fetch, land=fake_land(landed), part_size=10, time_budget_s=0
    )

    assert (len(landed), outcome.markets_done, outcome.stopped_early) == (1, 7, False)


def test_part_size_must_be_positive():
    with pytest.raises(ValueError, match="part_size"):
        fetch_in_parts(MARKETS, fetch=fake_fetch, land=fake_land([]), part_size=0)
