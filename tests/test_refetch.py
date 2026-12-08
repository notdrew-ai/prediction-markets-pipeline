"""Which markets get refetched by id. Fake warehouse, fake API: no network."""

from __future__ import annotations

import argparse
import dataclasses
import gzip
import json

import httpx
import pytest

from pm_pipeline import cli
from pm_pipeline.config import Settings
from pm_pipeline.http import HttpClient
from pm_pipeline.load import Warehouse
from pm_pipeline.refetch import (
    RefetchError,
    describe_open_run,
    find_pending_markets,
    pending_statement,
)
from tests.fakes import FakeConnection

RUN_ID = "20261201T111800Z"
OPEN_RUN = "\nselect\n    count(*)"  # prefixes the fake warehouse answers on
PENDING = "\nwith open_rows"


def warehouse(open_run_row, pending_ids=()):
    connection = FakeConnection(
        [
            (OPEN_RUN, (["row_count", "max_pages", "volume_min"], [open_run_row])),
            (PENDING, (["market_id"], [[market_id] for market_id in pending_ids])),
        ]
    )
    return connection, Warehouse(connection)


def test_rejects_a_malformed_run_id():
    _, wh = warehouse([18000, None, 1000.0])
    with pytest.raises(ValueError, match="Not a run id"):
        describe_open_run(wh, "workspace", "2026-12-01; drop table x")


def test_refuses_a_run_that_is_not_loaded():
    _, wh = warehouse([0, None, None])
    with pytest.raises(RefetchError, match="not in the raw table"):
        describe_open_run(wh, "workspace", RUN_ID)


def test_refuses_a_sampled_run():
    # Against a 200-market sample, every other market would look closed.
    _, wh = warehouse([200, "2", 1000.0])
    with pytest.raises(RefetchError, match="sample"):
        describe_open_run(wh, "workspace", RUN_ID)


def test_uses_the_open_runs_cutoff_and_binds_values_as_parameters():
    connection, wh = warehouse([18000, None, 1000.0], pending_ids=["12", "345"])

    pending = find_pending_markets(wh, "workspace", open_run_id=RUN_ID, max_age_days=30)

    assert pending.ids == [12, 345]
    assert pending.open_run.volume_min == 1000.0
    assert connection.parameters[-1] == {
        "open_run_id": RUN_ID,
        "volume_min": 1000.0,
        "max_age_days": 30,
    }
    assert RUN_ID not in connection.executed[-1]  # values never pasted into SQL


def test_an_unfiltered_run_means_no_cutoff():
    _, wh = warehouse([127026, None, None])
    assert describe_open_run(wh, "workspace", RUN_ID).volume_min == 0.0


def test_rejects_an_unexpected_market_id():
    _, wh = warehouse([18000, None, 1000.0], pending_ids=["12abc"])
    with pytest.raises(ValueError, match="Unexpected market id"):
        find_pending_markets(wh, "workspace", open_run_id=RUN_ID)


@pytest.mark.parametrize("days", [0, 366])
def test_max_age_days_is_bounded(days):
    _, wh = warehouse([18000, None, 1000.0])
    with pytest.raises(ValueError, match="max_age_days"):
        find_pending_markets(wh, "workspace", open_run_id=RUN_ID, max_age_days=days)


def test_pending_statement_reads_the_raw_table_and_skips_settled_markets():
    sql = pending_statement("workspace")
    assert "from workspace.raw.polymarket_markets" in sql
    assert "where _endpoint in ('markets_by_id', 'markets_closed')" in sql
    assert "left anti join settled" in sql


def run_refetch(tmp_path, monkeypatch, open_run_row, pending_ids, handler):
    connection = FakeConnection(
        [
            (OPEN_RUN, (["row_count", "max_pages", "volume_min"], [open_run_row])),
            (PENDING, (["market_id"], [[market_id] for market_id in pending_ids])),
        ]
    )
    monkeypatch.setattr(cli, "open_databricks", lambda settings: connection)
    monkeypatch.setattr(
        cli,
        "http_client",
        lambda settings: HttpClient(
            "https://gamma.example.test",
            transport=httpx.MockTransport(handler),
            min_interval_s=0,
            sleep=lambda _: None,
        ),
    )
    settings = dataclasses.replace(Settings.from_env(), raw_dir=tmp_path)
    args = argparse.Namespace(open_run_id=RUN_ID, max_age_days=30)
    return cli.ingest_polymarket_refetch(args, settings)


def test_refetch_lands_markets_and_counts_outcomes(tmp_path, monkeypatch):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "markets": [
                    {"id": "12", "closed": True, "umaResolutionStatus": "resolved"},
                    {"id": "345", "closed": True, "outcomePrices": '["0.98", "0.02"]'},
                ]
            },
        )

    summary = run_refetch(
        tmp_path, monkeypatch, [18000, None, 1000.0], ["12", "345", "678"], handler
    )

    assert summary["endpoint"] == "markets_by_id"
    assert summary["open_run_id"] == RUN_ID
    assert (summary["pending"], summary["records"], summary["missing"]) == (3, 2, 1)
    assert (summary["closed"], summary["settled"]) == (2, 1)
    with gzip.open(summary["path"], "rt") as fh:
        envelopes = [json.loads(line) for line in fh]
    assert [e["payload"]["id"] for e in envelopes] == ["12", "345"]
    assert envelopes[0]["_request_params"]["open_run_id"] == RUN_ID


def test_refetch_with_nothing_pending_lands_no_file(tmp_path, monkeypatch):
    def handler(request: httpx.Request) -> httpx.Response:  # pragma: no cover - never called
        raise AssertionError("no API call expected")

    summary = run_refetch(tmp_path, monkeypatch, [18000, None, 1000.0], [], handler)

    assert (summary["pending"], summary["records"], summary["path"]) == (0, 0, None)
    assert not list(tmp_path.rglob("*.jsonl.gz"))
