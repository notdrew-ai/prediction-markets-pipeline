"""Which markets get a price-history fetch, and the CLI step end to end. No network."""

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
from pm_pipeline.price_history import find_pending_tokens, pending_statement
from tests.fakes import FakeConnection

PENDING = "\nwith fetched"  # prefix the fake warehouse answers on
OUTCOME_ASSET_ID = "21271000291843361249209065706097167029083067325856089903026951915683588703117"


def test_statement_reads_dim_markets_and_skips_markets_already_fetched():
    sql = pending_statement("workspace", "ci_marts", 500)
    assert "from workspace.ci_marts.dim_markets as dim_markets" in sql
    assert "from workspace.raw.polymarket_price_history" in sql
    assert "left anti join fetched" in sql
    assert "resolution_type = 'decisive'" in sql
    assert sql.rstrip().endswith("limit 500")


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

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/batch-prices-history"
        return httpx.Response(
            200, json={"history": {OUTCOME_ASSET_ID: [{"t": 1_764_000_000, "p": 0.61}], "777": []}}
        )

    monkeypatch.setattr(cli, "open_databricks", lambda settings: connection)
    monkeypatch.setattr(
        cli,
        "HttpClient",
        lambda base_url, **kwargs: HttpClient(
            base_url, transport=httpx.MockTransport(handler), min_interval_s=0, sleep=lambda _: None
        ),
    )
    settings = dataclasses.replace(Settings.from_env(), raw_dir=tmp_path)
    args = argparse.Namespace(marts_schema="marts", max_markets=100)

    summary = cli.ingest_polymarket_price_history(args, settings)

    assert summary["endpoint"] == "prices_history"
    assert (summary["pending"], summary["records"], summary["with_points"]) == (2, 2, 1)
    assert any(s.startswith("CREATE TABLE IF NOT EXISTS") for s in connection.executed)
    with gzip.open(summary["path"], "rt") as fh:
        payloads = [json.loads(line)["payload"] for line in fh]
    assert [(p["market_id"], len(p["history"])) for p in payloads] == [("12", 1), ("34", 0)]
    assert "prices_history/ingest_date=" in summary["path"]


def test_nothing_pending_means_no_request_and_no_file(tmp_path, monkeypatch):
    connection = FakeConnection([(PENDING, (["market_id", "token"], []))])
    monkeypatch.setattr(cli, "open_databricks", lambda settings: connection)
    settings = dataclasses.replace(Settings.from_env(), raw_dir=tmp_path)

    summary = cli.ingest_polymarket_price_history(
        argparse.Namespace(marts_schema="marts", max_markets=100), settings
    )

    assert (summary["pending"], summary["records"], summary["path"]) == (0, 0, None)
    assert not list(tmp_path.rglob("*.jsonl.gz"))
