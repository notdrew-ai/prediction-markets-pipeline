"""Loader tests with a fake SQL connection: no network, no credentials."""

from __future__ import annotations

from datetime import UTC, datetime

import httpx
import pytest

from pm_pipeline.landing import land_jsonl_gz
from pm_pipeline.load import (
    RAW_TABLES,
    Warehouse,
    WarehouseAsleepError,
    WarehouseStartError,
    bare_host,
    check_connection,
    checked_identifier,
    checked_path,
    config_warnings,
    connect,
    copy_into_statement,
    load_raw_files,
    refused_start,
    upload_files,
    wake_warehouse,
    warehouse_api_url,
)
from tests.fakes import FakeConnection


def land(raw_dir, run_id):
    return land_jsonl_gz(
        [{"id": "1"}],
        raw_dir=raw_dir,
        source="polymarket",
        endpoint="markets_open",
        run_id=run_id,
        ingested_at=datetime(2026, 11, 30, 12, tzinfo=UTC),
    ).path


def test_bare_host():
    assert bare_host("https://dbc-1.cloud.databricks.com/") == "dbc-1.cloud.databricks.com"
    assert bare_host("dbc-1.cloud.databricks.com") == "dbc-1.cloud.databricks.com"


@pytest.mark.parametrize("bad", ["work space", "x;DROP TABLE y", "", "1abc", "a.b"])
def test_rejects_unsafe_catalog_names(bad):
    with pytest.raises(ValueError):
        checked_identifier(bad)


def test_rejects_paths_that_could_break_out_of_a_sql_string():
    assert checked_path("/Volumes/workspace/raw/landing/a=1/b.jsonl.gz")
    with pytest.raises(ValueError):
        checked_path("data/x' INTO '/Volumes/evil")


GOOD_HOST = "dbc-1234abcd-5678.cloud.databricks.com"
GOOD_PATH = "/sql/1.0/warehouses/abc123def456"
GOOD_TOKEN = "dapi" + "0" * 32  # shape only; not a real token


def test_config_warnings_accept_well_formed_settings():
    assert config_warnings(GOOD_HOST, GOOD_PATH, GOOD_TOKEN) == []


def test_config_warnings_explain_a_malformed_token_without_revealing_it():
    pasted = "DATABRICKS_TOKEN " + GOOD_TOKEN  # name pasted in front of the value
    [warning] = config_warnings(GOOD_HOST, GOOD_PATH, pasted)
    assert "53 characters" in warning
    assert "starts with 'dapi': False" in warning
    assert "contains spaces: True" in warning
    assert GOOD_TOKEN not in warning


def test_config_warnings_flag_host_and_path_shapes():
    warnings = config_warnings(
        "DATABRICKS_HOST dbc-1.cloud.databricks.com", "/sql/1.0/", GOOD_TOKEN
    )
    assert len(warnings) == 2


def test_copy_into_reads_text_lines_from_the_volume():
    sql = copy_into_statement("workspace")
    assert "COPY INTO workspace.raw.polymarket_markets" in sql
    assert "FROM '/Volumes/workspace/raw/landing/polymarket/'" in sql
    assert "FILEFORMAT = TEXT" in sql
    assert "get_json_object(value, '$.payload') AS payload" in sql


def test_check_connection_returns_catalog_and_schema():
    connection = FakeConnection(
        [("SELECT current_catalog()", (["catalog", "schema"], [["workspace", "default"]]))]
    )
    assert check_connection(Warehouse(connection)) == {"catalog": "workspace", "schema": "default"}


def test_upload_puts_each_file_under_the_same_relative_path(tmp_path):
    path = land(tmp_path, "20261130T120000Z")
    connection = FakeConnection()

    assert upload_files(Warehouse(connection), [path], tmp_path, "workspace") == (1, 0)
    [put] = connection.executed
    assert put == (
        f"PUT '{path.resolve()}' INTO '/Volumes/workspace/raw/landing/polymarket/"
        "markets_open/ingest_date=2026-11-30/run_id=20261130T120000Z.jsonl.gz'"
    )


def test_upload_skips_a_file_already_in_the_volume(tmp_path):
    path = land(tmp_path, "20261130T120000Z")
    connection = FakeConnection([("PUT", RuntimeError("[FILE_ALREADY_EXISTS] already exists"))])
    assert upload_files(Warehouse(connection), [path], tmp_path, "workspace") == (0, 1)


def test_upload_reraises_other_errors(tmp_path):
    path = land(tmp_path, "20261130T120000Z")
    connection = FakeConnection([("PUT", RuntimeError("PERMISSION_DENIED"))])
    with pytest.raises(RuntimeError, match="PERMISSION_DENIED"):
        upload_files(Warehouse(connection), [path], tmp_path, "workspace")


def test_load_creates_objects_uploads_then_copies_into_each_raw_table(tmp_path):
    land(tmp_path, "20261130T120000Z")
    copy_columns = ["num_affected_rows", "num_inserted_rows", "num_skipped_corrupt_files"]
    connection = FakeConnection(
        [
            ("COPY INTO workspace.raw.polymarket_markets", (copy_columns, [["1", "1", "0"]])),
            ("COPY INTO workspace.raw.polymarket_price_history", (copy_columns, [["0", "0", "0"]])),
        ]
    )

    result = load_raw_files(Warehouse(connection), tmp_path, "workspace")

    assert (result.files_found, result.files_uploaded, result.rows_inserted) == (1, 1, 1)
    assert result.rows_inserted_by_table == {
        "polymarket_markets": 1,
        "polymarket_price_history": 0,
    }
    assert connection.executed[0] == "CREATE SCHEMA IF NOT EXISTS workspace.raw"
    assert connection.executed[2].startswith(
        "CREATE TABLE IF NOT EXISTS workspace.raw.polymarket_markets"
    )
    assert connection.executed[3].startswith(
        "CREATE TABLE IF NOT EXISTS workspace.raw.polymarket_price_history"
    )
    assert connection.executed[4].startswith("PUT ")
    assert connection.executed[-2].startswith("COPY INTO workspace.raw.polymarket_markets")
    assert connection.executed[-1].startswith("COPY INTO workspace.raw.polymarket_price_history")


def test_a_table_with_nothing_landed_yet_is_skipped(tmp_path):
    land(tmp_path, "20261130T120000Z")  # markets only
    copy_columns = ["num_affected_rows", "num_inserted_rows", "num_skipped_corrupt_files"]
    connection = FakeConnection(
        [
            ("COPY INTO workspace.raw.polymarket_markets", (copy_columns, [["1", "1", "0"]])),
            (
                "COPY INTO workspace.raw.polymarket_price_history",
                RuntimeError("[PATH_NOT_FOUND] Path does not exist: dbfs:/Volumes/x"),
            ),
        ]
    )

    result = load_raw_files(Warehouse(connection), tmp_path, "workspace")

    assert result.rows_inserted_by_table == {
        "polymarket_markets": 1,
        "polymarket_price_history": 0,
    }


def test_a_missing_folder_is_an_error_when_this_load_had_files_for_it(tmp_path):
    land_jsonl_gz(
        [{"market_id": "1"}],
        raw_dir=tmp_path,
        source="polymarket",
        endpoint="prices_history",
        run_id="20261130T120000Z",
        ingested_at=datetime(2026, 11, 30, 12, tzinfo=UTC),
    )
    connection = FakeConnection(
        [
            (
                "COPY INTO workspace.raw.polymarket_price_history",
                RuntimeError("[PATH_NOT_FOUND] Path does not exist: dbfs:/Volumes/x"),
            ),
        ]
    )

    with pytest.raises(RuntimeError, match="PATH_NOT_FOUND"):
        load_raw_files(Warehouse(connection), tmp_path, "workspace")


def test_each_raw_table_reads_only_its_own_files():
    markets, prices = RAW_TABLES
    assert "PATTERN = 'markets_*/ingest_date=*/run_id=*.jsonl.gz'" in copy_into_statement(
        "workspace", markets
    )
    assert "PATTERN = 'prices_history/ingest_date=*/run_id=*.jsonl.gz'" in copy_into_statement(
        "workspace", prices
    )


# --- Waking the warehouse and retrying "try again later" ------------------------

HOST = "https://dbc-example.cloud.databricks.com"
HTTP_PATH = "/sql/1.0/warehouses/abc123"


class FakeTime:
    def __init__(self):
        self.now = 0.0
        self.sleeps: list[float] = []

    def clock(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


def warehouse_api(states, calls, start_status=200):
    """Answers GET with the next body from `states` and POST .../start with start_status."""
    bodies = iter(states)

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path))
        if request.method == "POST":
            return httpx.Response(start_status, text="" if start_status < 400 else "quota reached")
        return httpx.Response(200, json=next(bodies))

    return httpx.MockTransport(handler)


def wake(states, calls, **kwargs):
    fake = FakeTime()
    result = wake_warehouse(
        HOST,
        HTTP_PATH,
        GOOD_TOKEN,
        transport=warehouse_api(states, calls, kwargs.pop("start_status", 200)),
        sleep=fake.sleep,
        clock=fake.clock,
        **kwargs,
    )
    return result, fake


def test_warehouse_api_url_comes_from_the_http_path():
    assert warehouse_api_url(HOST, HTTP_PATH) == (
        "https://dbc-example.cloud.databricks.com/api/2.0/sql/warehouses/abc123"
    )
    with pytest.raises(ValueError, match="should look like"):
        warehouse_api_url(HOST, "/sql/protocolv1/o/123/abc")


def test_a_running_warehouse_is_left_alone():
    calls: list = []
    result, _ = wake([{"state": "RUNNING"}], calls)
    assert (result.state, result.waited_s) == ("RUNNING", 0.0)
    assert calls == [("GET", "/api/2.0/sql/warehouses/abc123")]


def test_a_stopped_warehouse_is_started_and_awaited():
    calls: list = []
    result, _ = wake([{"state": "STOPPED"}, {"state": "STARTING"}, {"state": "RUNNING"}], calls)
    assert [method for method, _ in calls] == ["GET", "POST", "GET", "GET"]
    assert calls[1][1] == "/api/2.0/sql/warehouses/abc123/start"
    assert result.waited_s == 20.0


def test_a_failed_start_reports_what_databricks_says():
    calls: list = []
    failed = {
        "state": "STOPPED",
        "health": {
            "status": "FAILED",
            "summary": "Compute quota exceeded",
            "failure_reason": {"code": "WORKSPACE_QUOTA"},
        },
    }
    with pytest.raises(WarehouseStartError, match="Compute quota exceeded"):
        wake([{"state": "STOPPED"}, {"state": "STARTING"}] + [failed] * 10, calls)


def test_a_refused_start_is_explained():
    calls: list = []
    with pytest.raises(WarehouseStartError, match="HTTP 400"):
        wake([{"state": "STOPPED"}], calls, start_status=400)


def refusal(deny_reason):
    # What Databricks answered on 2026-12-22, when nobody had signed in since 12-18.
    # Our log cut it off after "decisionTimeMs"; the rest is from the same answer in
    # another project's log (vdesabou/kafka-docker-playground, issue 10584).
    return {
        "error_code": "BAD_REQUEST",
        "message": "Cannot create the resource, please try again later.",
        "details": [
            {
                "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                "reason": "DENY_NEW_AND_EXISTING_RESOURCES",
                "domain": "resource-gatekeeper",
                "metadata": {
                    "scope": "WorkspaceId(123)",
                    "decisionTimeMs": "Some(1795282239321)",
                    "lastConfirmationMs": "Some(1795460758764)",
                    "denyReason": deny_reason,
                },
            },
            {"@type": "type.googleapis.com/google.rpc.RequestInfo", "request_id": "abc"},
        ],
    }


def test_a_workspace_nobody_signed_in_to_is_asleep():
    error = refused_start(httpx.Response(400, json=refusal("INACTIVE")))
    assert isinstance(error, WarehouseAsleepError)
    assert "reason: INACTIVE, since 2026-11-21 17:30 UTC" in str(error)
    assert "WorkspaceId" not in str(error)


def test_any_other_refusal_is_a_failure_that_says_why():
    error = refused_start(httpx.Response(400, json=refusal("QUOTA_EXCEEDED")))
    assert not isinstance(error, WarehouseAsleepError)
    assert "QUOTA_EXCEEDED" in str(error)
    for odd in (httpx.Response(503, text="down"), httpx.Response(400, json=["odd"])):
        error = refused_start(odd)
        assert not isinstance(error, WarehouseAsleepError)
        assert f"HTTP {odd.status_code}" in str(error)


def test_waiting_gives_up_after_the_timeout():
    calls: list = []
    with pytest.raises(WarehouseStartError, match="still STARTING"):
        wake([{"state": "STARTING"}] * 10, calls, timeout_s=30)


def test_connect_retries_only_when_told_to_try_again_later(monkeypatch, tmp_path):
    attempts: list[int] = []

    def flaky_connect(**kwargs):
        attempts.append(1)
        if len(attempts) < 3:
            raise RuntimeError("BAD_REQUEST: Cannot create the resource, please try again later.")
        return "connection"

    monkeypatch.setattr("databricks.sql.connect", flaky_connect)
    fake = FakeTime()
    result = connect(
        HOST, HTTP_PATH, GOOD_TOKEN, tmp_path, retry_delays_s=(5, 10), sleep=fake.sleep
    )
    assert result == "connection"
    assert fake.sleeps == [5, 10]


def test_connect_fails_at_once_on_other_errors(monkeypatch, tmp_path):
    def refused(**kwargs):
        raise RuntimeError("401 Unauthorized")

    monkeypatch.setattr("databricks.sql.connect", refused)
    fake = FakeTime()
    with pytest.raises(RuntimeError, match="401"):
        connect(HOST, HTTP_PATH, GOOD_TOKEN, tmp_path, retry_delays_s=(5, 10), sleep=fake.sleep)
    assert fake.sleeps == []


def test_connect_gives_up_after_the_last_retry(monkeypatch, tmp_path):
    def busy(**kwargs):
        raise RuntimeError(
            "RESOURCE_EXHAUSTED: Cannot create the resource, please try again later."
        )

    monkeypatch.setattr("databricks.sql.connect", busy)
    fake = FakeTime()
    with pytest.raises(RuntimeError, match="try again later"):
        connect(HOST, HTTP_PATH, GOOD_TOKEN, tmp_path, retry_delays_s=(5,), sleep=fake.sleep)
    assert fake.sleeps == [5]


def test_a_transient_error_is_retried_then_succeeds(tmp_path):
    path = land(tmp_path, "20261130T120000Z")
    timeout = RuntimeError("DEADLINE_EXCEEDED: Failed to sign the Databricks URL.")
    connection = FakeConnection([("PUT", [timeout, (["ok"], [])])])
    fake = FakeTime()
    warehouse = Warehouse(connection, retry_delays_s=(10, 30), sleep=fake.sleep)
    assert upload_files(warehouse, [path], tmp_path, "workspace") == (1, 0)
    assert fake.sleeps == [10]
    assert len(connection.executed) == 2


def test_a_retried_put_that_had_landed_counts_as_already_there(tmp_path):
    # The first PUT timed out on our side but reached the volume; the retry says so.
    path = land(tmp_path, "20261130T120000Z")
    connection = FakeConnection(
        [
            (
                "PUT",
                [
                    RuntimeError("DEADLINE_EXCEEDED: Failed to sign the Databricks URL."),
                    RuntimeError("[FILE_ALREADY_EXISTS] already exists"),
                ],
            )
        ]
    )
    fake = FakeTime()
    warehouse = Warehouse(connection, retry_delays_s=(10, 30), sleep=fake.sleep)
    assert upload_files(warehouse, [path], tmp_path, "workspace") == (0, 1)


def test_a_transient_error_that_persists_still_fails(tmp_path):
    connection = FakeConnection([("SELECT", RuntimeError("TEMPORARILY_UNAVAILABLE: busy"))])
    fake = FakeTime()
    warehouse = Warehouse(connection, retry_delays_s=(10, 30), sleep=fake.sleep)
    with pytest.raises(RuntimeError, match="TEMPORARILY_UNAVAILABLE"):
        check_connection(warehouse)
    assert fake.sleeps == [10, 30]


def test_other_errors_are_not_retried(tmp_path):
    connection = FakeConnection([("SELECT", RuntimeError("PERMISSION_DENIED"))])
    fake = FakeTime()
    with pytest.raises(RuntimeError, match="PERMISSION_DENIED"):
        check_connection(Warehouse(connection, retry_delays_s=(10, 30), sleep=fake.sleep))
    assert fake.sleeps == []
