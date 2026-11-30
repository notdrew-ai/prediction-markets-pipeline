"""Loader tests with a fake SQL connection: no network, no credentials."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from pm_pipeline.landing import land_jsonl_gz
from pm_pipeline.load import (
    Warehouse,
    bare_host,
    check_connection,
    checked_identifier,
    checked_path,
    config_warnings,
    copy_into_statement,
    load_raw_files,
    upload_files,
)


class FakeCursor:
    def __init__(self, connection):
        self.connection = connection
        self.description = None
        self._rows = []

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        return False

    def execute(self, statement):
        self.connection.executed.append(statement)
        for prefix, outcome in self.connection.responses:
            if statement.startswith(prefix):
                if isinstance(outcome, Exception):
                    raise outcome
                columns, rows = outcome
                self.description = [(name, "string") for name in columns]
                self._rows = rows
                return
        self.description, self._rows = None, []

    def fetchall(self):
        return self._rows


class FakeConnection:
    """Answers statements by prefix; records everything it was asked to run."""

    def __init__(self, responses=()):
        self.responses = list(responses)
        self.executed: list[str] = []

    def cursor(self):
        return FakeCursor(self)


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


def test_load_creates_objects_uploads_then_copies(tmp_path):
    land(tmp_path, "20261130T120000Z")
    copy_columns = ["num_affected_rows", "num_inserted_rows", "num_skipped_corrupt_files"]
    connection = FakeConnection([("COPY INTO", (copy_columns, [["1", "1", "0"]]))])

    result = load_raw_files(Warehouse(connection), tmp_path, "workspace")

    assert (result.files_found, result.files_uploaded, result.rows_inserted) == (1, 1, 1)
    assert connection.executed[0] == "CREATE SCHEMA IF NOT EXISTS workspace.raw"
    assert connection.executed[3].startswith("PUT ")
    assert connection.executed[-1].startswith("COPY INTO workspace.raw.polymarket_markets")
