"""Loader tests with a fake Databricks client: no network, no credentials."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from databricks.sdk.errors import NotFound

from pm_pipeline.landing import land_jsonl_gz
from pm_pipeline.load import (
    SqlRunner,
    checked_identifier,
    copy_into_statement,
    load_raw_files,
    normalize_host,
    upload_files,
    warehouse_id_from_http_path,
)


class FakeFiles:
    def __init__(self):
        self.stored: dict[str, bytes] = {}
        self.dirs: list[str] = []

    def get_metadata(self, file_path):
        if file_path not in self.stored:
            raise NotFound(f"{file_path} not found")
        return SimpleNamespace(content_length=len(self.stored[file_path]))

    def create_directory(self, directory_path):
        self.dirs.append(directory_path)

    def upload(self, file_path, contents, *, overwrite=None):
        assert overwrite is False  # never overwrite a landed file
        self.stored[file_path] = contents.read()


def response(state, *, statement_id="s1", columns=(), rows=None, error=None):
    return SimpleNamespace(
        statement_id=statement_id,
        status=SimpleNamespace(state=SimpleNamespace(value=state), error=error),
        manifest=SimpleNamespace(
            schema=SimpleNamespace(columns=[SimpleNamespace(name=c) for c in columns])
        ),
        result=SimpleNamespace(data_array=rows),
    )


class FakeStatements:
    """Returns queued responses; records every SQL statement it was asked to run."""

    def __init__(self, *queued):
        self.queued = list(queued)
        self.executed: list[str] = []

    def execute_statement(self, *, statement, warehouse_id, wait_timeout):
        self.executed.append(statement)
        return self.queued.pop(0) if self.queued else response("SUCCEEDED")

    def get_statement(self, statement_id):
        return self.queued.pop(0)


def fake_client(statements=None):
    return SimpleNamespace(files=FakeFiles(), statement_execution=statements or FakeStatements())


def land(raw_dir, run_id):
    return land_jsonl_gz(
        [{"id": "1"}],
        raw_dir=raw_dir,
        source="polymarket",
        endpoint="markets_open",
        run_id=run_id,
        ingested_at=datetime(2026, 11, 30, 12, tzinfo=UTC),
    ).path


def test_warehouse_id_from_http_path():
    assert warehouse_id_from_http_path("/sql/1.0/warehouses/abc123") == "abc123"
    assert warehouse_id_from_http_path("/sql/1.0/warehouses/abc123/") == "abc123"
    with pytest.raises(ValueError, match="HTTP path"):
        warehouse_id_from_http_path("/sql/protocolv1/o/123/cluster")


def test_normalize_host():
    assert normalize_host("dbc-1.cloud.databricks.com") == "https://dbc-1.cloud.databricks.com"
    assert (
        normalize_host("https://dbc-1.cloud.databricks.com/")
        == "https://dbc-1.cloud.databricks.com"
    )


@pytest.mark.parametrize("bad", ["work space", "x;DROP TABLE y", "", "1abc", "a.b"])
def test_rejects_unsafe_catalog_names(bad):
    with pytest.raises(ValueError):
        checked_identifier(bad)


def test_copy_into_reads_text_lines_from_the_volume():
    sql = copy_into_statement("workspace")
    assert "COPY INTO workspace.raw.polymarket_markets" in sql
    assert "FROM '/Volumes/workspace/raw/landing/polymarket/'" in sql
    assert "FILEFORMAT = TEXT" in sql
    assert "get_json_object(value, '$.payload') AS payload" in sql


def test_upload_skips_files_already_in_the_volume(tmp_path):
    land(tmp_path, "20261130T120000Z")
    client = fake_client()
    files = sorted(tmp_path.rglob("*.jsonl.gz"))

    assert upload_files(client, files, tmp_path, "workspace") == (1, 0)
    assert upload_files(client, files, tmp_path, "workspace") == (0, 1)  # rerun: nothing re-sent
    [stored] = client.files.stored
    assert stored == (
        "/Volumes/workspace/raw/landing/polymarket/markets_open/"
        "ingest_date=2026-11-30/run_id=20261130T120000Z.jsonl.gz"
    )


def test_runner_polls_until_done_and_returns_rows():
    statements = FakeStatements(
        response("PENDING"),
        response("RUNNING"),
        response("SUCCEEDED", columns=["n"], rows=[["5"]]),
    )
    sleeps = []
    runner = SqlRunner(fake_client(statements), "wh1", sleep=sleeps.append, poll_s=2.0)

    result = runner.run("SELECT 5 AS n")
    assert result.columns == ["n"]
    assert result.rows == [["5"]]
    assert sleeps == [2.0, 2.0]


def test_runner_raises_with_the_warehouse_error_message():
    statements = FakeStatements(
        response("FAILED", error=SimpleNamespace(message="TABLE_OR_VIEW_NOT_FOUND"))
    )
    runner = SqlRunner(fake_client(statements), "wh1", sleep=lambda _: None)
    with pytest.raises(RuntimeError, match="TABLE_OR_VIEW_NOT_FOUND"):
        runner.run("SELECT * FROM nope")


def test_load_creates_objects_uploads_then_copies(tmp_path):
    land(tmp_path, "20261130T120000Z")
    copy_result = response(
        "SUCCEEDED",
        columns=["num_affected_rows", "num_inserted_rows", "num_skipped_corrupt_files"],
        rows=[["1", "1", "0"]],
    )
    statements = FakeStatements(
        response("SUCCEEDED"), response("SUCCEEDED"), response("SUCCEEDED"), copy_result
    )
    client = fake_client(statements)

    result = load_raw_files(client, SqlRunner(client, "wh1"), tmp_path, "workspace")

    assert (result.files_found, result.files_uploaded, result.rows_inserted) == (1, 1, 1)
    assert statements.executed[0].startswith("CREATE SCHEMA IF NOT EXISTS workspace.raw")
    assert statements.executed[-1].startswith("COPY INTO workspace.raw.polymarket_markets")
