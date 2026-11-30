"""Raw landing tests: file layout, envelope, reruns, and failure cleanup."""

from __future__ import annotations

import gzip
import json
from datetime import UTC, datetime

import pytest

from pm_pipeline.landing import land_jsonl_gz, new_run_id

INGESTED_AT = datetime(2026, 11, 30, 15, 22, 33, tzinfo=UTC)


def read_lines(path):
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        return [json.loads(line) for line in fh]


def land(tmp_path, records, run_id="20261130T152233Z"):
    return land_jsonl_gz(
        records,
        raw_dir=tmp_path,
        source="polymarket",
        endpoint="markets_open",
        run_id=run_id,
        ingested_at=INGESTED_AT,
        request_params={"closed": False},
    )


def test_writes_partitioned_file_with_envelope(tmp_path):
    result = land(tmp_path, [{"id": "1"}, {"id": "2"}])

    assert result.records == 2
    assert result.path == (
        tmp_path / "polymarket/markets_open/ingest_date=2026-11-30/run_id=20261130T152233Z.jsonl.gz"
    )
    first = read_lines(result.path)[0]
    assert first["payload"] == {"id": "1"}  # payload is stored untouched
    assert first["_run_id"] == "20261130T152233Z"
    assert first["_ingested_at"] == "2026-11-30T15:22:33+00:00"
    assert first["_request_params"] == {"closed": False}


def test_rerun_same_day_adds_a_new_file(tmp_path):
    a = land(tmp_path, [{"id": "1"}], run_id="20261130T100000Z")
    b = land(tmp_path, [{"id": "1"}], run_id="20261130T110000Z")
    assert a.path != b.path
    assert a.path.exists()
    assert b.path.exists()


def test_failed_stream_leaves_no_partial_file(tmp_path):
    def exploding():
        yield {"id": "1"}
        raise ConnectionError("API died mid-run")

    with pytest.raises(ConnectionError):
        land(tmp_path, exploding())
    assert list(tmp_path.rglob("*.jsonl.gz*")) == []


def test_run_id_is_sortable_utc():
    assert new_run_id(INGESTED_AT) == "20261130T152233Z"
