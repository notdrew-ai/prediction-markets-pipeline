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


def test_a_part_number_goes_into_the_file_name_but_not_the_run_id(tmp_path):
    result = land_jsonl_gz(
        [{"id": "1"}],
        raw_dir=tmp_path,
        source="polymarket",
        endpoint="prices_history",
        run_id="20261208T120000Z",
        ingested_at=datetime(2026, 12, 8, 12, tzinfo=UTC),
        part=7,
    )

    assert result.path.name == "run_id=20261208T120000Z-part0007.jsonl.gz"
    with gzip.open(result.path, "rt") as fh:
        assert json.loads(fh.readline())["_run_id"] == "20261208T120000Z"


@pytest.mark.parametrize("part", [0, 10_000])
def test_part_numbers_are_bounded(tmp_path, part):
    with pytest.raises(ValueError, match="part"):
        land_jsonl_gz(
            [],
            raw_dir=tmp_path,
            source="polymarket",
            endpoint="prices_history",
            run_id="20261208T120000Z",
            ingested_at=datetime(2026, 12, 8, 12, tzinfo=UTC),
            part=part,
        )
