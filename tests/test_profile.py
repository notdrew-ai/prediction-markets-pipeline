"""Profiler tests: value shapes, enum detection, and no free text in the output."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from pm_pipeline.cli import main
from pm_pipeline.landing import land_jsonl_gz
from pm_pipeline.profile import profile_file, value_shape


@pytest.mark.parametrize(
    ("value", "shape"),
    [
        (None, "null"),
        (True, "bool"),
        (3, "int"),
        (0.5, "float"),
        ([1], "array"),
        ({"a": 1}, "object"),
        ('["Yes", "No"]', "string(json-array)"),
        ("0.55", "string(number)"),
        ("2026-11-30T12:00:00Z", "string(date 9999-99-99T99:99:99Z)"),
        ("Will it rain?", "string"),
        ("", "string(empty)"),
    ],
)
def test_value_shape(value, shape):
    assert value_shape(value) == shape


def land(tmp_path, records):
    return land_jsonl_gz(
        records,
        raw_dir=tmp_path,
        source="polymarket",
        endpoint="markets_open",
        run_id="20261130T120000Z",
        ingested_at=datetime(2026, 11, 30, 12, tzinfo=UTC),
    ).path


def test_profile_counts_keys_and_enum_values(tmp_path):
    records = [
        {
            "id": str(i),
            "status": "resolved" if i % 2 else "proposed",
            "question": None if i == 0 else f"Will event number {i} happen before the deadline?",
        }
        for i in range(10)
    ]
    profile = profile_file(land(tmp_path, records))

    assert profile.records == 10
    assert profile.keys["status"].enum_values() == ["proposed", "resolved"]
    assert profile.keys["question"].nulls == 1
    assert profile.keys["question"].enum_values() is None  # long text is never listed
    assert profile.keys["id"].enum_values() is None  # 10 distinct ids: not an enum


def test_profile_reports_date_ranges_and_nested_keys(tmp_path):
    records = [
        {"endDate": "2026-11-23T00:00:00Z", "events": [{"id": "e1"}, {"id": "e2"}]},
        {"endDate": "2026-11-30T00:00:00Z", "events": []},
    ]
    profile = profile_file(land(tmp_path, records))

    assert profile.keys["endDate"].min_date == "2026-11-23T00:00:00Z"
    assert profile.keys["endDate"].max_date == "2026-11-30T00:00:00Z"
    assert profile.keys["events[].id"].present == 2  # counts array elements
    assert any("events[].id: seen=2" in line for line in profile.lines())


def test_small_files_never_print_values(tmp_path, capsys):
    path = land(tmp_path, [{"question": "Will it rain?"}])  # short, but only one row
    assert main(["profile", str(path)]) == 0
    assert "Will it rain" not in capsys.readouterr().out
