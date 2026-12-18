"""The v2-vs-CLOB comparison: offsets, price tolerance, sample SQL. No network."""

from __future__ import annotations

import json

import pytest

from pm_pipeline.price_history_check import compare, parse_stored, stored_sample_statement

T0 = 1_764_000_000 - 1_764_000_000 % 43_200  # a 12-hour boundary


def series(*pairs: tuple[int, float]) -> list[dict]:
    return [{"t": t, "p": p} for t, p in pairs]


def test_identical_series_match_at_offset_zero_only():
    old = series((T0, 0.40), (T0 + 43_200, 0.50), (T0 + 86_400, 0.60))
    result = compare({"a": old}, {"a": old})

    zero = result["by_offset_hours"]["0"]
    assert (zero["same_time"], zero["same_price"], zero["same_price_share"]) == (3, 3, 1.0)
    assert result["by_offset_hours"]["12"]["same_time"] == 2  # times line up shifted too...
    assert result["by_offset_hours"]["12"]["same_price"] == 0  # ...but the prices don't
    assert result["new_points_on_12h_boundaries"] == 1.0
    assert result["abs_price_diff_at_same_time"]["median"] == 0.0


def test_a_series_labelled_by_bucket_end_shows_up_at_plus_12_hours():
    old = series((T0, 0.40), (T0 + 43_200, 0.50))
    shifted = series((T0 + 43_200, 0.40), (T0 + 86_400, 0.50))
    result = compare({"a": old}, {"a": shifted})

    assert result["by_offset_hours"]["12"]["same_price_share"] == 1.0
    assert result["by_offset_hours"]["0"]["same_price"] == 0


def test_a_token_missing_from_the_new_api_counts_as_no_points():
    result = compare({"a": series((T0, 0.4)), "b": series((T0, 0.5))}, {"a": series((T0, 0.4))})
    assert (result["tokens"], result["tokens_with_new_points"]) == (2, 1)
    assert result["by_offset_hours"]["0"]["same_price_share"] == 0.5


def test_parse_stored_reads_payload_rows():
    payload = json.dumps({"token_id": 111, "history": [{"t": T0, "p": "0.4"}]})
    assert parse_stored([[payload]]) == {"111": [{"t": T0, "p": 0.4}]}


@pytest.mark.parametrize("sample", [0, 2_001])
def test_sample_size_is_bounded(sample):
    with pytest.raises(ValueError, match="sample"):
        stored_sample_statement("workspace", sample)


def test_sample_statement_reads_only_clob_era_rows_with_points():
    sql = stored_sample_statement("workspace", 300)
    assert "workspace.raw.polymarket_price_history" in sql
    assert "'$.api') is null" in sql
    assert "limit 300" in sql
    with pytest.raises(ValueError):
        stored_sample_statement("workspace; drop", 10)


def test_diagnostics_show_points_that_sit_inside_a_bucket():
    # Stored points 1 hour past each boundary; the new series is labelled by bucket start.
    old = series((T0 + 3_600, 0.40), (T0 + 43_200 + 3_600, 0.50))
    new = series((T0, 0.40), (T0 + 43_200, 0.50), (T0 + 86_400, 0.55))
    result = compare({"a": old}, {"a": new})

    assert result["stored_points_on_12h_boundaries"] == 0.0
    assert result["stored_seconds_past_boundary_top5"] == [{"seconds": 3_600, "points": 2}]
    assert result["gap_to_nearest_new_point_s"] == {"median": 3_600, "max": 3_600}
    assert result["price_vs_new_bucket"] == {
        "compared": 2,
        "same_as_containing_bucket": 2,
        "same_as_next_bucket": 0,
    }
