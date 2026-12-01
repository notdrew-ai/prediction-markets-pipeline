"""CLI guardrails."""

from __future__ import annotations

import pytest

from pm_pipeline.cli import main


def test_closed_requires_a_window():
    with pytest.raises(SystemExit) as exc:
        main(["ingest", "polymarket-markets", "--closed"])
    assert exc.value.code == 2


def test_refetch_requires_the_open_run_id():
    with pytest.raises(SystemExit) as exc:
        main(["ingest", "polymarket-refetch"])
    assert exc.value.code == 2
