"""CLI guardrails."""

from __future__ import annotations

import io
import json

import pytest

from pm_pipeline import cli
from pm_pipeline.cli import main
from pm_pipeline.load import WarehouseAsleepError, WarehouseStartError


def test_closed_requires_a_window():
    with pytest.raises(SystemExit) as exc:
        main(["ingest", "polymarket-markets", "--closed"])
    assert exc.value.code == 2


def test_refetch_requires_the_open_run_id():
    with pytest.raises(SystemExit) as exc:
        main(["ingest", "polymarket-refetch"])
    assert exc.value.code == 2


def test_a_sleeping_warehouse_has_its_own_exit_code(monkeypatch):
    def asleep(settings):
        raise WarehouseAsleepError("nobody signed in")

    def broken(settings):
        raise WarehouseStartError("something else")

    monkeypatch.setattr(cli, "check_databricks", asleep)
    assert main(["check", "databricks"]) == 75
    monkeypatch.setattr(cli, "check_databricks", broken)
    with pytest.raises(WarehouseStartError):
        main(["check", "databricks"])


def copy(name, at, *, branch="main", expired=False, fork=False):
    """One of GitHub's artifacts, as `gh api` lists it."""
    run = {"head_branch": branch, "repository_id": 1, "head_repository_id": 2 if fork else 1}
    return {"name": name, "created_at": at, "expired": expired, "workflow_run": run}


def waiting(capsys, monkeypatch, *artifacts):
    lines = "\n".join(json.dumps(artifact) for artifact in artifacts)
    monkeypatch.setattr("sys.stdin", io.StringIO(lines))
    assert main(["backup", "waiting", "--branch", "main"]) == 0
    return capsys.readouterr().out.split()


def test_only_copies_newer_than_the_last_loaded_one_are_waiting(capsys, monkeypatch):
    listed = waiting(
        capsys,
        monkeypatch,
        copy("raw-6", "2026-12-27T11:20:00Z"),
        copy("raw-5", "2026-12-26T11:20:00Z"),
        copy("loaded-4", "2026-12-25T11:20:00Z"),
        copy("raw-3", "2026-12-24T11:20:00Z"),
    )
    assert listed == ["raw-5", "raw-6"]


def test_with_no_loaded_copy_left_every_copy_counts(capsys, monkeypatch):
    listed = waiting(
        capsys,
        monkeypatch,
        copy("raw-2", "2026-12-27T11:20:00Z"),
        copy("raw-1", "2026-12-26T11:20:00Z"),
        {"name": "raw-0", "created_at": "2026-12-25", "expired": False, "workflow_run": None},
    )
    assert listed == ["raw-1", "raw-2"]


def test_other_branches_forks_samples_and_expired_copies_dont_count(capsys, monkeypatch):
    listed = waiting(
        capsys,
        monkeypatch,
        copy("loaded-9", "2026-12-27T15:00:00Z", fork=True),
        copy("raw-8", "2026-12-27T14:00:00Z", fork=True),
        copy("loaded-7", "2026-12-27T13:00:00Z", branch="feature"),
        copy("sample-6", "2026-12-27T12:00:00Z"),
        copy("raw-5", "2026-12-27T11:00:00Z", expired=True),
        copy("raw-4", "2026-12-27T10:00:00Z"),
        copy("github-pages", "2026-12-27T09:00:00Z"),
    )
    assert listed == ["raw-4"]
