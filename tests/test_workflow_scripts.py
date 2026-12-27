"""The shell scripts of the daily job (.github/scripts), run for real with stand-ins.

The issue steps only run on `main`, on a schedule, so a branch can't try them live.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).parents[1] / ".github" / "scripts"
URL = "https://github.com/o/r/actions/runs/7"
BOT, PERSON = {"login": "github-actions[bot]"}, {"login": "someone"}

pytestmark = pytest.mark.skipif(shutil.which("jq") is None, reason="jq is not installed")

# Answers `gh api ... --jq F` from issues.json and writes down every other call.
GH = """#!/usr/bin/env bash
if [ "$1" = api ]; then
  jq -r "${@: -1}" "$FAKE/issues.json"
else
  body=""
  case "$*" in *"--body-file -"*) body=$(cat) ;; esac
  python3 -c 'import json, sys; print(json.dumps(sys.argv[1:]))' "$@" "$body" >>"$FAKE/calls.jsonl"
fi
"""


@pytest.fixture
def run(tmp_path, monkeypatch):
    def tool(name: str, script: str) -> None:
        path = tmp_path / name
        path.write_text(script)
        path.chmod(0o755)

    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("FAKE", str(tmp_path))
    monkeypatch.setenv("GITHUB_REPOSITORY", "o/r")
    monkeypatch.setenv("GITHUB_OUTPUT", str(tmp_path / "output"))
    tool("gh", GH)

    def go(script: str, *args: str, issues=(), exit_code: int | None = None):
        (tmp_path / "issues.json").write_text(json.dumps(list(issues)))
        if exit_code is not None:
            tool("uv", f"#!/usr/bin/env bash\nexit {exit_code}\n")
        done = subprocess.run(  # noqa: S603 - our own script and arguments
            ["bash", str(SCRIPTS / script), *args],  # noqa: S607
            capture_output=True,
            text=True,
            check=False,
        )
        calls = tmp_path / "calls.jsonl"
        output = tmp_path / "output"
        return (
            done,
            [json.loads(line) for line in calls.read_text().splitlines()] if calls.exists() else [],
            output.read_text() if output.exists() else "",
        )

    return go


def issue(number: int, title: str, user=BOT):
    return {"number": number, "title": title, "user": user}


def test_falling_asleep_opens_one_issue_that_says_what_to_do(run):
    done, calls, _ = run("issues.sh", "asleep", URL, issues=[issue(3, "Daily ingest failed (x)")])
    assert done.returncode == 0, done.stderr
    [call] = calls
    assert call[:2] == ["issue", "create"]
    assert "Databricks is asleep: sign in to wake it up" in call
    assert "https://login.databricks.com" in call[-1]
    assert URL in call[-1]


def test_staying_asleep_says_nothing_more(run):
    title = "Databricks is asleep: sign in to wake it up"
    _, calls, _ = run("issues.sh", "asleep", URL, issues=[issue(3, title)])
    assert calls == []


def test_a_first_failure_opens_an_issue_and_the_next_one_adds_to_it(run):
    _, calls, _ = run("issues.sh", "failed", URL)
    assert calls[0][:2] == ["issue", "create"]
    _, calls, _ = run("issues.sh", "failed", URL, issues=[issue(8, "Daily ingest failed (x)")])
    assert calls[1][:3] == ["issue", "comment", "8"]


def test_catching_up_closes_the_jobs_own_issues_and_nobody_elses(run):
    issues = [
        issue(9, "Databricks is asleep: sign in to wake it up"),
        issue(8, "Daily ingest failed (2026-12-27)"),
        issue(7, "Daily ingest failed for me too", PERSON),
        issue(6, "Price history: 410"),
    ]
    _, calls, _ = run("issues.sh", "settled", URL, "12", issues=issues)
    assert [call[:3] for call in calls] == [["issue", "close", "9"], ["issue", "close", "8"]]
    assert "12 saved copies" in " ".join(calls[0])


@pytest.mark.parametrize(
    ("exit_code", "script_exit", "output"),
    [(0, 0, "awake=true\n"), (75, 0, "awake=false\n"), (1, 1, "")],
)
def test_only_a_pause_is_not_a_failure(run, exit_code, script_exit, output):
    done, _, written = run("awake.sh", "This run saves its data.", exit_code=exit_code)
    assert (done.returncode, written) == (script_exit, output)
    assert ("::warning::Databricks is asleep" in done.stdout) == (exit_code == 75)
