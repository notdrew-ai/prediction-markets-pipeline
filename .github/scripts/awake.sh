#!/usr/bin/env bash
# Is Databricks awake? Sets the step's output `awake` to true or false (ADR 0010).
#
#   awake.sh "<what this run does if it's asleep>"
#
# Databricks pauses a free workspace that nobody has signed in to for about four days,
# and only a person signing in wakes it. That's no failure, so it doesn't fail the run.
# Any other trouble with the connection does.
set -euo pipefail

code=0
uv run --no-sync pm-pipeline check databricks || code=$?
case $code in
  0) echo "awake=true" >>"$GITHUB_OUTPUT" ;;
  75) # EXIT_ASLEEP in cli.py
    echo "awake=false" >>"$GITHUB_OUTPUT"
    echo "::warning::Databricks is asleep, because nobody has signed in for a few days. $1"
    ;;
  *) exit "$code" ;;
esac
