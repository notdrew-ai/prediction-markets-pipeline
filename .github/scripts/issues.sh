#!/usr/bin/env bash
# The daily job's own issues: they're its alerts, so there's one per problem, not one
# per run, and the run that ends a problem closes its issue (ADR 0010).
#
#   issues.sh asleep  <run url>            Databricks is paused; open the issue if there's none
#   issues.sh failed  <run url>            the run failed; open an issue, or add to the open one
#   issues.sh settled <run url> <copies>   everything is loaded; close them
set -euo pipefail

ASLEEP="Databricks is asleep"
FAILED="Daily ingest failed"

# Numbers of the open issues this job made whose title starts with $1, newest first.
open_issues() {
  gh api --paginate "repos/$GITHUB_REPOSITORY/issues?state=open&per_page=100" --jq \
    ".[] | select(.user.login == \"github-actions[bot]\" and (.title | startswith(\"$1\"))) | .number"
}

url=$2
case $1 in
  asleep)
    if [ -n "$(open_issues "$ASLEEP")" ]; then
      echo "There's an open issue for this already."
      exit 0
    fi
    gh issue create --repo "$GITHUB_REPOSITORY" --title "$ASLEEP: sign in to wake it up" --body-file - <<EOF
Databricks pauses a free workspace when nobody has signed in for about four days. Only a person can wake it up:

1. Sign in at https://login.databricks.com.
2. If a banner says that your workloads were paused, press its button.

The next daily run then loads everything saved in the meantime and closes this issue. To have it right away: Actions → Daily ingest → Run workflow.

Nothing is lost while it's asleep. Every day's data is saved, encrypted, for 30 days. This run was the first to find it asleep: $url
EOF
    ;;
  failed)
    number=$(open_issues "$FAILED" | head -n 1)
    if [ -n "$number" ]; then
      gh issue comment "$number" --repo "$GITHUB_REPOSITORY" --body "Failed again: $url"
    else
      gh issue create --repo "$GITHUB_REPOSITORY" --title "$FAILED ($(date -u +%F))" --body "Failed run: $url"
    fi
    ;;
  settled)
    for number in $(open_issues "$ASLEEP") $(open_issues "$FAILED"); do
      gh issue close "$number" --repo "$GITHUB_REPOSITORY" \
        --comment "Settled: this run loaded today's data and $3 saved copies from before, and every check passed. $url"
    done
    ;;
  *)
    echo "Usage: issues.sh asleep|failed|settled <run url> [copies]" >&2
    exit 2
    ;;
esac
