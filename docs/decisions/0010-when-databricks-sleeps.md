# ADR 0010: When Databricks sleeps, save the day and say so once

- **Status:** Accepted (2026-12-27)
- **Decision:** If Databricks has paused the workspace, the daily run saves its raw files, loads nothing, ends green and opens one issue. A saved copy waits up to 30 days. The first run that finds Databricks awake loads every copy that's waiting and closes the issue.

## Context

- Databricks pauses a Free Edition workspace that nobody has signed in to for about four days. The pipeline's own queries every day don't count. It happened three times: runs failed from 12-04 (last sign-in 11-30), from 12-14 (12-09) and from 12-22 (12-18). Only a person signing in ends it.
- Each time, every run failed at the connection check. Two runs a day, with an issue and GitHub's own mail for each, made 12 issues in the last five days, and all of them said the same thing.
- Saved copies were kept for 7 days (ADR 0008). The oldest one of the December pause was two days from being deleted when Andrew signed in on 12-27. All 12 were loaded that day, 193,200 rows (run 52177123540).
- The log never named the cause. Databricks answers "Cannot create the resource, please try again later", which sounds like a shortage that passes, and the loader printed the first 300 characters of the answer. The reason stands just past them: `"denyReason":"INACTIVE"`, as [another project's log](https://github.com/vdesabou/kafka-docker-playground/issues/10584) shows for the same answer.

## How it works

1. `pm-pipeline check databricks` reads the reason. INACTIVE gives exit code 75 (the old mailers' "try again later"), and `.github/scripts/awake.sh` turns that into the step output `awake=false`. Any other refusal still fails the run, now with its reason in the log.
2. While Databricks sleeps, the steps that need the warehouse are skipped. The run is green only if the day's encrypted copy was really saved; otherwise it fails. The day's backup slot (17:17 UTC) is skipped as after any good run, so a day leaves one copy.
3. A copy's name says where its data is. `raw-<run id>` is waiting, `loaded-<run id>` is in the warehouse together with everything saved before it, and `sample-<run id>` is a test. Waiting copies stay 30 days, the others 7.
4. A run that finds Databricks awake loads the waiting copies that are newer than the newest loaded one. If one can't be fetched or opened, the run goes on, but its own copy stays `raw`, so the next run tries all of them again. `COPY INTO` skips what's already in.
5. There's one issue per problem. Falling asleep opens "Databricks is asleep: sign in to wake it up", a second failure adds a comment to the open issue, and the run that has caught up closes them.
6. The weekly docs build asks the same question and leaves the site as it is while Databricks sleeps.

## Why green

A red run should mean that something needs fixing. Here nothing does: the data that can't be fetched again is safe, and the open issue asks for the one thing that's needed. Twelve identical failures don't help with that: all three pauses lasted four or five days before anyone acted.

## Alternatives considered

- **Only keep the copies longer:** stops the data loss, not the two failures a day.
- **Sign in automatically:** the sign-in is there to show that a person uses the workspace. Working around that isn't for this project.
- **Another warehouse** (MotherDuck, the fallback in ADR 0002): no pause, but a new account, SQL to port, and Power BI to reconnect. Worth it if signing in now and then becomes a burden.

## Consequences

- Someone has to sign in at least every 30 days. After that, the oldest snapshots are lost for good. Databricks may also delete a Free Edition account that's inactive "for a prolonged period" ([its limits page](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)).
- While it sleeps, the marts and the docs site show the last loaded day.
- Copies from before ADR 0008 (plain, not encrypted) are no longer read. The last ones were deleted on 12-09. A copy now has to open with this repo's passphrase, so nobody else's file can be loaded.
- The issue steps only run on `main`, on a schedule. `tests/test_workflow_scripts.py` runs their script with stand-ins for `gh` instead.

## Tested live

On a branch, 2026-12-27. Run 52181932897, with a check that pretends Databricks is asleep, saved 16,091 markets as `raw-52181932897` for 30 days, skipped everything that needs the warehouse and ended green. The next run on that branch (52182177794), with the real check, fetched that copy, loaded it and its own 16,097 markets, passed the dbt tests and named its copy `loaded`.
